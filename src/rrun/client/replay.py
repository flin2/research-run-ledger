# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Resend one client's acknowledged journal entries into an open replay window."""

import base64
from contextlib import closing, nullcontext
from typing import Any

from rrun.client.client import Client, _locked_write, _raise_reply_error
from rrun.client.transport import Unreachable
from rrun.codes import LedgerError
from rrun.store import open_ledger_database


def _entry(request_id: str, commit_seq: int, **details: object) -> dict[str, object]:
    return {"request_id": request_id, "commit_seq": commit_seq, **details}


def _retained_manifest(client: Client, request: dict[str, Any]) -> bytes | None:
    args = request.get("args")
    if not isinstance(args, dict) or not isinstance(args.get("digest"), str):
        raise LedgerError("internal", "journaled manifest.put has no digest")
    digest = args["digest"]
    path = client.state_dir / "manifests" / digest[:2] / (digest + ".jsonl.gz")
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


@_locked_write
def replay(client: Client) -> dict[str, object]:
    """Resend journaled writes in commit order while the store replay window is open."""
    status_reply = client.query("replay.status", {})
    if not status_reply.get("ok"):
        error = status_reply.get("error")
        if not isinstance(error, dict):
            raise LedgerError("internal", "replay.status returned a malformed error")
        code = error.get("code")
        if not isinstance(code, str):
            raise LedgerError("internal", "replay.status returned an error without a code")
        raise LedgerError(
            code,
            str(error.get("message", "replay.status failed")),
        )
    status = status_reply.get("result")
    if not isinstance(status, dict):
        raise LedgerError("internal", "replay.status returned an invalid result")

    report: dict[str, object] = {
        "window_open": status.get("open") is True,
        "history_available": status.get("history_available"),
        "restored_commit_seq": status.get("restored_commit_seq"),
        "applied": [],
        "already_present": [],
        "held": [],
        "refused": [],
        "missing_manifests": [],
    }
    if status.get("history_available") is False:
        report["history_warning"] = (
            "the pre-restore database was missing, invalid, or belonged to another store; "
            "an earlier close may have declared some journal entries lost"
        )
    if status.get("open") is not True:
        return report

    restored = status.get("restored_commit_seq")
    previously_applied = status.get("highest_applied_commit_seq")
    if type(restored) is not int or type(previously_applied) is not int:
        raise LedgerError("internal", "replay.status returned invalid sequence values")

    ledger = client.ledger
    with (
        closing(open_ledger_database(ledger.path / "store.sqlite3", ledger.expected_store_id, mode="ro"))
        if ledger is not None and ledger.in_project
        else nullcontext()
    ) as database:
        return _replay_entries(client, report, restored, previously_applied, database)


def _replay_entries(client, report, restored, previously_applied, database):
    for journal_entry in client.journal.entries():
        request = journal_entry.get("request")
        commit_seq = journal_entry.get("commit_seq")
        if not isinstance(request, dict) or type(commit_seq) is not int:
            raise LedgerError("internal", "client journal contains an invalid replay entry")
        request_id = request.get("request_id")
        if not isinstance(request_id, str):
            raise LedgerError("internal", "journaled request has no request ID")
        if commit_seq <= restored:
            if database is not None:
                saved = database.execute(
                    "SELECT request_id FROM requests WHERE commit_seq = ?", (commit_seq,)
                ).fetchone()
                if saved is None or saved[0] != request_id:
                    report["refused"].append(
                        _entry(
                            request_id,
                            commit_seq,
                            code="bad_request",
                            message="the restored ledger lacks this request at its acknowledged sequence",
                        )
                    )
                    continue
            report["already_present"].append(_entry(request_id, commit_seq))
            continue

        replay_request = dict(request)
        replay_request["replay"] = {"commit_seq": commit_seq}
        if "replay_window" in journal_entry:
            replay_request["replay"]["replay_window"] = journal_entry["replay_window"]
        bodyless_manifest = False
        if replay_request.get("op") == "replay.close":
            replay_request["replay"]["reply"] = journal_entry["reply"]
        elif replay_request.get("op") == "manifest.put":
            retained = _retained_manifest(client, replay_request)
            bodyless_manifest = retained is None
            if retained is not None:
                replay_request["args"] = dict(replay_request["args"])
                replay_request["args"]["manifest_b64"] = base64.b64encode(retained).decode("ascii")

        try:
            reply = client.transport.send(replay_request)
        except Unreachable as exc:
            report["stopped"] = {"code": "store_unreachable", "message": exc.message}
            break

        error = reply.get("error")
        code = error.get("code") if isinstance(error, dict) else None
        details = error.get("details") if isinstance(error, dict) else None
        if code in {"ledger_missing", "ledger_mismatch", "ledger_diverged", "ledger_conflict"}:
            _raise_reply_error(reply)
        if database is not None and "commit_seq" in reply and reply["commit_seq"] != commit_seq:
            report["refused"].append(
                _entry(
                    request_id, commit_seq, code="bad_request", message=f"request is at sequence {reply['commit_seq']}"
                )
            )
        elif reply.get("ok") is True:
            category = "already_present" if commit_seq <= previously_applied else "applied"
            report[category].append(_entry(request_id, commit_seq, reply=reply))
        elif bodyless_manifest and code == "dependency_missing":
            report["missing_manifests"].append(_entry(request_id, commit_seq, digest=request["args"]["digest"]))
        elif isinstance(error, dict) and error.get("retry") is True:
            report["held"].append(_entry(request_id, commit_seq, code=code, message=error.get("message")))
        else:
            report["refused"].append(
                _entry(
                    request_id,
                    commit_seq,
                    code=code,
                    message=error.get("message") if isinstance(error, dict) else None,
                    details=details,
                    reply=reply,
                )
            )
    return report
