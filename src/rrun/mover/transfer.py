# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Call the configured transfer command through its versioned JSON contract."""

from dataclasses import dataclass
from functools import cache
import json
import os
import re
import signal
import subprocess
import tempfile
from typing import Any, Sequence
import uuid

from rrun.client.client import Client, _raise_reply_error
from rrun.codes import LedgerError
from rrun.common.checkpoints import checkpoint
from rrun.common.config import Config
from rrun.common.output import ENVELOPE_SCHEMA, EXIT_TABLE, ToolError
from rrun.common.runner import _Terminated
from rrun.common.sites import ABSENT, Site


ACCEPTED_CONTRACT_VERSIONS = (1,)
_EXIT_CLASSES = dict(EXIT_TABLE)
_CODE = re.compile(r"[a-z][a-z0-9_]*")
_PUBLISHED = ("published", "already_present")
_DONE = (*_PUBLISHED, "nothing_selected")


@dataclass(frozen=True)
class _Reply:
    status: int
    result: dict[str, Any] | None
    error: dict[str, Any] | None

    @property
    def code(self) -> str | None:
        return self.error["code"] if self.error is not None else None

    def require_success(self) -> dict[str, Any]:
        if self.status == 130:
            raise KeyboardInterrupt
        if self.status == 143:
            raise _Terminated
        if self.error is not None:
            # ToolError carries the external code without a dependency on the ledger's registry.
            raise ToolError(**self.error, exit_class=_EXIT_CLASSES[self.status], result=self.result)
        if self.result is None:
            raise LedgerError("transfer_reply_unknown", "transfer command returned no result")
        return self.result

    def copy_result(self) -> dict[str, Any]:
        result = self.result or {}
        outcome = result.get("outcome")
        if self.status == 6 and self.code == "cleanup_pending":
            if outcome in _PUBLISHED and _attempt(result):
                return {**result, "cleanup_error": self.error}
            raise LedgerError("transfer_reply_unknown", "transfer command reported cleanup without a published attempt")
        result = self.require_success()
        if outcome not in _DONE or (outcome in _PUBLISHED and not _attempt(result)):
            raise LedgerError("transfer_reply_unknown", "transfer command did not identify a completed copy")
        return result


def _attempt(result: dict[str, Any] | None) -> str | None:
    attempt = result.get("attempt") if result is not None else None
    if attempt is not None and (not isinstance(attempt, str) or not attempt.strip() or "\0" in attempt):
        raise LedgerError("transfer_reply_unknown", "transfer command returned an invalid attempt ID")
    return attempt


def _read_reply(stdout: bytes, status: int) -> _Reply:
    killed = status in (-signal.SIGINT, -signal.SIGTERM)
    if killed:
        status = 128 - status
    try:
        envelope = json.loads(stdout.rstrip().rsplit(b"\n", 1)[-1])
        if not isinstance(envelope, dict) or set(envelope) != {"schema", "ok", "result", "error"}:
            raise ValueError
        schema, ok, result, error = (envelope[key] for key in ("schema", "ok", "result", "error"))
        if (
            type(schema) is not int
            or schema != ENVELOPE_SCHEMA
            or ok is not (status == 0)
            or status not in _EXIT_CLASSES
            or (result is not None and not isinstance(result, dict))
        ):
            raise ValueError
        if ok:
            if error is not None:
                raise ValueError
        elif (
            not isinstance(error, dict)
            or set(error) != {"code", "message", "retry", "fix"}
            or not isinstance(error["code"], str)
            or _CODE.fullmatch(error["code"]) is None
            or not isinstance(error["message"], str)
            or type(error["retry"]) is not bool
            or (error["fix"] is not None and not isinstance(error["fix"], str))
        ):
            raise ValueError
    except (ValueError, RecursionError) as exc:
        if killed:
            # A command killed by a signal may have left only event lines.
            return _Reply(status, None, None)
        raise LedgerError(
            "transfer_reply_unknown", f"transfer command returned an invalid envelope (exit {status})"
        ) from exc
    return _Reply(status, result, error)


def _invoke(command: tuple[str, ...], *args: str, moving: bool = False) -> _Reply:
    try:
        child = subprocess.Popen([*command, *args], stdout=subprocess.PIPE)
    except OSError as exc:
        raise LedgerError("transfer_command_unreachable", f"could not start the transfer command: {exc}") from exc
    with child:
        if moving:
            checkpoint("transfer.started")
        try:
            stdout, _ = child.communicate()
        except _Terminated:
            child.terminate()
            try:
                child.communicate(timeout=1)
            except subprocess.TimeoutExpired:
                child.kill()
            raise
    return _read_reply(stdout, child.returncode)


@cache
def _contract_version(command: tuple[str, ...]) -> int:
    result = _invoke(command, "version", "--json").require_success()
    version = result.get("contract_version")
    if type(version) is not int:
        raise LedgerError("transfer_reply_unknown", "transfer command returned an invalid contract version")
    return version


def _check_version(command: tuple[str, ...]) -> None:
    version = _contract_version(command)
    if version not in ACCEPTED_CONTRACT_VERSIONS:
        raise LedgerError(
            "transfer_contract_unsupported",
            f"transfer contract {version} is unsupported; accepted versions: {ACCEPTED_CONTRACT_VERSIONS}",
        )


def _operand(path: str | os.PathLike[str], site: Site | None) -> str:
    if site is None:
        return os.fspath(path)
    key = site.tables["transfer"]["site"]
    return f"{site.key if key is ABSENT else key}:{os.fspath(path)}"


class Transfer:
    """Snapshot and retrieval copies backed by one ledger client and transfer command."""

    def __init__(self, client: Client, config: Config) -> None:
        self.client = client
        command = config.values["transfer"]["command"]
        if command is ABSENT:
            raise LedgerError("transfer_needed", "configure transfer.command to use the transfer mover")
        self.command = tuple(command)

    def _register(self, op: str, args: dict[str, Any]) -> dict[str, Any]:
        reply = self.client.register(op, args)
        if reply.get("ok") is not True:
            _raise_reply_error(reply)
        if self.client._reply_disposition(reply) != "applied" or not isinstance(reply.get("result"), dict):
            raise LedgerError("internal", f"store did not acknowledge {op} with a result")
        return reply["result"]

    def _request(self, fields: dict[str, Any], takeover: str | None) -> dict[str, Any]:
        try:
            return self._register("transfer.request", fields)
        except LedgerError as exc:
            if exc.code not in {"transfer_elsewhere", "transfer_paths_differ"} or takeover is None:
                raise
            return self._takeover(fields, takeover, exc.details["transfer_request_id"])

    def _takeover(self, fields: dict[str, Any], reason: str, previous_request: str) -> dict[str, Any]:
        return self._register(
            "transfer.takeover", {**fields, "reason": reason, "expected_request_id": previous_request}
        )

    def _record_attempt(self, request_id: str, reply: _Reply) -> str | None:
        attempt = _attempt(reply.result)
        if attempt is not None:
            self._register("transfer.attempt", {"transfer_request_id": request_id, "attempt_id": attempt})
        return attempt

    def _start_copy(self, argv: list[str], files: tuple[str, ...] | None) -> _Reply:
        if files is None:
            return _invoke(self.command, *argv, "--if-exists", "same", "--read-only", moving=True)
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=os.environ.get("DIR_SCRATCH") or self.client.state_dir,
            prefix="transfer-files-",
        ) as selection:
            selection.writelines(name + "\n" for name in files)
            selection.flush()
            return _invoke(self.command, *argv, "--files-from", selection.name, moving=True)

    def copy(
        self,
        source: str | os.PathLike[str],
        destination: str | os.PathLike[str],
        *,
        run_id: str,
        project: str,
        purpose: str,
        source_site: Site | None = None,
        destination_site: Site | None = None,
        seal_number: int | None = None,
        selection_digest: str | None = None,
        files: Sequence[str] | None = None,
        yes_large: bool = False,
        takeover: str | None = None,
        defer_final: bool = False,
    ) -> dict[str, Any]:
        """Copy once by request ID, resuming an open attempt when found.

        - A site operand uses SITE:PATH with the configured transfer site override.
        - For a retrieval, files lists the selected files, symlinks and empty directories.
        - On pending cleanup, cleanup_error holds the error fields to report after comparison.
        """
        if purpose == "snapshot" and files is None:
            selection = None
        elif purpose == "retrieval" and files is not None:
            selection = tuple(files)
            for name in selection:
                if any(separator in name for separator in ("\n", "\r", "\0")):
                    raise LedgerError(
                        "transfer_selection_unsupported",
                        f"the transfer command cannot carry selected path {name!r}",
                    )
        else:
            raise ValueError("snapshot copies take no files list and retrieval copies require one")
        fields = {
            "run_id": run_id,
            "purpose": purpose,
            "seal_number": seal_number,
            "selection_digest": selection_digest,
            "source_path": _operand(source, source_site),
            "destination_path": _operand(destination, destination_site),
            "transfer_request_id": str(uuid.uuid4()),
        }
        request = self._request(fields, takeover)["request"]
        reply = self._request_reply(request, project, selection, yes_large)
        if reply.code == "attempt_not_found" and takeover is not None:
            # A second request ID is needed even if the first request was created by this call.
            fields["transfer_request_id"] = str(uuid.uuid4())
            request = self._takeover(fields, takeover, request["transfer_request_id"])["request"]
            reply = self._request_reply(request, project, selection, yes_large)
        request_id = request["transfer_request_id"]

        # Busy and ownership errors can be resolved while the same attempt remains open.
        if reply.status in (1, 2, 3) and reply.code not in {"busy", "not_owner", "attempt_not_found"}:
            self.finalize(request_id, reply.code)
        result = reply.copy_result()
        if defer_final:
            return {**result, "ledger_request_id": request_id}
        self.finalize(request_id, result["outcome"])
        return result

    def _request_reply(self, request, project, selection, yes_large) -> _Reply:
        request_id = request["transfer_request_id"]
        checkpoint("transfer.requested")
        _check_version(self.command)

        attempt = request["attempt_id"]
        if attempt is not None:
            return self._resume(request_id, attempt)
        argv = [
            "copy",
            request["source_path"],
            request["destination_path"],
            "--run",
            request["run_id"],
            "--project",
            project,
            "--request-id",
            request_id,
            "--json",
        ]
        if yes_large:
            argv.append("--yes-large")
        reply = self._start_copy(argv, selection)
        attempt = self._record_attempt(request_id, reply)
        if attempt is not None and reply.status == 6 and reply.code == "attempt_open":
            return self._resume(request_id, attempt)
        return reply

    def finalize(self, request_id: str, outcome: str) -> None:
        """Close a request after its copy has been accepted or rejected."""
        self._register("transfer.final", {"transfer_request_id": request_id, "outcome": outcome})

    def _resume(self, request_id: str, attempt: str) -> _Reply:
        reply = _invoke(self.command, "resume", attempt, "--json", moving=True)
        self._record_attempt(request_id, reply)
        return reply

    def receipt(self, attempt: str) -> tuple[dict[str, Any] | None, list[dict[str, Any]] | None]:
        """Read the compact receipt and per-path entries from the attempt."""
        _check_version(self.command)
        result = _invoke(self.command, "receipt", attempt, "--files", "--json").require_success()
        receipt = result.get("receipt")
        files = result.get("files")
        if (
            not {"receipt", "files"} <= result.keys()
            or (receipt is not None and not isinstance(receipt, dict))
            or (files is not None and not isinstance(files, list))
        ):
            raise LedgerError("transfer_reply_unknown", "transfer command returned an invalid receipt result")
        return receipt, files
