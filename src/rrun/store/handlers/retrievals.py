# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Record verified retrievals without regressing the current seal's fact."""

from rrun.codes import LedgerError
from rrun.store.handlers import headline
from rrun.store.protocol import canonical_json, validate_digest


def record(ctx, args):
    """Record one copy or failed verification against an exact seal."""
    fields = {
        "run_id",
        "seal_number",
        "seal_digest",
        "kind",
        "selection_digest",
        "rest_disposition",
        "destination",
        "mover",
        "transfer_attempt",
        "transfer_receipt",
        "problems",
    }
    if set(args) != fields:
        raise ValueError("invalid retrieval fields")
    run_id = args["run_id"]
    number = args["seal_number"]
    digest = validate_digest(args["seal_digest"])
    kind = args["kind"]
    if not isinstance(run_id, str) or not run_id or type(number) is not int or number < 1:
        raise ValueError("invalid run or seal number")
    if kind not in ("complete", "partial", "failed"):
        raise ValueError("invalid retrieval kind")
    selection = args["selection_digest"]
    if selection is not None:
        validate_digest(selection)
    rest = args["rest_disposition"]
    if kind == "complete" and (selection is not None or rest is not None):
        raise ValueError("complete retrieval cannot have a selection or rest disposition")
    if kind == "partial" and (selection is None or rest not in ("on_site", "not_needed")):
        raise ValueError("partial retrieval requires selection and rest disposition")
    if kind == "failed" and rest not in (None, "on_site", "not_needed"):
        raise ValueError("invalid rest disposition")
    for name in ("destination", "mover"):
        if not isinstance(args[name], str) or not args[name] or "\0" in args[name]:
            raise ValueError("invalid " + name)
    attempt = args["transfer_attempt"]
    if attempt is not None and (not isinstance(attempt, str) or not attempt or "\0" in attempt):
        raise ValueError("invalid transfer attempt")
    receipt = args["transfer_receipt"]
    if receipt is not None and not isinstance(receipt, dict):
        raise ValueError("invalid transfer receipt")
    problems = args["problems"]
    if not isinstance(problems, list) or (kind != "failed" and problems):
        raise ValueError("invalid retrieval problems")
    seen = set()
    for problem in problems:
        if not isinstance(problem, dict) or set(problem) != {"path", "problem"}:
            raise ValueError("invalid retrieval problem")
        path, issue = problem["path"], problem["problem"]
        if (
            not isinstance(path, str)
            or not path
            or "\0" in path
            or issue not in ("missing", "mismatched")
            or (path, issue) in seen
        ):
            raise ValueError("invalid retrieval problem")
        seen.add((path, issue))
    db = ctx.connection
    seal = db.execute(
        "SELECT manifest_digest FROM seals WHERE run_id = ? AND seal_number = ?", (run_id, number)
    ).fetchone()
    if seal is None or seal["manifest_digest"] != digest:
        raise LedgerError("dependency_missing", "seal number and digest do not identify a stored seal", run_id=run_id)
    client = ctx.request["client"]
    receipt_json = canonical_json(receipt) if receipt is not None else None
    if kind != "failed":
        run = headline.snapshot(ctx, run_id)
        verified_attempt = attempt if receipt is not None else None
        old = db.execute(
            "SELECT * FROM retrievals WHERE run_id = ? AND seal_number = ? AND kind = ? AND selection_digest IS ? "
            "AND rest_disposition IS ? AND destination_path = ? AND host_id IS ? AND client_id = ? "
            "AND (? IS NULL OR transfer_attempt_id = ?)",
            (
                run_id,
                number,
                kind,
                selection,
                rest,
                args["destination"],
                client["host_id"],
                client["client_id"],
                verified_attempt,
                verified_attempt,
            ),
        ).fetchone()
        if old is not None:
            # A verified copy recorded before `repair not-needed` still revises that mark (Gap 7).
            revised = db.execute(
                "UPDATE runs SET retrieval_state = ?, retrieval_changed_at = ? WHERE run_id = ? AND "
                "current_seal_number = ? AND current_seal_digest = ? AND outputs_state = 'sealed' AND "
                "retrieval_state = 'not_needed'",
                (kind, ctx.at, run_id, number, digest),
            ).rowcount
            if revised:
                ctx.event(
                    kind="retrieval.recorded",
                    run_id=run_id,
                    detail={"retrieval_id": old["retrieval_id"], "seal_number": number, "kind": kind},
                )
                headline.changed(ctx, run)
            return {"retrieval_id": old["retrieval_id"], "recorded": False}
    row = db.execute(
        "INSERT INTO retrievals (run_id, seal_number, kind, host_id, client_id, destination_path, "
        "selection_digest, at, actor_id, mover, transfer_attempt_id, transfer_receipt_json, rest_disposition) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            run_id,
            number,
            kind,
            client["host_id"],
            client["client_id"],
            args["destination"],
            selection,
            ctx.at,
            ctx.actor_id,
            args["mover"],
            attempt,
            receipt_json,
            rest,
        ),
    )
    retrieval_id = row.lastrowid
    db.executemany(
        "INSERT INTO retrieval_problems (retrieval_id, path, problem) VALUES (?, ?, ?)",
        [(retrieval_id, path, issue) for path, issue in sorted(seen)],
    )
    if kind != "failed":
        db.execute(
            "UPDATE runs SET retrieval_state = CASE WHEN retrieval_state = 'complete' THEN 'complete' ELSE ? END, "
            "retrieval_changed_at = CASE WHEN retrieval_state = 'complete' THEN retrieval_changed_at ELSE ? END "
            "WHERE run_id = ? AND current_seal_number = ? AND current_seal_digest = ? AND outputs_state = "
            "'sealed'",
            (kind, ctx.at, run_id, number, digest),
        )
        copy = db.execute(
            "SELECT copy_id FROM manifest_copies WHERE digest = ? AND location_kind = 'fetched' AND location = ? "
            "AND host_id IS ? AND client_id = ? AND released_at IS NULL",
            (digest, args["destination"] + "/manifest.jsonl.gz", client["host_id"], client["client_id"]),
        ).fetchone()
        if copy is None:
            db.execute(
                "INSERT INTO manifest_copies (digest, location_kind, location, host_id, client_id, verified_at) "
                "VALUES (?, 'fetched', ?, ?, ?, ?)",
                (digest, args["destination"] + "/manifest.jsonl.gz", client["host_id"], client["client_id"], ctx.at),
            )
    ctx.event(
        kind="retrieval.recorded",
        run_id=run_id,
        detail={"retrieval_id": retrieval_id, "seal_number": number, "kind": kind},
    )
    if kind != "failed":
        headline.changed(ctx, run)
    return {"retrieval_id": retrieval_id, "recorded": True}
