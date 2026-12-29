# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Record endpoint receipt identities atomically with their seals."""

import json

from rrun.codes import LedgerError
from rrun.store.handlers import headline
from rrun.store.handlers.seals import record
from rrun.store.schema import format_time


def record_receipt(ctx, args):
    """Apply a numbered receipt once, even after an interrupted reply."""
    args = dict(args)
    holder = args.pop("holder", None)
    if not isinstance(holder, str) or not holder:
        raise ValueError("holder is required")
    run = headline.snapshot(ctx, args.get("run_id"))
    if run is None:
        raise LedgerError("dependency_missing", "run is not registered")
    if "replay" not in ctx.request:
        lock = ctx.connection.execute(
            "SELECT holder, lease_ends_at FROM locks WHERE name = ?", ("reconcile:" + run["site_key"],)
        ).fetchone()
        if lock is None or lock["holder"] != holder or lock["lease_ends_at"] <= format_time():
            raise LedgerError("reconcile_lock_lost", "site reconciliation lease is not held")
    number = args.pop("receipt_number", None)
    if type(number) is not int or number < 1:
        raise ValueError("receipt_number must be positive")
    run_id = args.get("run_id")
    rows = ctx.connection.execute(
        "SELECT detail_json FROM events WHERE run_id = ? AND kind = 'seal.receipt'", (run_id,)
    ).fetchall()
    for row in rows:
        prior = json.loads(row["detail_json"])
        if prior["receipt_number"] == number:
            if prior["args"] != args:
                raise ValueError("receipt number was already recorded with different contents")
            return {**prior["result"], "recorded": False}
        if prior["receipt_number"] > number:
            raise ValueError("a newer receipt is already recorded")
    payload = ctx.connection.execute(
        "SELECT outcome FROM jobs WHERE run_id = ? AND role != 'seal'", (run_id,)
    ).fetchall()
    # An abandoned run's seal is recorded once no job of it can run; the ledger may never learn how its jobs ended.
    ended = payload and all(row["outcome"] in ("succeeded", "failed", "cancelled") for row in payload)
    if run["launch_state"] != "abandoned" and not ended:
        raise LedgerError("seal_jobs_active", "payload jobs have not all reached a terminal state")
    result = record(ctx, args, emit_changes=False)
    ctx.event(kind="seal.receipt", run_id=run_id, detail={"receipt_number": number, "args": args, "result": result})
    headline.changed(ctx, run)
    return {**result, "recorded": True}


def register_seal_job(ctx, args):
    """Register one accepted seal job under the site lease."""
    import re

    fields = {"run_id", "holder", "name", "id", "visible_id", "resources", "allocation"}
    if set(args) != fields:
        raise ValueError("invalid seal job fields")
    run = ctx.connection.execute("SELECT * FROM runs WHERE run_id = ?", (args["run_id"],)).fetchone()
    if run is None:
        raise LedgerError("dependency_missing", "run is not registered")
    if not isinstance(args["holder"], str) or not args["holder"]:
        raise ValueError("holder is required")
    if "replay" not in ctx.request:
        lock = ctx.connection.execute(
            "SELECT holder, lease_ends_at FROM locks WHERE name = ?", ("reconcile:" + run["site_key"],)
        ).fetchone()
        if lock is None or lock["holder"] != args["holder"] or lock["lease_ends_at"] <= format_time():
            raise LedgerError("reconcile_lock_lost", "site reconciliation lease is not held")
    if not isinstance(args["name"], str) or not re.fullmatch(r"rrun-seal-[1-9][0-9]{0,19}", args["name"]):
        raise ValueError("invalid seal job name")
    for field in ("id", "visible_id"):
        if not isinstance(args[field], str) or not args[field] or "\0" in args[field]:
            raise ValueError("invalid scheduler identity")
    if (
        not isinstance(args["resources"], dict)
        or not isinstance(args["allocation"], dict)
        or set(args["resources"]) != set(args["allocation"])
    ):
        raise ValueError("invalid seal resource allocation")
    if any(
        not isinstance(k, str) or not k or type(v) not in (str, int) or not str(v) for k, v in args["resources"].items()
    ):
        raise ValueError("invalid requested resources")
    if any(v is not None and (type(v) not in (str, int) or not str(v)) for v in args["allocation"].values()):
        raise ValueError("invalid accepted resources")
    rows = ctx.connection.execute("SELECT * FROM jobs WHERE run_id = ? ORDER BY ordinal", (args["run_id"],)).fetchall()
    old = next((row for row in rows if row["job_name"] == args["name"]), None)
    if old is not None:
        if (
            old["role"] != "seal"
            or old["scheduler_job_id"] != args["id"]
            or old["scheduler_visible_id"] != args["visible_id"]
        ):
            raise ValueError("seal job identity conflicts with existing job")
        return {"name": args["name"], "id": args["id"], "created": False}
    if run["outputs_state"] != "open":
        raise LedgerError("seal_jobs_active", "outputs are already sealed")
    # As for a receipt above: the site's check of an abandoned run found that none of its jobs can run.
    if run["launch_state"] != "abandoned":
        active = [row for row in rows if row["outcome"] not in ("succeeded", "failed", "cancelled")]
        if any(row["role"] != "seal" for row in active):
            raise LedgerError("seal_jobs_active", "payload jobs have not all reached a terminal state")
        if active:
            raise ValueError("an outstanding seal job already exists")
    ordinal = max((row["ordinal"] for row in rows), default=-1) + 1
    ctx.connection.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, scheduler_visible_id, submitted_at) "
        "VALUES (?, ?, ?, 'seal', ?, ?, ?)",
        (args["run_id"], args["name"], ordinal, args["id"], args["visible_id"], ctx.at),
    )
    ctx.connection.executemany(
        "INSERT INTO job_resources (run_id, job_name, canonical_key, requested_value, accepted_value) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            (
                args["run_id"],
                args["name"],
                k,
                str(v),
                None if args["allocation"][k] is None else str(args["allocation"][k]),
            )
            for k, v in args["resources"].items()
        ],
    )
    ctx.event(kind="seal.job-submitted", run_id=args["run_id"], detail={"name": args["name"], "id": args["id"]})
    return {"name": args["name"], "id": args["id"], "created": True}


def runs(ctx, args):
    """List submitted run directories that may still need reconciliation, and apart from them abandoned ones.

    A client that does not read the second list leaves abandoned runs alone: no payload is to be submitted for them.
    """
    if set(args) != {"site"} or (args["site"] is not None and not isinstance(args["site"], str)):
        raise ValueError("site must be text or null")

    def listed(condition):
        rows = ctx.connection.execute(
            "SELECT run_id, site_key FROM runs WHERE " + condition + " AND run_directory IS NOT NULL "
            "AND site_key IS NOT NULL AND (? IS NULL OR site_key = ?) ORDER BY site_key, run_id",
            (args["site"], args["site"]),
        ).fetchall()
        return [dict(row) for row in rows]

    return {
        "runs": listed("launch_state = 'submitted' AND site_data_state != 'cleaned'"),
        # Without a recorded run directory no scheduler was ever called, and nothing is on the site to settle.
        "abandoned": listed("launch_state = 'abandoned' AND site_data_state = 'present'"),
    }


def record_cleanup(ctx, args):
    """Record a scratch target transition without duplicate events."""
    import os

    if set(args) != {"run_id", "holder", "path", "kind", "state", "reason"}:
        raise ValueError("invalid cleanup record")
    run = ctx.connection.execute("SELECT site_key FROM runs WHERE run_id = ?", (args["run_id"],)).fetchone()
    if run is None:
        raise LedgerError("dependency_missing", "run is not registered")
    if "replay" not in ctx.request:
        lock = ctx.connection.execute(
            "SELECT holder, lease_ends_at FROM locks WHERE name = ?", ("reconcile:" + run["site_key"],)
        ).fetchone()
        if lock is None or lock["holder"] != args["holder"] or lock["lease_ends_at"] <= format_time():
            raise LedgerError("reconcile_lock_lost", "site reconciliation lease is not held")
    if (
        not isinstance(args["path"], str)
        or not os.path.isabs(args["path"])
        or args["kind"] not in ("scratch_place", "node_local_scratch")
        or args["state"] not in ("pending", "removed")
        or not isinstance(args["reason"], str)
    ):
        raise ValueError("invalid cleanup target")
    row = ctx.connection.execute(
        "SELECT * FROM clean_targets WHERE run_id = ? AND path = ? AND target_kind = ?",
        (args["run_id"], args["path"], args["kind"]),
    ).fetchone()
    if row is None:
        target = ctx.connection.execute(
            "SELECT COALESCE(MAX(target_id), 0) + 1 FROM clean_targets WHERE run_id = ?", (args["run_id"],)
        ).fetchone()[0]
        state = "planned" if args["state"] == "pending" else "removed"
        ctx.connection.execute(
            "INSERT INTO clean_targets (run_id, target_id, target_kind, path, state, planned_at, removed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (args["run_id"], target, args["kind"], args["path"], state, ctx.at, ctx.at if state == "removed" else None),
        )
    else:
        target = row["target_id"]
        if row["state"] in ("removed", "verified") or args["state"] == "pending":
            return {"target_id": target, "changed": False}
        ctx.connection.execute(
            "UPDATE clean_targets SET state='removed', removed_at=? WHERE run_id=? AND target_id=?",
            (ctx.at, args["run_id"], target),
        )
    ctx.event(
        kind="scratch." + args["state"],
        run_id=args["run_id"],
        detail={"target_id": target, "path": args["path"], "reason": args["reason"]},
    )
    return {"target_id": target, "changed": True}


def receipt_status(ctx, args):
    """Return the highest recorded endpoint receipt number for a run."""
    if set(args) != {"run_id"} or not isinstance(args["run_id"], str) or not args["run_id"]:
        raise ValueError("run_id is required")
    rows = ctx.connection.execute(
        "SELECT detail_json FROM events WHERE run_id = ? AND kind = 'seal.receipt'", (args["run_id"],)
    ).fetchall()
    return {"receipt_number": max((json.loads(row["detail_json"])["receipt_number"] for row in rows), default=0)}
