# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Transactional annotations and run disposition actions."""

from rrun.codes import LedgerError
from rrun.store.handlers import headline
from rrun.store.handlers.ownership import require_owner


def _args(ctx, args, fields):
    if set(args) != fields | {"run_id"}:
        raise ValueError("invalid action fields")
    for field, value in args.items():
        if not isinstance(value, str) or not value.strip() or "\0" in value:
            raise ValueError("{} must be nonempty text".format(field))
    run = ctx.connection.execute("SELECT * FROM runs WHERE run_id = ?", (args["run_id"],)).fetchone()
    if run is None:
        raise LedgerError("dependency_missing", "run is not registered", run_id=args["run_id"])
    return run


def note(ctx, args):
    _args(ctx, args, {"text"})
    row = ctx.connection.execute(
        "INSERT INTO notes (run_id, actor_id, at, text) VALUES (?, ?, ?, ?)",
        (args["run_id"], ctx.actor_id, ctx.at, args["text"]),
    )
    ctx.event(kind="run.note", run_id=args["run_id"], detail={"text": args["text"], "note_id": row.lastrowid})
    return {"run_id": args["run_id"], "note_id": row.lastrowid}


def pin(ctx, args):
    run = _args(ctx, args, {"reason"})
    if run["site_data_state"] in ("cleaning", "cleaned"):
        raise LedgerError("pin_unavailable", "run data is being cleaned or has been cleaned")
    old = ctx.connection.execute("SELECT * FROM pins WHERE run_id = ?", (args["run_id"],)).fetchone()
    if old is not None:
        return {"run_id": args["run_id"], "pinned": False, "pin": dict(old)}
    ctx.connection.execute(
        "INSERT INTO pins (run_id, actor_id, at, reason) VALUES (?, ?, ?, ?)",
        (args["run_id"], ctx.actor_id, ctx.at, args["reason"]),
    )
    ctx.event(kind="run.pinned", run_id=args["run_id"], detail={"reason": args["reason"]})
    return {
        "run_id": args["run_id"],
        "pinned": True,
        "pin": {"run_id": args["run_id"], "actor_id": ctx.actor_id, "at": ctx.at, "reason": args["reason"]},
    }


def unpin(ctx, args):
    _args(ctx, args, set())
    old = ctx.connection.execute("SELECT * FROM pins WHERE run_id = ?", (args["run_id"],)).fetchone()
    if old is None:
        return {"run_id": args["run_id"], "removed": False}
    ctx.connection.execute("DELETE FROM pins WHERE run_id = ?", (args["run_id"],))
    ctx.event(kind="run.unpinned", run_id=args["run_id"], detail={"pin": dict(old)})
    return {"run_id": args["run_id"], "removed": True}


def abandon(ctx, args):
    base = {k: v for k, v in args.items() if k != "takeover"}
    run = _args(ctx, base, {"reason"})
    require_owner(ctx, args["run_id"], args.get("takeover"))
    active = ctx.connection.execute(
        "SELECT job_name FROM jobs WHERE run_id = ? AND (outcome IN ('pending', 'running') OR EXISTS ("
        "SELECT 1 FROM tasks WHERE tasks.run_id = jobs.run_id AND tasks.job_name = jobs.job_name "
        "AND tasks.outcome IN ('pending', 'running'))) ORDER BY ordinal",
        (args["run_id"],),
    ).fetchall()
    if active:
        raise LedgerError("abandon_jobs_active", "run has pending or running jobs", jobs=[r[0] for r in active])
    if run["launch_state"] == "abandoned":
        return {"run_id": args["run_id"], "abandoned": False, "reason": run["abandon_reason"]}
    ctx.connection.execute(
        "UPDATE runs SET launch_state = 'abandoned', abandon_reason = ?, launch_changed_at = ? WHERE run_id = ?",
        (args["reason"], ctx.at, args["run_id"]),
    )
    ctx.event(
        kind="run.abandoned",
        run_id=args["run_id"],
        field="launch",
        old=run["launch_state"],
        new="abandoned",
        detail={"reason": args["reason"]},
    )
    headline.changed(ctx, run)
    return {"run_id": args["run_id"], "abandoned": True, "reason": args["reason"]}


def not_needed(ctx, args):
    run = _args(ctx, args, {"reason"})
    if run["outputs_state"] != "sealed":
        raise LedgerError("repair_not_sealed", "outputs are still open")
    ctx.connection.execute(
        "UPDATE runs SET retrieval_state = 'not_needed', retrieval_changed_at = ? WHERE run_id = ?",
        (ctx.at, args["run_id"]),
    )
    ctx.event(
        kind="retrieval.not_needed",
        run_id=args["run_id"],
        field="retrieval",
        old=run["retrieval_state"],
        new="not_needed",
        detail={
            "reason": args["reason"],
            "seal_number": run["current_seal_number"],
            "seal_digest": run["current_seal_digest"],
        },
    )
    headline.changed(ctx, run)
    return {
        "run_id": args["run_id"],
        "retrieval": "not_needed",
        "seal_number": run["current_seal_number"],
        "seal_digest": run["current_seal_digest"],
    }


def _scheduler_jobs(ctx, run_id, condition):
    return [
        dict(row)
        for row in ctx.connection.execute(
            "SELECT job_name, scheduler_job_id, array_spec, outcome FROM jobs "
            "WHERE run_id = ? AND " + condition + " ORDER BY ordinal",
            (run_id,),
        )
    ]


def cancel(ctx, args):
    base = {key: value for key, value in args.items() if key != "takeover"}
    _args(ctx, base, {"reason"})
    run_id = args["run_id"]
    require_owner(ctx, run_id, args.get("takeover"))
    jobs = _scheduler_jobs(
        ctx,
        run_id,
        "scheduler_job_id IS NOT NULL AND (outcome IS NULL OR outcome NOT IN ('succeeded','failed','cancelled'))",
    )
    if jobs:
        ctx.event(kind="run.cancel_requested", run_id=run_id, detail={"reason": args["reason"], "jobs": jobs})
    return {"run_id": run_id, "jobs": jobs}


def _pending_jobs(ctx, run_id, change):
    jobs = _scheduler_jobs(ctx, run_id, "scheduler_job_id IS NOT NULL")
    targets = []
    for job in jobs:
        if change == "throttle" and not job["array_spec"]:
            continue
        tasks = ctx.connection.execute(
            "SELECT task_index, outcome FROM tasks WHERE run_id = ? AND job_name = ? ORDER BY task_index",
            (run_id, job["job_name"]),
        ).fetchall()
        pending = [task["task_index"] for task in tasks if task["outcome"] == "pending"]
        if tasks and not pending:
            continue
        if pending and len(pending) != len(tasks) and change != "throttle":
            targets.extend({**job, "task_index": index} for index in pending)
        elif pending or job["outcome"] == "pending":
            targets.append(job)
    return targets


def _predecessors(ctx, run, predecessor_id):
    predecessor = _args(ctx, {"run_id": predecessor_id}, set())
    if (
        predecessor_id == run["run_id"]
        or not run["site_key"]
        or not run["account"]
        or (run["site_key"], run["account"]) != (predecessor["site_key"], predecessor["account"])
    ):
        raise LedgerError("alter_dependency", "--after needs another run on the same site and account")
    jobs = _scheduler_jobs(ctx, predecessor_id, "role = 'payload'")
    if not jobs or any(not job["scheduler_job_id"] for job in jobs):
        raise LedgerError("alter_dependency", "--after needs a scheduler ID for every predecessor payload job")
    return jobs


def alter(ctx, args):
    base = {key: value for key, value in args.items() if key not in ("takeover", "value")}
    run = _args(ctx, base, {"change"})
    run_id, change, value = args["run_id"], args["change"], args.get("value")
    if change == "throttle":
        valid = type(value) is int and value > 0
    elif change == "after":
        valid = isinstance(value, str) and bool(value)
    else:
        valid = change in ("hold", "release", "no-after") and value is None
    if not valid:
        raise ValueError("invalid scheduler change")
    require_owner(ctx, run_id, args.get("takeover"))
    changes = {change: _predecessors(ctx, run, value) if change == "after" else value}
    jobs = _pending_jobs(ctx, run_id, change)
    ctx.event(kind="run.alter_requested", run_id=run_id, detail={"change": change, "value": value, "jobs": jobs})
    return {"run_id": run_id, "jobs": jobs, "changes": changes}
