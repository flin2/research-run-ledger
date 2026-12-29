# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Register and record retry submissions transactionally."""

import hashlib
import json

from rrun.codes import LedgerError
from rrun.model.outcome import aggregate_jobs
from rrun.store.handlers import headline
from rrun.store.handlers.ownership import require_owner
from rrun.store.handlers.submission import _record_receipts, _refresh_jobs, _reject_jobs, _run, _text


def _missing_array_task(spec, outcomes):
    """Detect missing planned indices without expanding an unbounded range."""
    for component in spec.split("%", 1)[0].split(","):
        first, separator, rest = component.partition("-")
        if not separator:
            indices = (int(first),)
        else:
            end, _, step = rest.partition(":")
            indices = range(int(first), int(end) + 1, int(step or 1))
        if any(index not in outcomes for index in indices):
            return True
    return False


def current_outcomes(conn, run_id):
    """Return per-planned-job task outcomes, replacing only attempted indices."""
    jobs = conn.execute("SELECT * FROM jobs WHERE run_id=? ORDER BY ordinal", (run_id,)).fetchall()
    current = {}
    for job in jobs:
        if job["role"] not in ("payload", "retry"):
            continue
        if job["outcome"] == "cancelled" and job["scheduler_job_id"] is None:
            if job["role"] == "payload":
                current[job["job_name"]] = {None: "cancelled"}
            continue
        original = job["job_name"] if job["role"] == "payload" else job["retry_of_job_name"]
        if job["role"] == "payload":
            current[original] = {}
        tasks = conn.execute(
            "SELECT task_index, outcome FROM tasks WHERE run_id=? AND job_name=?", (run_id, job["job_name"])
        ).fetchall()
        outcomes = {row["task_index"]: row["outcome"] or "pending" for row in tasks}
        if job["array_spec"] is None:
            current[original][None] = job["outcome"] or "pending"
        elif job["role"] == "retry":
            for index in map(int, job["array_spec"].split(",")):
                current[original][index] = outcomes.get(index, "unknown" if job["outcome"] == "unknown" else "pending")
        else:
            current[original].update(outcomes)
            if _missing_array_task(job["array_spec"], outcomes):
                current[original][None] = (
                    job["outcome"] or "pending" if job["outcome"] in (None, "pending", "running") else "unknown"
                )
    return current


def jobs_fact(conn, run_id):
    """Aggregate each task's current attempt, excluding all seals."""
    outcomes = current_outcomes(conn, run_id)
    return aggregate_jobs(
        {f"{name}:{index}": value for name, tasks in outcomes.items() for index, value in tasks.items()}
    ).fact


def register(ctx, args):
    """Register a retry batch, or return the batch whose receipts are incomplete."""
    if set(args) != {"run_id", "overrides", "seal_resources", "make_seal", "takeover"}:
        raise ValueError("invalid resubmit registration")
    run = _run(ctx, args["run_id"])
    require_owner(ctx, args["run_id"], args["takeover"])
    conn = ctx.connection
    if run["launch_state"] == "abandoned":
        raise LedgerError("resubmit_abandoned", "an abandoned run cannot be retried")
    if run["launch_state"] != "submitted":
        raise LedgerError("resubmit_launch", "run is not submitted")
    if run["site_data_state"] in ("cleaning", "cleaned"):
        raise LedgerError("resubmit_cleaned", "site data is being cleaned or has been cleaned")
    if conn.execute(
        "SELECT 1 FROM checkpoint_deps d JOIN runs source ON source.run_id=d.checkpoint_run_id "
        "WHERE d.run_id=? AND source.site_data_state IN ('cleaning', 'cleaned')",
        (args["run_id"],),
    ).fetchone():
        raise LedgerError("checkpoint_unavailable", "the checkpoint source is being cleaned or has been cleaned")
    for field in ("overrides", "seal_resources"):
        if not isinstance(args[field], dict) or any(
            not isinstance(k, str) or not k or type(v) not in (str, int) or not str(v) for k, v in args[field].items()
        ):
            raise ValueError("invalid resource values")
    if type(args["make_seal"]) is not bool:
        raise ValueError("make_seal must be boolean")
    events = conn.execute(
        "SELECT detail_json FROM events WHERE run_id=? AND kind='resubmit.registered' ORDER BY cursor",
        (args["run_id"],),
    ).fetchall()
    batches = [json.loads(row[0]) for row in events]
    if batches:
        latest = batches[-1]
        missing = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE run_id=? AND job_name IN ({}) "
            "AND scheduler_job_id IS NULL AND outcome IS NOT 'cancelled'".format(",".join("?" for _ in latest["jobs"])),
            (args["run_id"], *(j["name"] for j in latest["jobs"])),
        ).fetchone()[0]
        if missing:
            return {**latest, "resumed": True}
    rows = conn.execute("SELECT * FROM jobs WHERE run_id=? ORDER BY ordinal", (args["run_id"],)).fetchall()
    if any(row["outcome"] not in ("succeeded", "failed", "cancelled") for row in rows):
        raise LedgerError("resubmit_active", "a run job is not terminal")
    if run["outputs_state"] == "open":
        raise LedgerError("resubmit_unsealed", "reconcile the run's outputs before registering a new retry batch")
    current = current_outcomes(conn, args["run_id"])
    failed = {name: [i for i, state in tasks.items() if state == "failed"] for name, tasks in current.items()}
    failed = {name: indices for name, indices in failed.items() if indices}
    if not failed:
        raise LedgerError("resubmit_nothing_failed", "no current task has failed")
    number = len(batches) + 1
    ordinal = max(row["ordinal"] for row in rows) + 1
    used = {row["job_name"] for row in rows}
    jobs = []
    for original, indices in failed.items():
        suffix = hashlib.sha256((str(number) + ":" + original).encode()).hexdigest()[:11]
        name = "rt-" + suffix
        if name in used:
            raise ValueError("retry job name collision")
        used.add(name)
        resources = {
            r["canonical_key"]: r["requested_value"]
            for r in conn.execute(
                "SELECT * FROM job_resources WHERE run_id=? AND job_name=?", (args["run_id"], original)
            )
        }
        resources.update(args["overrides"])
        array = None if indices == [None] else ",".join(str(i) for i in sorted(indices))
        jobs.append({"name": name, "retry_of": original, "array": array, "resources": resources})
        conn.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, retry_of_job_name, array_spec, outcome) "
            "VALUES (?, ?, ?, 'retry', ?, ?, 'pending')",
            (args["run_id"], name, ordinal, original, array),
        )
        ordinal += 1
    if args["make_seal"]:
        name = "rs-" + hashlib.sha256(str(number).encode()).hexdigest()[:11]
        if name in used:
            raise ValueError("seal job name collision")
        conn.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome) VALUES (?, ?, ?, 'seal', 'pending')",
            (args["run_id"], name, ordinal),
        )
        conn.executemany(
            "INSERT INTO job_dependencies VALUES (?, ?, ?, 'any')", [(args["run_id"], name, j["name"]) for j in jobs]
        )
        jobs.append({"name": name, "retry_of": None, "array": None, "resources": args["seal_resources"]})
    for job in jobs:
        conn.executemany(
            "INSERT INTO job_resources (run_id, job_name, canonical_key, requested_value) VALUES (?, ?, ?, ?)",
            [(args["run_id"], job["name"], k, str(v)) for k, v in job["resources"].items()],
        )
    conn.execute(
        "UPDATE runs SET outputs_state='open', current_seal_number=NULL, current_seal_digest=NULL, "
        "expectations_state=NULL, retrieval_state='none', retrieval_seal_number=NULL, retrieval_seal_digest=NULL, "
        "outputs_changed_at=?, retrieval_changed_at=?, jobs_state='pending', jobs_changed_at=? WHERE run_id=?",
        (ctx.at, ctx.at, ctx.at, args["run_id"]),
    )
    batch = {"run_id": args["run_id"], "number": number, "jobs": jobs}
    ctx.event(kind="resubmit.registered", run_id=args["run_id"], detail=batch)
    headline.changed(ctx, run)
    return {**batch, "resumed": False}


def record(ctx, args):
    """Record a batch's scheduler receipts and where its submission stopped, if it did, atomically.

    ``rejection`` names a job that the scheduler refused, ``unknown`` one that it was asked for and does not know.
    """
    fields = {"run_id", "number", "jobs"}
    if set(args) not in (fields, fields | {"rejection"}, fields | {"unknown"}):
        raise ValueError("invalid resubmit receipts")
    run_id = args["run_id"]
    run = _run(ctx, run_id)
    events = ctx.connection.execute(
        "SELECT detail_json FROM events WHERE run_id=? AND kind='resubmit.registered' ORDER BY cursor",
        (run_id,),
    ).fetchall()
    batches = [json.loads(row[0]) for row in events]
    batch = next((b for b in batches if b["number"] == args["number"]), None)
    if batch is None:
        raise ValueError("unknown resubmit batch")
    planned = [job["name"] for job in batch["jobs"]]
    if set(args) == fields:
        _record_receipts(ctx, run_id, args["jobs"], set(planned))
        kind = "resubmit.submitted"
    else:
        stopped = args["rejection" if "rejection" in args else "unknown"]
        if not isinstance(stopped, dict) or set(stopped) != {"job", "reason"} or stopped["job"] not in planned:
            raise ValueError("invalid end of a retry submission")
        reason = _text(stopped["reason"], "reason")
        index = planned.index(stopped["job"])
        _record_receipts(ctx, run_id, args["jobs"], set(planned[:index]))
        if "rejection" in args:
            _reject_jobs(ctx, run_id, planned[index:], reason)
            kind = "resubmit.rejected"
        else:
            # A later resubmit continues the batch, since these jobs still have no ID.
            ctx.connection.executemany(
                "UPDATE jobs SET outcome='unknown' WHERE run_id=? AND job_name=? AND scheduler_job_id IS NULL",
                [(run_id, name) for name in planned[index:]],
            )
            kind = "resubmit.unknown"
    _refresh_jobs(ctx, run_id)
    ctx.event(kind=kind, run_id=run_id, detail={key: val for key, val in args.items() if key != "run_id"})
    headline.changed(ctx, run)
    return {**args, "observed_at": ctx.at}
