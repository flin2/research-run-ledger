# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Observation lease and cache operations."""

from datetime import timedelta
from typing import Any

from rrun.codes import LedgerError
from rrun.store.handlers import headline
from rrun.store.schema import format_time, parse_time


def lock(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Acquire, renew, or release a site lease transactionally."""
    if set(args) - {"site", "holder", "action", "lease_seconds"}:
        raise ValueError("unknown observe.lock arguments")
    site, holder = args.get("site"), args.get("holder")
    if any(not isinstance(v, str) or not v or "\x00" in v for v in (site, holder)):
        raise ValueError("site and holder must be nonempty text")
    action = args.get("action", "acquire")
    if action not in {"acquire", "renew", "release"}:
        raise ValueError("action must be acquire, renew, or release")
    seconds = args.get("lease_seconds", 120)
    if type(seconds) is not int or not 1 <= seconds <= 86400:
        raise ValueError("lease_seconds must be an integer between 1 and 86400")
    at = format_time()
    name = "reconcile:" + site
    row = ctx.connection.execute("SELECT * FROM locks WHERE name = ?", (name,)).fetchone()
    active = row is not None and row["lease_ends_at"] > at
    if active and row["holder"] != holder:
        raise LedgerError(
            "reconcile_busy",
            "site reconciliation is already in progress",
            holder=row["holder"],
            lease_ends_at=row["lease_ends_at"],
        )
    if action == "release":
        if row is not None and row["holder"] == holder:
            ctx.connection.execute("DELETE FROM locks WHERE name = ?", (name,))
            return {"released": True}
        return {"released": False}
    if action == "renew" and (not active or row["holder"] != holder):
        raise LedgerError("reconcile_lock_lost", "site reconciliation lease has expired")
    end = format_time(parse_time(at) + timedelta(seconds=seconds))
    acquired = row["acquired_at"] if active else at
    ctx.connection.execute(
        "INSERT INTO locks (name, holder, acquired_at, lease_ends_at) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(name) DO UPDATE SET holder=excluded.holder, acquired_at=excluded.acquired_at, "
        "lease_ends_at=excluded.lease_ends_at",
        (name, holder, acquired, end),
    )
    return {"holder": holder, "acquired_at": acquired, "lease_ends_at": end}


def last(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Return the site's most recent successful and failed observations."""
    if set(args) != {"site"} or not isinstance(args["site"], str) or not args["site"]:
        raise ValueError("observe.last requires a nonempty site")
    row = ctx.connection.execute("SELECT * FROM site_observations WHERE site_key = ?", (args["site"],)).fetchone()
    return {"observation": None if row is None else dict(row)}


def jobs(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Return site jobs with their observation eligibility."""
    from rrun.store.queries import observation_jobs

    if set(args) != {"site", "now", "unknown_poll_days"}:
        raise ValueError("observe.jobs requires site, now, and unknown_poll_days")
    if not isinstance(args["site"], str) or not args["site"]:
        raise ValueError("site must be nonempty")
    days = args["unknown_poll_days"]
    if type(days) is not int or days < 0:
        raise ValueError("unknown_poll_days must be nonnegative")
    return {"jobs": observation_jobs(ctx.connection, args["site"], args["now"], days)}


def _evidence_from_row(row):
    from rrun.model.evidence import JobEvidence

    return JobEvidence(
        scheduler_state=row["state_word"],
        exit_status=row["exit_status"],
        exit_signal=row["exit_signal"],
        exit_receipt=row["exit_receipt"],
        restart=row["restart_number"],
        started_at=parse_time(row["started_at"]) if row["started_at"] else None,
        ended_at=parse_time(row["ended_at"]) if row["ended_at"] else None,
        observed_at=parse_time(row["observed_at"]) if row["observed_at"] else None,
        deleted=bool(row["deleted"]),
        notes=tuple(__import__("json").loads(row["evidence_note"])) if row["evidence_note"] else (),
    )


def _execution(value, observed_at):
    from rrun.model.evidence import JobEvidence
    from rrun.model.facts import JOB_STATES

    required = {"job_id", "index", "restart", "state", "evidence"}
    if not isinstance(value, dict) or not required <= set(value) or set(value) - (required | {"reason", "node_list"}):
        raise ValueError("invalid execution")
    if any(value.get(k) is not None and not isinstance(value[k], str) for k in ("reason", "node_list")):
        raise ValueError("invalid execution description")
    if not isinstance(value["job_id"], str) or not value["job_id"]:
        raise ValueError("invalid execution job ID")
    if value["index"] is not None and (type(value["index"]) is not int or value["index"] < 0):
        raise ValueError("invalid task index")
    if type(value["restart"]) is not int or value["restart"] < 0 or value["state"] not in JOB_STATES:
        raise ValueError("invalid execution state or restart")
    evidence = value["evidence"]
    allowed = {
        "scheduler_state",
        "exit_status",
        "exit_signal",
        "exit_receipt",
        "restart",
        "started_at",
        "ended_at",
        "observed_at",
        "deleted",
        "notes",
    }
    if not isinstance(evidence, dict) or set(evidence) - allowed:
        raise ValueError("invalid execution evidence")
    data = dict(evidence)
    for key in ("started_at", "ended_at", "observed_at"):
        if data.get(key) is not None:
            data[key] = parse_time(data[key])
    if data.get("observed_at") is None:
        data["observed_at"] = parse_time(observed_at)
    data["notes"] = tuple(data.get("notes", ()))
    if data.get("restart") not in (None, value["restart"]):
        raise ValueError("execution restart does not match evidence")
    data["restart"] = value["restart"]
    return JobEvidence(**data)


def apply(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Apply one site's scheduler snapshot under its lease."""
    from rrun.model.evidence import JobEvidence, merge
    from rrun.model.facts import RunFacts, set_jobs
    from rrun.model.outcome import TaskAttempt, aggregate_array
    from rrun.store.handlers.resubmit import jobs_fact
    from rrun.store.protocol import canonical_json
    from rrun.store.queries import observation_job_key

    if set(args) != {"site", "holder", "observation"}:
        raise ValueError("observe.apply requires site, holder, and observation")
    site, holder, obs = args["site"], args["holder"], args["observation"]
    if not isinstance(site, str) or not site or not isinstance(holder, str) or not holder or not isinstance(obs, dict):
        raise ValueError("invalid observation arguments")
    if not ctx.request.get("replay"):
        lock_row = ctx.connection.execute(
            "SELECT holder, lease_ends_at FROM locks WHERE name = ?", ("reconcile:" + site,)
        ).fetchone()
        if lock_row is None or lock_row["holder"] != holder or lock_row["lease_ends_at"] <= format_time():
            raise LedgerError("reconcile_lock_lost", "site reconciliation lease is not held")
    if set(obs) - {"scheduler", "observed_at", "complete", "executions", "failure", "covered"}:
        raise ValueError("unknown observation fields")
    at = obs.get("observed_at")
    parse_time(at)
    scheduler = obs.get("scheduler")
    if not isinstance(scheduler, str) or not scheduler or type(obs.get("complete")) is not bool:
        raise ValueError("invalid scheduler or completeness")
    failure = obs.get("failure")
    if failure is not None:
        if (
            not isinstance(failure, dict)
            or set(failure) != {"code", "message"}
            or any(not isinstance(failure[k], str) or not failure[k] for k in failure)
        ):
            raise ValueError("invalid observation failure")
        ctx.connection.execute(
            "INSERT INTO site_observations (site_key, last_failed_at, last_failed_code, last_failed_message) "
            "VALUES (?, ?, ?, ?) ON CONFLICT(site_key) DO UPDATE SET last_failed_at=excluded.last_failed_at, "
            "last_failed_code=excluded.last_failed_code, last_failed_message=excluded.last_failed_message "
            "WHERE site_observations.last_failed_at IS NULL "
            "OR site_observations.last_failed_at <= excluded.last_failed_at",
            (site, at, failure["code"], failure["message"]),
        )
        return {"changed": 0, "failed": True}
    executions = obs.get("executions")
    if not isinstance(executions, list):
        raise ValueError("executions must be a list")
    latest = {}
    for item in executions:
        evidence = _execution(item, at)
        key = item["job_id"], item["index"]
        if key not in latest or item["restart"] > latest[key][0]:
            latest[key] = (item["restart"], evidence, item["state"])
    if obs["complete"]:
        ctx.connection.execute(
            "INSERT INTO site_observations (site_key, last_good_at, last_good_answer_json) VALUES (?, ?, ?) "
            "ON CONFLICT(site_key) DO UPDATE SET last_good_at=excluded.last_good_at, "
            "last_good_answer_json=excluded.last_good_answer_json WHERE site_observations.last_good_at IS NULL "
            "OR site_observations.last_good_at <= excluded.last_good_at",
            (site, at, canonical_json(obs)),
        )
    covered = obs.get("covered")
    if not isinstance(covered, list) or any(
        not isinstance(v, list) or len(v) != 2 or any(not isinstance(x, str) for x in v) for v in covered
    ):
        raise ValueError("covered must contain run and job name pairs")
    covered = {tuple(pair) for pair in covered}
    tracked = ctx.connection.execute(
        "SELECT j.* FROM jobs j JOIN runs r ON r.run_id=j.run_id WHERE r.site_key=? AND j.scheduler_job_id IS NOT NULL",
        (site,),
    ).fetchall()
    changed = 0
    runs = set()
    for job in tracked:
        run, name = job["run_id"], job["job_name"]
        job_id, single_index = observation_job_key(scheduler, job["scheduler_job_id"])
        if (run, name) not in covered:
            continue
        existing_tasks = ctx.connection.execute(
            "SELECT * FROM tasks WHERE run_id=? AND job_name=?", (run, name)
        ).fetchall()
        indices = {row["task_index"] for row in existing_tasks} | {
            index for jid, index in latest if jid == job_id and index is not None
        }
        if single_index is not None:
            indices = {single_index}
        targets = sorted(indices) if indices else [None]
        for index in targets:
            oldrow = job if index is None else next((r for r in existing_tasks if r["task_index"] == index), None)
            selected = latest.get((job_id, index))
            if selected is None:
                if not obs["complete"] or oldrow is None:
                    continue
                new_evidence, new_state = JobEvidence(observed_at=parse_time(at)), "unknown"
            else:
                _, new_evidence, new_state = selected
            old = _evidence_from_row(oldrow) if oldrow is not None and oldrow["outcome"] is not None else None
            merged = merge(
                scheduler,
                old,
                new_evidence,
                old_state=oldrow["outcome"] if old is not None else None,
                new_state=new_state,
            )
            if old is not None and merged.evidence == old:
                continue
            state = new_state
            ev = merged.evidence
            first = oldrow["first_unknown_at"] if oldrow is not None else None
            first = (at if merged.restarted else first or at) if state == "unknown" else None

            def ts(value):
                return format_time(value) if value else None

            fields = (
                ev.scheduler_state,
                ev.exit_status,
                ev.exit_signal,
                ev.exit_receipt,
                ev.restart,
                int(ev.deleted),
                ts(ev.started_at),
                ts(ev.ended_at),
                ts(ev.observed_at),
                state,
                first,
                canonical_json(list(ev.notes)) if ev.notes else None,
            )
            columns = (
                "state_word",
                "exit_status",
                "exit_signal",
                "exit_receipt",
                "restart_number",
                "deleted",
                "started_at",
                "ended_at",
                "observed_at",
                "outcome",
                "first_unknown_at",
                "evidence_note",
            )
            old_fields = tuple(oldrow[c] for c in columns) if oldrow is not None else None
            substantive = old_fields is None or any(
                fields[i] != old_fields[i] for i in range(len(fields)) if columns[i] != "observed_at"
            )
            if index is None:
                ctx.connection.execute(
                    "UPDATE jobs SET " + ", ".join(c + "=?" for c in columns) + " WHERE run_id=? AND job_name=?",
                    (*fields, run, name),
                )
            else:
                ctx.connection.execute(
                    "INSERT INTO tasks (run_id, job_name, task_index, "
                    + ", ".join(columns)
                    + ") VALUES ("
                    + ", ".join("?" for _ in range(3 + len(columns)))
                    + ") ON CONFLICT(run_id, job_name, task_index) DO UPDATE SET "
                    + ", ".join(c + "=excluded." + c for c in columns),
                    (run, name, index, *fields),
                )
            if substantive:
                changed += 1
                ctx.event(
                    kind="observe.evidence",
                    run_id=run,
                    field=name if index is None else "{}[{}]".format(name, index),
                    old=oldrow["outcome"] if oldrow is not None else None,
                    new=state,
                )
            runs.add(run)
        if indices:
            tasks = ctx.connection.execute(
                "SELECT task_index, restart_number, outcome, first_unknown_at FROM tasks WHERE run_id=? AND job_name=?",
                (run, name),
            ).fetchall()
            state = aggregate_array(
                TaskAttempt(t["task_index"], t["restart_number"] or 0, t["outcome"] or "unknown") for t in tasks
            ).outcome
            unknown_times = [
                t["first_unknown_at"] for t in tasks if t["outcome"] == "unknown" and t["first_unknown_at"]
            ]
            first = min(unknown_times) if state == "unknown" and unknown_times else None
            if state != job["outcome"] or first != job["first_unknown_at"]:
                ctx.connection.execute(
                    "UPDATE jobs SET outcome=?, first_unknown_at=? WHERE run_id=? AND job_name=?",
                    (state, first, run, name),
                )
                runs.add(run)
    before = []
    for run in sorted(runs):
        old = headline.snapshot(ctx, run)
        target = jobs_fact(ctx.connection, run)
        oldstate = old["jobs_state"]
        if target != oldstate:
            set_jobs(RunFacts(jobs=oldstate), target, reopened=True)
            ctx.connection.execute("UPDATE runs SET jobs_state=?, jobs_changed_at=? WHERE run_id=?", (target, at, run))
            before.append(old)
    headline.changed(ctx, *before)
    return {"changed": changed, "failed": False}
