# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Small indexed store queries shared by the schema package and next stage."""

import json
from pathlib import Path
import sqlite3
from typing import Any


def database_directory(connection: sqlite3.Connection) -> Path | None:
    """Return the main database directory, or None for an in-memory database."""
    row = connection.execute("PRAGMA database_list").fetchone()
    if row is None or not row[2]:
        return None
    return Path(row[2]).resolve().parent


def latest_commit_sequence(connection: sqlite3.Connection) -> int:
    """Return the highest applied or explicitly skipped sequence."""
    applied = connection.execute("SELECT COALESCE(MAX(commit_seq), 0) FROM requests").fetchone()[0]
    skipped = connection.execute(
        "SELECT COALESCE(MAX(s.commit_seq), 0) FROM replay_window_skipped s "
        "JOIN replay_window w ON w.replay_window_id = s.replay_window_id "
        "WHERE w.actor_id IS NOT NULL OR w.close_reason IS NULL OR w.close_reason NOT LIKE 'rrun:archived:%'"
    ).fetchone()[0]
    return max(applied, skipped)


def next_commit_sequence(connection: sqlite3.Connection) -> int:
    """Return the next contiguous commit number while the caller holds the write lock."""
    return latest_commit_sequence(connection) + 1


def request_record(connection: sqlite3.Connection, request_id: str) -> dict[str, Any] | None:
    """Return a request's retained metadata without decoding its optional reply."""
    row = connection.execute(
        "SELECT request_id, client_id, operation, protocol_version, received_at, "
        "client_observed_at, outcome, reply_json, commit_seq, replayed "
        "FROM requests WHERE request_id = ?",
        (request_id,),
    ).fetchone()
    return None if row is None else dict(row)


def store_statistics(connection: sqlite3.Connection) -> dict[str, object]:
    """Count store records and files without reading or hashing their contents."""
    from pathlib import Path
    from rrun.store.schema import user_tables

    connection.execute("BEGIN")
    with connection:
        tables = {
            name: connection.execute('SELECT COUNT(*) FROM "{}"'.format(name.replace('"', '""'))).fetchone()[0]
            for name in user_tables(connection)
        }
        path = Path(connection.execute("PRAGMA database_list").fetchone()[2])
        database_bytes = path.stat().st_size
    files = [item for item in (path.parent / "manifests").rglob("*") if item.is_file()]
    return {
        "tables": tables,
        "database_bytes": database_bytes,
        "manifest_files": len(files),
        "manifest_bytes": sum(item.stat().st_size for item in files),
    }


def observation_jobs(
    connection: sqlite3.Connection, site: str, now: str, unknown_poll_days: int
) -> list[dict[str, Any]]:
    """Return tracked site jobs, with tasks and the derived stuck flag."""
    from rrun.model.evidence import is_stuck
    from rrun.store.schema import parse_time

    moment = parse_time(now)
    rows = connection.execute(
        "SELECT j.*, r.site_key, r.run_directory, r.run_root, r.account FROM jobs j "
        "JOIN runs r ON r.run_id = j.run_id WHERE r.site_key = ? AND j.scheduler_job_id IS NOT NULL "
        "ORDER BY j.run_id, j.ordinal",
        (site,),
    ).fetchall()
    jobs = []
    for row in rows:
        job = dict(row)
        first = job["first_unknown_at"]
        job["stuck"] = bool(
            job["outcome"] == "unknown" and first and is_stuck(parse_time(first), moment, unknown_poll_days)
        )
        job["tasks"] = [
            dict(task)
            for task in connection.execute(
                "SELECT * FROM tasks WHERE run_id = ? AND job_name = ? ORDER BY task_index",
                (job["run_id"], job["job_name"]),
            )
        ]
        jobs.append(job)
    return jobs


def observation_job_key(scheduler: str, job_id: str) -> tuple[str, int | None]:
    """Map a scheduler-visible job or task ID to the driver's execution key."""
    if scheduler == "slurm":
        from rrun.model.parsers.slurm import split_job_id

        parsed = split_job_id(job_id)
        return parsed.parent, parsed.index
    if scheduler == "torque":
        from rrun.model.parsers.torque import parent_job_id, split_job_id

        base, index, _ = split_job_id(job_id)
        return parent_job_id(job_id, base), index
    if scheduler == "direct":
        import re

        match = re.fullmatch(r"(direct-[0-9a-f]{12})(?:_([0-9]+))?", job_id)
        if match:
            return match[1], int(match[2]) if match[2] is not None else None
    return job_id, None


def resolve_run(
    connection: sqlite3.Connection, handle: str, project_id: str | None, *, include_submission: bool = False
) -> dict[str, Any]:
    """Resolve and return a run and its related records from one read snapshot."""
    connection.execute("BEGIN")
    with connection:
        run = inspection_run(connection, handle, project_id)
        run.pop("submitting_user")
        run.pop("last_observed_at")
        key = run.pop("project_key")
        run_id = run["run_id"]
        places = [
            dict(row)
            for row in connection.execute("SELECT * FROM run_storage_places WHERE run_id = ? ORDER BY name", (run_id,))
        ]
        jobs = []
        for row in connection.execute("SELECT * FROM jobs WHERE run_id = ? ORDER BY ordinal", (run_id,)):
            job = dict(row)
            job_key = (run_id, job["job_name"])
            job["tasks"] = [
                dict(task)
                for task in connection.execute(
                    "SELECT * FROM tasks WHERE run_id = ? AND job_name = ? ORDER BY task_index", job_key
                )
            ]
            job["resources"] = [
                dict(resource)
                for resource in connection.execute(
                    "SELECT * FROM job_resources WHERE run_id = ? AND job_name = ? ORDER BY canonical_key", job_key
                )
            ]
            jobs.append(job)
        if not include_submission:
            return {"run": run, "project_key": key, "storage_places": places, "jobs": jobs}
        spec = connection.execute("SELECT spec_text FROM run_specs WHERE run_id = ?", (run_id,)).fetchone()
        snapshot = None
        if run["snapshot_digest"] is not None:
            row = connection.execute(
                "SELECT * FROM snapshots WHERE project_id = ? AND manifest_digest = ?",
                (run["project_id"], run["snapshot_digest"]),
            ).fetchone()
            snapshot = None if row is None else dict(row)
        submission = {
            "spec_text": None if spec is None else spec["spec_text"],
            "snapshot": snapshot,
            "repositories": [
                dict(row)
                for row in connection.execute(
                    "SELECT layout_path, commit_id FROM run_repositories WHERE run_id = ? ORDER BY layout_path",
                    (run_id,),
                )
            ],
            "hostnames": [
                row["pattern"]
                for row in connection.execute(
                    "SELECT pattern FROM run_hostnames WHERE run_id = ? ORDER BY ordinal", (run_id,)
                )
            ],
            "expectations": [
                row["pattern"]
                for row in connection.execute(
                    "SELECT pattern FROM run_expectations WHERE run_id = ? ORDER BY ordinal", (run_id,)
                )
            ],
            "checkpoint_run_ids": [
                row["checkpoint_run_id"]
                for row in connection.execute(
                    "SELECT checkpoint_run_id FROM checkpoint_deps WHERE run_id = ? ORDER BY checkpoint_run_id",
                    (run_id,),
                )
            ],
            "dependencies": [
                dict(row)
                for row in connection.execute(
                    "SELECT job_name, after_job_name, condition FROM job_dependencies WHERE run_id = ? "
                    "ORDER BY job_name, after_job_name",
                    (run_id,),
                )
            ],
        }
        for event_kind, field in (("run.snapshot-placed", "placement"), ("run.submitted", "result")):
            event = connection.execute(
                "SELECT detail_json FROM events WHERE run_id = ? AND kind = ? ORDER BY cursor DESC LIMIT 1",
                (run_id, event_kind),
            ).fetchone()
            submission[field] = None if event is None else json.loads(event["detail_json"])
        return {"run": run, "project_key": key, "storage_places": places, "jobs": jobs, "submission": submission}


def run_headline(row: dict[str, Any]) -> tuple[str, str | None]:
    """Derive the display state from the five saved facts."""
    from rrun.model.facts import OutputsFact, RetrievalFact, RunFacts, headline

    return headline(
        RunFacts(
            launch=row["launch_state"],
            jobs=row["jobs_state"],
            outputs=OutputsFact(row["outputs_state"], row["current_seal_digest"], row["expectations_state"]),
            retrieval=RetrievalFact(row["retrieval_state"], row["retrieval_seal_digest"]),
            site_data=row["site_data_state"],
        )
    )


def saved_runs(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    """Return runs with their submitting user and most recent job observation."""
    return [
        dict(row)
        for row in connection.execute(
            "SELECT r.*, p.key AS project_key, a.user AS submitting_user, "
            "(SELECT MAX(observed_at) FROM (SELECT observed_at FROM jobs WHERE run_id=r.run_id "
            "UNION ALL SELECT observed_at FROM tasks WHERE run_id=r.run_id)) AS last_observed_at "
            "FROM runs r JOIN projects p ON p.project_id=r.project_id "
            "JOIN actors a ON a.actor_id=r.submitted_by ORDER BY r.registered_at DESC, r.run_id DESC"
        )
    ]


def inspection_run(connection: sqlite3.Connection, handle: str, project_id: str | None = None) -> dict[str, Any]:
    """Resolve a handle with bounded candidate reads and return one saved run."""
    from rrun.codes import LedgerError
    from rrun.model.ids import parse_runname

    if not isinstance(handle, str) or not handle or "\x00" in handle:
        raise ValueError("handle must be nonempty text")
    select = (
        "SELECT r.*, p.key AS project_key, a.user AS submitting_user, "
        "(SELECT MAX(observed_at) FROM (SELECT observed_at FROM jobs WHERE run_id=r.run_id "
        "UNION ALL SELECT observed_at FROM tasks WHERE run_id=r.run_id)) AS last_observed_at "
        "FROM runs r JOIN projects p ON p.project_id=r.project_id JOIN actors a ON a.actor_id=r.submitted_by "
    )
    scope = "r.project_id=? AND " if project_id is not None else ""
    prefix = (project_id,) if project_id is not None else ()
    original_handle = handle
    if handle != "@last":
        row = connection.execute(select + "WHERE " + scope + "r.run_id=?", prefix + (handle,)).fetchone()
        if row is not None:
            return dict(row)
        key, separator, rest = handle.partition("/")
        project = (
            connection.execute("SELECT project_id FROM projects WHERE key=?", (key,)).fetchone() if separator else None
        )
        if project is not None:
            if not rest or "/" in rest:
                raise LedgerError("invalid_handle", "invalid project-scoped handle {!r}".format(handle), handle=handle)
            scope += "r.project_id=? AND "
            prefix += (project[0],)
            handle = rest
    if handle == "@last":
        where = "WHERE " + scope[:-5] + " " if scope else ""
        row = connection.execute(
            select + where + "ORDER BY r.registered_at DESC, r.run_id ASC LIMIT 1", prefix
        ).fetchone()
        if row is not None:
            return dict(row)
    else:
        tests = []
        try:
            parse_runname(handle)
        except ValueError:
            pass
        else:
            tests.append(("substr(r.run_id,instr(r.run_id,'/')+1)=?", handle))
        tests.append(("r.label=?", handle))
        if len(handle) >= 4:
            tests.append(("instr(r.run_id,?)>0", handle))
        for condition, parameter in tests:
            count = connection.execute(
                "SELECT COUNT(*) FROM runs r WHERE " + scope + condition, prefix + (parameter,)
            ).fetchone()[0]
            if count == 1:
                return dict(connection.execute(select + "WHERE " + scope + condition, prefix + (parameter,)).fetchone())
            if count > 1:
                rows = connection.execute(
                    "SELECT r.run_id FROM runs r WHERE "
                    + scope
                    + condition
                    + " ORDER BY r.registered_at DESC, r.run_id ASC LIMIT 10",
                    prefix + (parameter,),
                ).fetchall()
                shown = [row[0] for row in rows]
                remaining = count - len(shown)
                suffix = "; {} more".format(remaining) if remaining else ""
                raise LedgerError(
                    "ambiguous_handle",
                    "ambiguous handle {!r}; candidates: {}{}".format(original_handle, ", ".join(shown), suffix),
                    handle=original_handle,
                    candidates=shown,
                    remaining=remaining,
                )
    raise LedgerError("run_not_found", "no run matches handle {!r}".format(original_handle), handle=original_handle)


def replaced_by(connection: sqlite3.Connection, runs: list) -> dict[str, list[str]]:
    """Map each of these run rows to the runs of its project whose stored spec names it in replaces, oldest first."""
    found: dict[str, list[str]] = {row["run_id"]: [] for row in runs}
    projects = {row["run_id"]: row["project_id"] for row in runs}
    if not projects:
        return found
    wanted = sorted(set(projects.values()))
    # One query for all the runs asked about. instr is a cheap filter, so only specs that replace a run are parsed.
    for row in connection.execute(
        "SELECT r.run_id, r.project_id, s.spec_text FROM runs r JOIN run_specs s ON s.run_id=r.run_id "
        "WHERE r.project_id IN ({}) AND instr(s.spec_text, ?)>0 ORDER BY r.registered_at, r.run_id".format(
            ",".join("?" * len(wanted))
        ),
        (*wanted, '"replaces":"'),
    ):
        older = json.loads(row["spec_text"]).get("replaces")
        if projects.get(older) == row["project_id"]:
            found[older].append(row["run_id"])
    return found


def inspection_runs_page(
    connection: sqlite3.Connection,
    filters: dict[str, Any],
    cutoff: str,
    stuck_cutoff: str,
    after: list | None,
    limit: int,
) -> list[dict[str, Any]]:
    """Query one descending page, with derived headline and saved evidence filters."""
    headline = """CASE
        WHEN r.launch_state='abandoned' THEN 'abandoned'
        WHEN r.launch_state='submit_unknown' THEN 'unknown'
        WHEN r.launch_state IN ('registered','staged') THEN 'queued'
        WHEN r.jobs_state='pending' THEN 'queued'
        WHEN r.jobs_state='running' THEN 'running'
        WHEN r.jobs_state='unknown' THEN 'unknown'
        WHEN r.jobs_state='failed' THEN 'failed'
        WHEN r.jobs_state='cancelled' THEN 'cancelled'
        WHEN r.outputs_state='open' THEN 'sealing'
        WHEN r.expectations_state='unmet' THEN 'failed'
        ELSE 'succeeded' END"""
    sql = (
        """WITH candidates AS (
        SELECT r.*, p.key AS project_key, a.user AS submitting_user,
        (SELECT MAX(observed_at) FROM (SELECT observed_at FROM jobs WHERE run_id=r.run_id
         UNION ALL SELECT observed_at FROM tasks WHERE run_id=r.run_id)) AS last_observed_at,
        """
        + headline
        + """ AS headline,
        (EXISTS (SELECT 1 FROM jobs j WHERE j.run_id=r.run_id AND j.outcome='unknown' AND j.first_unknown_at<=?)
         OR EXISTS (SELECT 1 FROM tasks t WHERE t.run_id=r.run_id
                    AND t.outcome='unknown' AND t.first_unknown_at<=?)) AS stuck
        FROM runs r JOIN projects p ON p.project_id=r.project_id JOIN actors a ON a.actor_id=r.submitted_by
    ) SELECT * FROM candidates WHERE 1=1"""
    )
    params: list[Any] = [stuck_cutoff, stuck_cutoff]
    for key, column in (
        ("project", "project_key"),
        ("site", "site_key"),
        ("state", "headline"),
        ("kind", "kind"),
        ("label", "label"),
        ("mine", "submitting_user"),
    ):
        if filters.get(key) is not None:
            sql += " AND " + column + "=?"
            params.append(filters[key])
    if filters.get("since"):
        sql += " AND registered_at>=?"
        params.append(filters["since"])
    if filters.get("stuck"):
        sql += " AND stuck"
    if not filters.get("all"):
        sql += (
            " AND (headline NOT IN ('succeeded','failed','cancelled','abandoned') "
            "OR max(jobs_changed_at,outputs_changed_at,launch_changed_at)>=?)"
        )
        params.append(cutoff)
    if after is not None:
        sql += " AND (registered_at,run_id)<(?,?)"
        params.extend(after)
    sql += " ORDER BY registered_at DESC,run_id DESC LIMIT ?"
    params.append(limit + 1)
    return [dict(row) for row in connection.execute(sql, params)]
