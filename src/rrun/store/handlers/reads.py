# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Saved-state run inspection operations."""

from datetime import timedelta
import json
from pathlib import Path
from typing import Any

from rrun.common.output import decode_cursor, encode_cursor, list_result
from rrun.store.handlers.headline import run_facts
from rrun.store.queries import inspection_run, inspection_runs_page, replaced_by, run_headline, saved_runs
from rrun.store.schema import format_time, parse_time


def _cursor(args: dict, tag: str, shape: type) -> tuple[int, Any]:
    limit = args.get("limit", 50)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    value = args.get("cursor")
    if value is None:
        return limit, None
    try:
        state = decode_cursor(value)
        if set(state) != {"tag", "after"} or state["tag"] != tag or type(state["after"]) is not shape:
            raise ValueError("invalid cursor")
        return limit, state["after"]
    except Exception as exc:
        raise ValueError("invalid cursor") from exc


def _result_page(rows: list, limit: int, tag: str, key: Any) -> dict:
    more = len(rows) > limit
    page = rows[:limit]
    return list_result(page, encode_cursor({"tag": tag, "after": key(page[-1])}) if more else None)


def _resolve(db: Any, handle: str) -> dict:
    return inspection_run(db, handle)


def list_runs(ctx: Any, args: dict) -> dict:
    allowed = {
        "project",
        "site",
        "state",
        "kind",
        "label",
        "since",
        "mine",
        "stuck",
        "all",
        "limit",
        "cursor",
        "now",
        "unknown_poll_days",
    }
    if set(args) - allowed:
        raise ValueError("unknown list filter")
    now = args.get("now") or format_time()
    days = args.get("unknown_poll_days", 14)
    if type(days) is not int or days < 0:
        raise ValueError("unknown_poll_days must be nonnegative")
    cutoff = format_time(parse_time(now) - timedelta(days=7))
    stuck_cutoff = format_time(parse_time(now) - timedelta(days=days))
    if args.get("since"):
        parse_time(args["since"])
    limit, after = _cursor(args, "runs.list", list)
    if after is not None and (len(after) != 2 or any(not isinstance(v, str) for v in after)):
        raise ValueError("invalid cursor")
    rows = inspection_runs_page(ctx.connection, args, cutoff, stuck_cutoff, after, limit)
    replaced = replaced_by(ctx.connection, rows)
    items = []
    for row in rows:
        state, reason = run_headline(row)
        items.append(
            {
                "run_id": row["run_id"],
                "label": row["label"],
                "kind": row["kind"],
                "site": row["site_key"],
                "headline": state,
                "headline_reason": reason,
                "last_observed_at": row["last_observed_at"],
                "suggest_clean_after_days": row["suggest_clean_after_days"],
                "registered_at": row["registered_at"],
                "stuck": bool(row["stuck"]),
                "replaced_by": replaced[row["run_id"]],
            }
        )
    return _result_page(items, limit, "runs.list", lambda row: [row["registered_at"], row["run_id"]])


def show(ctx: Any, args: dict) -> dict:
    if set(args) != {"handle"}:
        raise ValueError("run.show requires handle")
    db = ctx.connection
    row = _resolve(db, args["handle"])
    run_id = row["run_id"]
    state, reason = run_headline(row)

    def rows(sql: str, params: tuple = (run_id,)) -> list:
        return [dict(x) for x in db.execute(sql, params)]

    resources = rows("SELECT * FROM job_resources WHERE run_id=? ORDER BY job_name, canonical_key")
    pin = db.execute("SELECT * FROM pins WHERE run_id=?", (run_id,)).fetchone()
    retrieval = db.execute(
        "SELECT * FROM retrievals WHERE run_id=? AND seal_number=? ORDER BY at DESC, retrieval_id DESC LIMIT 1",
        (run_id, row["current_seal_number"]),
    ).fetchone()
    retrieval = dict(retrieval) if retrieval else None
    placement = db.execute(
        "SELECT * FROM snapshot_placements WHERE project_id=? AND manifest_digest=? AND site_key=? AND run_root=?",
        (row["project_id"], row["snapshot_digest"], row["site_key"], row["run_root"]),
    ).fetchone()
    transfers = rows("SELECT * FROM transfer_requests WHERE run_id=? ORDER BY created_at, transfer_request_id")
    retrieval_attempts = rows(
        "SELECT transfer_attempt_id FROM retrievals WHERE run_id=? "
        "AND transfer_attempt_id IS NOT NULL ORDER BY retrieval_id"
    )
    attempt_ids = sorted(
        {item["attempt_id"] for item in transfers if item["attempt_id"]}
        | {item["transfer_attempt_id"] for item in retrieval_attempts}
        | ({placement["transfer_attempt_id"]} if placement and placement["transfer_attempt_id"] else set())
    )
    blockers = []
    if row["jobs_state"] not in ("succeeded", "failed", "cancelled"):
        blockers.append("writers_not_stopped")
    if row["retrieval_state"] not in ("complete", "not_needed"):
        blockers.append("retrieval_incomplete")
    if pin:
        blockers.append("pinned")
    if db.execute("SELECT 1 FROM checkpoint_deps WHERE checkpoint_run_id=? LIMIT 1", (run_id,)).fetchone():
        blockers.append("checkpoint_hold")
    blockers.append(
        {"blocker": "manifest_off_disk_unconfirmed", "state": None, "note": "not evaluated until store-ops (R3)"}
    )
    saved = db.execute("SELECT spec_text FROM run_specs WHERE run_id=?", (run_id,)).fetchone()
    spec = {} if saved is None else json.loads(saved["spec_text"])
    next_command = (
        "rrun reconcile "
        if state in ("queued", "running", "sealing", "unknown")
        else "rrun fetch "
        if row["outputs_state"] == "sealed" and row["retrieval_state"] in ("none", "partial")
        else "rrun show "
    ) + run_id
    return {
        "run": row,
        "submitting_actor": dict(
            db.execute("SELECT * FROM actors WHERE actor_id=?", (row["submitted_by"],)).fetchone()
        ),
        "facts": run_facts(row),
        "headline": state,
        "headline_reason": reason,
        "resources": resources,
        "evidence": {
            "jobs_count": db.execute("SELECT count(*) FROM jobs WHERE run_id=?", (run_id,)).fetchone()[0],
            "tasks_count": db.execute("SELECT count(*) FROM tasks WHERE run_id=?", (run_id,)).fetchone()[0],
            "events_count": db.execute("SELECT count(*) FROM events WHERE run_id=?", (run_id,)).fetchone()[0],
        },
        "retrieval_location": None
        if retrieval is None
        else {"host_id": retrieval["host_id"], "path": retrieval["destination_path"]},
        "mover": {"snapshot": row["snapshot_mover"], "retrieval": None if retrieval is None else retrieval["mover"]},
        "transfer_attempt_ids": {
            "snapshot": None if placement is None else placement["transfer_attempt_id"],
            "retrieval": None if retrieval is None else retrieval["transfer_attempt_id"],
            "all": attempt_ids,
        },
        "transfers": transfers,
        "retrieval": retrieval,
        "cleanup_blockers": blockers,
        "pin": dict(pin) if pin else None,
        "pins": spec.get("pins", {}),
        "replaces": spec.get("replaces"),
        "replaced_by": replaced_by(db, [row])[run_id],
        "notes": rows("SELECT * FROM notes WHERE run_id=? ORDER BY note_id"),
        "next": next_command,
    }


def jobs(ctx: Any, args: dict) -> dict:
    if set(args) - {"handle", "limit", "cursor"}:
        raise ValueError("unknown run.jobs argument")
    run = _resolve(ctx.connection, args.get("handle"))["run_id"]
    tag = "run.jobs:" + run
    limit, after = _cursor(args, tag, list)
    if after is not None and (len(after) != 2 or any(type(v) is not int for v in after)):
        raise ValueError("invalid cursor")
    after = after or [-1, -2]
    keys = ctx.connection.execute(
        "WITH evidence AS (SELECT j.ordinal AS ordinal, -1 AS task_index, j.job_name AS job_name "
        "FROM jobs j WHERE j.run_id=? UNION ALL SELECT j.ordinal, t.task_index, t.job_name "
        "FROM tasks t JOIN jobs j ON j.run_id=t.run_id AND j.job_name=t.job_name WHERE t.run_id=?) "
        "SELECT * FROM evidence WHERE (ordinal, task_index)>(?,?) ORDER BY ordinal,task_index LIMIT ?",
        (run, run, *after, limit + 1),
    ).fetchall()
    items = []
    for key in keys:
        if key["task_index"] == -1:
            record = dict(
                ctx.connection.execute(
                    "SELECT * FROM jobs WHERE run_id=? AND job_name=?", (run, key["job_name"])
                ).fetchone()
            )
            record["record_type"] = "job"
            record["task_index"] = -1
        else:
            record = dict(
                ctx.connection.execute(
                    "SELECT * FROM tasks WHERE run_id=? AND job_name=? AND task_index=?",
                    (run, key["job_name"], key["task_index"]),
                ).fetchone()
            )
            record["record_type"] = "task"
            record["ordinal"] = key["ordinal"]
        items.append(record)
    return _result_page(items, limit, tag, lambda row: [row["ordinal"], row["task_index"]])


def events(ctx: Any, args: dict) -> dict:
    if set(args) - {"handle", "limit", "cursor"}:
        raise ValueError("unknown run.events argument")
    run = _resolve(ctx.connection, args.get("handle"))["run_id"]
    tag = "run.events:" + run
    limit, after = _cursor(args, tag, int)
    items = [
        dict(row)
        for row in ctx.connection.execute(
            "SELECT * FROM events WHERE run_id=? AND cursor>? ORDER BY cursor LIMIT ?",
            (run, 0 if after is None else after, limit + 1),
        )
    ]
    return _result_page(items, limit, tag, lambda row: row["cursor"])


def manifest(ctx: Any, args: dict) -> dict:
    import gzip

    if set(args) - {"handle", "limit", "cursor"}:
        raise ValueError("unknown run.manifest argument")
    row = _resolve(ctx.connection, args.get("handle"))
    digest = row["current_seal_digest"]
    tag = "run.manifest:" + row["run_id"] + ":" + (digest or "none")
    limit, after = _cursor(args, tag, str)
    if not digest:
        return list_result([], None)
    dbpath = Path(ctx.connection.execute("PRAGMA database_list").fetchone()[2])
    path = dbpath.parent / "manifests" / digest[:2] / (digest + ".jsonl.gz")
    items = []
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        for line in stream:
            entry = json.loads(line)
            if after is not None and entry["path"] <= after:
                continue
            items.append(entry)
            if len(items) > limit:
                break
    return _result_page(items, limit, tag, lambda entry: entry["path"])


def summary(ctx: Any, args: dict) -> dict:
    if set(args) - {"unknown_poll_days"}:
        raise ValueError("runs.summary accepts only unknown_poll_days")
    days = args.get("unknown_poll_days", 14)
    if type(days) is not int or days < 0:
        raise ValueError("unknown_poll_days must be nonnegative")
    counts: dict[str, int] = {}
    attention = {"stuck_jobs": 0, "unknown": 0, "failed": 0, "cleanup_pending": 0}
    now = format_time()
    for row in saved_runs(ctx.connection):
        state, _ = run_headline(row)
        counts[state] = counts.get(state, 0) + 1
        attention["unknown"] += state == "unknown"
        attention["failed"] += state == "failed"
        cutoff = format_time(parse_time(now) - timedelta(days=days))
        attention["stuck_jobs"] += ctx.connection.execute(
            "SELECT COUNT(*) FROM jobs j WHERE j.run_id=? AND "
            "((j.outcome='unknown' AND j.first_unknown_at<=?) OR EXISTS "
            "(SELECT 1 FROM tasks t WHERE t.run_id=j.run_id AND t.job_name=j.job_name "
            "AND t.outcome='unknown' AND t.first_unknown_at<=?))",
            (row["run_id"], cutoff, cutoff),
        ).fetchone()[0]
        attention["cleanup_pending"] += row["site_data_state"] == "cleaning"
    return {"headlines": counts, "attention": attention}
