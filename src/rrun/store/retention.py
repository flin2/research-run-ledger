# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Plan and apply opt-in retention inside a store transaction."""

from datetime import datetime, timedelta, timezone
import sqlite3

from rrun.store.schema import format_time


_RUN_TABLES = (
    "notification_deliveries",
    "retrieval_problems",
    "job_dependencies",
    "job_resources",
    "tasks",
    "seal_unmet_patterns",
    "transfer_requests",
    "retrievals",
    "seals",
    "jobs",
    "run_repositories",
    "run_hostnames",
    "run_storage_places",
    "run_expectations",
    "run_specs",
    "clean_targets",
    "clean_attestations",
    "checkpoint_deps",
    "payload_checks",
    "pins",
    "notes",
    "takeovers",
    "events",
)


def plan(connection: sqlite3.Connection, reply_days: int | None, now: datetime | None = None) -> dict:
    """List eligible requests and runs without changing the database."""
    now = now or datetime.now(timezone.utc)
    result = {"replies": [], "runs": []}
    if connection.execute("SELECT 1 FROM replay_window WHERE closed_at IS NULL").fetchone():
        return result
    if reply_days is not None:
        cutoff = format_time(now - timedelta(days=reply_days))
        for row in connection.execute(
            "SELECT request_id, received_at FROM requests WHERE reply_json IS NOT NULL "
            "AND received_at < ? ORDER BY request_id",
            (cutoff,),
        ):
            result["replies"].append({"request_id": row[0], "received_at": row[1], "reason": "reply_days"})
    for row in connection.execute(
        "SELECT run_id, kind, record_days, site_data_changed_at FROM runs "
        "WHERE site_data_state = 'cleaned' AND record_days IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM pins WHERE pins.run_id = runs.run_id) "
        "AND NOT EXISTS (SELECT 1 FROM checkpoint_deps WHERE checkpoint_run_id = runs.run_id) "
        "AND NOT EXISTS (SELECT 1 FROM transfer_requests WHERE transfer_requests.run_id = runs.run_id "
        "AND final_at IS NULL) "
        "ORDER BY run_id"
    ):
        if row[3] < format_time(now - timedelta(days=row[2])):
            result["runs"].append({"run_id": row[0], "kind": row[1], "cleaned_at": row[3], "reason": "record_days"})
    return result


def _delete_run(connection: sqlite3.Connection, run_id: str) -> None:
    connection.execute(
        "DELETE FROM notification_deliveries WHERE event_id IN (SELECT event_id FROM events WHERE run_id = ?)",
        (run_id,),
    )
    connection.execute(
        "DELETE FROM retrieval_problems WHERE retrieval_id IN (SELECT retrieval_id FROM retrievals WHERE run_id = ?)",
        (run_id,),
    )
    for table in _RUN_TABLES[2:]:
        connection.execute("DELETE FROM " + table + " WHERE run_id = ?", (run_id,))
    connection.execute("DELETE FROM runs WHERE run_id = ?", (run_id,))


def apply(
    connection: sqlite3.Connection, reply_days: int | None, now: datetime | None = None, *, before_write=None
) -> dict:
    """Recheck candidates and remove eligible records atomically."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        if before_write is not None:
            before_write(connection)
        connection.execute("PRAGMA defer_foreign_keys = ON")
        result = plan(connection, reply_days, now)
        for item in result["replies"]:
            connection.execute("UPDATE requests SET reply_json = NULL WHERE request_id = ?", (item["request_id"],))
        for item in result["runs"]:
            _delete_run(connection, item["run_id"])
        connection.execute("COMMIT")
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    return result
