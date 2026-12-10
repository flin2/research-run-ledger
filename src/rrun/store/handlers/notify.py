# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Atomic notification claims and delivery results."""

from datetime import timedelta
import json

from rrun.store.handlers import headline
from rrun.store.handlers.events import event_object
from rrun.store.schema import format_time, parse_time

HOOKS = frozenset({"run.finished", "run.failed", "run.unknown", "cleanup.pending"})
MAX_ATTEMPTS = 3
NOTIFY_WINDOW_DAYS = 7


def _key(args):
    event_id, hook = args.get("event_id"), args.get("hook_event")
    if not isinstance(event_id, str) or not event_id or hook not in HOOKS:
        raise ValueError("invalid notification key")
    return event_id, hook


def claim(ctx, args):
    if set(args) != {"event_id", "hook_event"}:
        raise ValueError("invalid claim arguments")
    event_id, hook = _key(args)
    db = ctx.connection
    if db.execute("SELECT 1 FROM events WHERE event_id=?", (event_id,)).fetchone() is None:
        raise ValueError("notification event does not exist")
    inserted = db.execute(
        "INSERT OR IGNORE INTO notification_deliveries "
        "(event_id, hook_event_name, claiming_client_id, claimed_at) VALUES (?, ?, ?, ?)",
        (event_id, hook, ctx.request["client"]["client_id"], ctx.at),
    ).rowcount
    row = db.execute(
        "SELECT * FROM notification_deliveries WHERE event_id=? AND hook_event_name=?", (event_id, hook)
    ).fetchone()
    return {"claimed": bool(inserted), "delivery": dict(row)}


def record(ctx, args):
    if set(args) != {"event_id", "hook_event", "attempt", "error"}:
        raise ValueError("invalid delivery arguments")
    event_id, hook = _key(args)
    attempt, error = args["attempt"], args["error"]
    if type(attempt) is not int or not 1 <= attempt <= MAX_ATTEMPTS:
        raise ValueError("invalid delivery attempt")
    if error is not None and (not isinstance(error, str) or not error):
        raise ValueError("invalid delivery error")
    db = ctx.connection
    changed = db.execute(
        "UPDATE notification_deliveries SET attempts=?, last_error=?, delivered_at=? "
        "WHERE event_id=? AND hook_event_name=? AND claiming_client_id=? "
        "AND delivered_at IS NULL AND attempts=?",
        (
            attempt,
            error,
            ctx.at if error is None else None,
            event_id,
            hook,
            ctx.request["client"]["client_id"],
            attempt - 1,
        ),
    ).rowcount
    return {"recorded": bool(changed)}


def pending(ctx, args):
    """List eligible verdict events and this client's unfinished deliveries."""
    if (
        set(args) != {"hooks", "client_id"}
        or not isinstance(args["client_id"], str)
        or not args["client_id"]
        or not isinstance(args["hooks"], list)
        or any(h not in HOOKS for h in args["hooks"])
    ):
        raise ValueError("invalid hooks")
    # No upper bound: an observed_at from a client whose clock is ahead must still be delivered.
    cutoff = format_time(parse_time(format_time()) - timedelta(days=NOTIFY_WINDOW_DAYS))
    items = []
    rows = ctx.connection.execute(
        "SELECT e.*, a.kind AS actor_kind, a.user, a.host, a.tool, a.session, a.model "
        "FROM events e JOIN actors a ON a.actor_id=e.actor_id "
        "WHERE e.kind IN ('run.headline', 'scratch.pending') AND e.at >= ? ORDER BY e.cursor",
        (cutoff,),
    )
    for row in rows:
        hook = (
            {
                "succeeded": "run.finished",
                "failed": "run.failed",
                "cancelled": "run.failed",
                "unknown": "run.unknown",
            }.get(row["new_value"])
            if row["kind"] == "run.headline"
            else "cleanup.pending"
        )
        if hook not in args["hooks"]:
            continue
        if hook == "cleanup.pending":
            run = ctx.connection.execute("SELECT jobs_state FROM runs WHERE run_id=?", (row["run_id"],)).fetchone()
            if not run or run["jobs_state"] not in ("succeeded", "failed", "cancelled"):
                continue
            detail = json.loads(row["detail_json"] or "{}")
            target = ctx.connection.execute(
                "SELECT state FROM clean_targets WHERE run_id=? AND target_id=?",
                (row["run_id"], detail.get("target_id")),
            ).fetchone()
            if not target or target["state"] != "planned":
                continue
        elif headline.current(ctx, row["run_id"]) != row["new_value"]:
            continue
        delivery = ctx.connection.execute(
            "SELECT * FROM notification_deliveries WHERE event_id=? AND hook_event_name=?", (row["event_id"], hook)
        ).fetchone()
        if delivery and (
            delivery["claiming_client_id"] != args["client_id"]
            or delivery["delivered_at"]
            or delivery["attempts"] >= MAX_ATTEMPTS
        ):
            continue
        event = {**event_object(row), "hook_event": hook}
        items.append({"event": event, "delivery": dict(delivery) if delivery else None})
    return {"items": items}
