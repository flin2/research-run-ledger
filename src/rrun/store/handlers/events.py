# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store-wide event feed."""

import json
from typing import Any

from rrun.common.output import encode_cursor
from rrun.store.handlers.reads import _cursor


def event_object(row):
    """Serialize a stored event joined to its actor."""
    return {
        "cursor": encode_cursor({"tag": "events.since", "after": row["cursor"]}),
        "event_id": row["event_id"],
        "at": row["at"],
        "run_id": row["run_id"],
        "kind": row["kind"],
        "field": row["field"],
        "old": row["old_value"],
        "new": row["new_value"],
        "detail": json.loads(row["detail_json"]) if row["detail_json"] is not None else None,
        "actor": {
            "kind": row["actor_kind"],
            **{key: row[key] for key in ("user", "host", "tool", "session", "model")},
        },
    }


def since(ctx: Any, args: dict) -> dict:
    if set(args) - {"cursor", "limit"}:
        raise ValueError("unknown events.since argument")
    limit, after = _cursor(args, "events.since", int)
    if after is not None and not 0 <= after <= 2**63 - 1:
        raise ValueError("invalid cursor")
    rows = ctx.connection.execute(
        "SELECT e.*, a.kind AS actor_kind, a.user, a.host, a.tool, a.session, a.model "
        "FROM events e JOIN actors a ON a.actor_id=e.actor_id "
        "WHERE e.cursor>? ORDER BY e.cursor LIMIT ?",
        (after or 0, limit),
    )
    items = [event_object(row) for row in rows]
    cursor = items[-1]["cursor"] if items else args.get("cursor")
    return {"items": items, "next_cursor": cursor}
