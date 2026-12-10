# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Actor identity resolution for store writes."""

import sqlite3
from typing import Any, Mapping


def resolve_actor(
    connection: sqlite3.Connection,
    actor: Mapping[str, Any],
    host_id: str | None,
) -> int:
    """Find or create the caller identity, filling a previously missing agent model."""
    kind = actor.get("kind")
    if kind is None:
        kind = "agent" if any(actor.get(key) for key in ("tool", "session", "model")) else "script"
    values = {
        "kind": kind,
        "user": actor.get("user"),
        "host": host_id,
        "tool": actor.get("tool"),
        "session": actor.get("session"),
        "model": actor.get("model"),
    }
    row = connection.execute(
        "SELECT actor_id, model FROM actors WHERE kind = ? AND user IS ? AND host IS ? AND tool IS ? AND session IS ?",
        (values["kind"], values["user"], values["host"], values["tool"], values["session"]),
    ).fetchone()
    if row is not None:
        if kind == "agent" and values["model"] and row["model"] is None:
            connection.execute(
                "UPDATE actors SET model = ? WHERE actor_id = ?",
                (values["model"], row["actor_id"]),
            )
        return row["actor_id"]
    cursor = connection.execute(
        "INSERT INTO actors (kind, user, host, tool, session, model) "
        "VALUES (:kind, :user, :host, :tool, :session, :model)",
        values,
    )
    return cursor.lastrowid


def system_actor(
    connection: sqlite3.Connection,
    host_id: str | None,
    session: str = "rrun",
) -> int:
    """Return the store's system actor for a named internal session."""
    return resolve_actor(
        connection,
        {"kind": "system", "tool": "rrun", "session": session},
        host_id,
    )
