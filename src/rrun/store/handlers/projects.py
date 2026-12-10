# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Project registration operation."""

from typing import Any

from rrun.codes import LedgerError
from rrun.model.ids import is_project_key
from rrun.store.protocol import validate_hex_id


def register(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Register a project ID and readable key, idempotently for the same pair."""
    if set(args) != {"project_id", "key"}:
        raise ValueError("project.register requires project_id and key")
    project_id = validate_hex_id(args["project_id"], "project_id")
    key = args["key"]
    if not isinstance(key, str) or not is_project_key(key):
        raise ValueError("key is not a valid project key")

    existing_id = ctx.connection.execute("SELECT key FROM projects WHERE project_id = ?", (project_id,)).fetchone()
    if existing_id is not None:
        if existing_id["key"] != key:
            raise ValueError("project ID is already registered under another key")
        return {"project_id": project_id, "key": key, "created": False}

    existing_key = ctx.connection.execute("SELECT project_id FROM projects WHERE key = ?", (key,)).fetchone()
    if existing_key is not None:
        raise LedgerError(
            "project_key_taken",
            "project key {!r} is already held by another project ID".format(key),
            key=key,
            project_id=existing_key["project_id"],
        )

    ctx.connection.execute(
        "INSERT INTO projects (project_id, key, registered_at, registered_by) VALUES (?, ?, ?, ?)",
        (project_id, key, ctx.at, ctx.actor_id),
    )
    ctx.event(
        kind="project.registered",
        detail={"project_id": project_id, "key": key},
    )
    return {"project_id": project_id, "key": key, "created": True}
