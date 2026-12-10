# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Administrative read operations for statistics and project registration."""

from typing import Any

from rrun.codes import LedgerError
from rrun.store.protocol import validate_hex_id
from rrun.store.queries import store_statistics


def stats(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Return counts and sizes for the store."""
    if args:
        raise ValueError("store.stats accepts no arguments")
    return store_statistics(ctx.connection)


def project_get(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Return the saved registration and its registering actor."""
    if set(args) != {"project_id"}:
        raise ValueError("project.get requires project_id")
    project_id = validate_hex_id(args["project_id"], "project_id")
    row = ctx.connection.execute(
        "SELECT p.project_id, p.key, p.registered_at, a.kind, a.user, a.host, "
        "a.tool, a.session, a.model FROM projects p JOIN actors a ON a.actor_id = p.registered_by "
        "WHERE p.project_id = ?",
        (project_id,),
    ).fetchone()
    if row is None:
        raise LedgerError("project_not_found", "project {} is not registered".format(project_id), project_id=project_id)
    return {
        "project_id": row["project_id"],
        "key": row["key"],
        "registered_at": row["registered_at"],
        "actor": {name: row[name] for name in ("kind", "user", "host", "tool", "session", "model")},
    }
