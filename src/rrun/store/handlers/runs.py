# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run read operations."""

from typing import Any

from rrun.store.queries import resolve_run


def resolve(ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
    """Resolve a handle, optionally scoped to a project ID."""
    if set(args) != {"handle", "project_id"}:
        raise ValueError("run.resolve requires handle and project_id")
    handle, project_id = args["handle"], args["project_id"]
    if not isinstance(handle, str) or not handle or "\x00" in handle:
        raise ValueError("handle must be nonempty text")
    if project_id is not None and (not isinstance(project_id, str) or not project_id or "\x00" in project_id):
        raise ValueError("project_id must be nonempty text or null")
    return resolve_run(ctx.connection, handle, project_id)
