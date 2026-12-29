# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Transactional ownership checks for operations on a run."""

from typing import Any

from rrun.codes import LedgerError
from rrun.store.handlers.takeover import takeover


def _in_words(owner: Any, caller: Any) -> str:
    """Name an owner, with the workstation only when nothing else tells it from the caller."""
    items = [owner["kind"]]
    items += ["{} {}".format(key, owner[key]) for key in ("tool", "session") if owner[key] is not None]
    words = "{} ({})".format(owner["user"] or "an unnamed user", ", ".join(items))
    if all(owner[key] == caller[key] for key in ("kind", "user", "tool", "session")):
        words += " on another workstation"
        if owner["host"] is not None:
            words += " ({})".format(owner["host"][:8])
    return words


def require_owner(ctx: Any, run_id: str, reason: str | None = None) -> dict[str, object]:
    """Check ownership and optionally take over inside the caller's transaction."""
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("run_id must be nonempty text")
    if reason is not None and (not isinstance(reason, str) or not reason.strip()):
        raise ValueError("takeover reason must be nonempty text")
    row = ctx.connection.execute(
        "SELECT COALESCE((SELECT actor_id FROM takeovers WHERE run_id = runs.run_id "
        "ORDER BY takeover_id DESC LIMIT 1), submitted_by) AS owner FROM runs WHERE run_id = ?",
        (run_id,),
    ).fetchone()
    if row is None:
        raise LedgerError("dependency_missing", "run {!r} is not registered yet".format(run_id), run_id=run_id)
    owner = row["owner"]
    if owner == ctx.actor_id:
        return {"run_id": run_id, "actor_id": ctx.actor_id, "previous_actor_id": owner, "changed": False}
    if reason is None:
        select = "SELECT * FROM actors WHERE actor_id = ?"
        actor = ctx.connection.execute(select, (owner,)).fetchone()
        caller = ctx.connection.execute(select, (ctx.actor_id,)).fetchone()
        identity = {key: actor[key] for key in ("kind", "user", "host", "tool", "session") if actor[key] is not None}
        raise LedgerError(
            "takeover_required",
            "run is owned by {}; pass --takeover REASON".format(_in_words(actor, caller)),
            owner=identity,
            owner_actor_id=owner,
        )
    return takeover(ctx, {"run_id": run_id, "reason": reason})


def check(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Check ownership as a write before an external action."""
    if set(args) - {"run_id", "reason"} or "run_id" not in args:
        raise ValueError("run.require_owner requires run_id and optional reason")
    return require_owner(ctx, args["run_id"], args.get("reason"))
