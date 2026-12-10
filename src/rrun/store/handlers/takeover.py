# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run ownership takeover operation."""

from typing import Any

from rrun.codes import LedgerError


def takeover(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Record a run ownership change and its event, requiring a registered run."""
    if set(args) != {"run_id", "reason"}:
        raise ValueError("run.takeover requires run_id and reason")
    run_id = args["run_id"]
    reason = args["reason"]
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("run_id must be nonempty text")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("reason must be nonempty text")

    row = ctx.connection.execute("SELECT submitted_by FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    if row is None:
        raise LedgerError(
            "dependency_missing",
            "run {!r} is not registered yet".format(run_id),
            run_id=run_id,
        )
    previous = ctx.connection.execute(
        "SELECT actor_id FROM takeovers WHERE run_id = ? ORDER BY takeover_id DESC LIMIT 1",
        (run_id,),
    ).fetchone()
    previous_actor_id = row["submitted_by"] if previous is None else previous["actor_id"]
    if previous_actor_id == ctx.actor_id:
        return {
            "run_id": run_id,
            "actor_id": ctx.actor_id,
            "previous_actor_id": previous_actor_id,
            "changed": False,
        }

    ctx.connection.execute(
        "INSERT INTO takeovers (run_id, actor_id, previous_actor_id, reason, at) VALUES (?, ?, ?, ?, ?)",
        (run_id, ctx.actor_id, previous_actor_id, reason, ctx.at),
    )
    ctx.event(
        kind="run.takeover",
        run_id=run_id,
        field="owner",
        old=str(previous_actor_id),
        new=str(ctx.actor_id),
        detail={"reason": reason},
    )
    return {
        "run_id": run_id,
        "actor_id": ctx.actor_id,
        "previous_actor_id": previous_actor_id,
        "changed": True,
    }
