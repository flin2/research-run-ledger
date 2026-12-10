# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Replay-window status and closure operations."""

from typing import Any

from rrun.codes import LedgerError


def latest_window(connection: Any) -> Any:
    """Return the newest window, which is the only one that can be open."""
    return connection.execute(
        "SELECT * FROM replay_window WHERE actor_id IS NOT NULL OR close_reason IS NULL "
        "OR close_reason NOT LIKE 'rrun:archived:%' "
        "ORDER BY replay_window_id DESC LIMIT 1"
    ).fetchone()


def _window_missing(connection: Any, row: Any) -> list[int]:
    start = row["restored_commit_seq"] + 1
    end = row["highest_offered_commit_seq"]
    if end < start:
        return []
    present = {
        item[0]
        for item in connection.execute(
            "SELECT commit_seq FROM requests WHERE commit_seq BETWEEN ? AND ?",
            (start, end),
        )
    }
    skipped = {
        item[0]
        for item in connection.execute(
            "SELECT commit_seq FROM replay_window_skipped WHERE replay_window_id = ? AND commit_seq BETWEEN ? AND ?",
            (row["replay_window_id"], start, end),
        )
    }
    return [sequence for sequence in range(start, end + 1) if sequence not in present | skipped]


def status(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Report the latest replay window and its remaining sequence gaps."""
    if args:
        raise ValueError("replay.status accepts no arguments")
    row = latest_window(ctx.connection)
    history = ctx.connection.execute(
        "SELECT close_reason FROM replay_window WHERE actor_id IS NULL AND close_reason LIKE 'rrun:archived:status:%' "
        "ORDER BY replay_window_id DESC LIMIT 1"
    ).fetchone()
    history_available = None if history is None else history[0].endswith(":available")
    if row is None:
        return {
            "open": False,
            "history_available": history_available,
            "restored_commit_seq": None,
            "highest_applied_commit_seq": 0,
            "highest_offered_commit_seq": 0,
            "missing_commit_seqs": [],
            "never_replayed": [],
        }

    applied = ctx.connection.execute(
        "SELECT COALESCE(MAX(commit_seq), ?) FROM requests WHERE replayed = 1 AND commit_seq > ?",
        (row["restored_commit_seq"], row["restored_commit_seq"]),
    ).fetchone()[0]
    is_open = row["closed_at"] is None
    missing = _window_missing(ctx.connection, row) if is_open else []
    never_replayed = []
    if not is_open:
        never_replayed = [
            item[0]
            for item in ctx.connection.execute(
                "SELECT commit_seq FROM replay_window_skipped WHERE replay_window_id = ? ORDER BY commit_seq",
                (row["replay_window_id"],),
            )
        ]
    return {
        "open": is_open,
        "history_available": history_available,
        "replay_window_id": row["replay_window_id"],
        "opened_at": row["opened_at"],
        "restored_commit_seq": row["restored_commit_seq"],
        "highest_applied_commit_seq": applied,
        "highest_offered_commit_seq": row["highest_offered_commit_seq"],
        "missing_commit_seqs": missing,
        "never_replayed": never_replayed,
        "closed_at": row["closed_at"],
        "close_reason": row["close_reason"],
    }


def close(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Record unreplayed commit numbers and close the active replay window."""
    # A close saved by an older client can lack a window binding.
    if set(args) not in ({"reason"}, {"reason", "window_opened_at"}):
        raise ValueError("replay.close requires reason and window_opened_at")
    reason = args["reason"]
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("reason must be nonempty text")
    row = ctx.replay_window
    historical = ctx.request.get("replay") is not None
    if row is None or (not historical and args.get("window_opened_at") != row["opened_at"]):
        raise LedgerError("replay_window_changed", "the requested replay window is no longer open")

    never_replayed = _window_missing(ctx.connection, row)
    if not historical:
        ctx.connection.executemany(
            "INSERT INTO replay_window_skipped (replay_window_id, commit_seq) VALUES (?, ?)",
            [(row["replay_window_id"], sequence) for sequence in never_replayed],
        )
        ctx.connection.execute(
            "UPDATE replay_window SET closed_at = ?, close_reason = ?, actor_id = ? "
            "WHERE replay_window_id = ? AND closed_at IS NULL",
            (ctx.at, reason.strip(), ctx.actor_id, row["replay_window_id"]),
        )
    applied = ctx.connection.execute(
        "SELECT COALESCE(MAX(commit_seq), ?) FROM requests WHERE replayed = 1 AND commit_seq > ?",
        (row["restored_commit_seq"], row["restored_commit_seq"]),
    ).fetchone()[0]
    return {
        "closed": True,
        "replay_window_id": row["replay_window_id"],
        "restored_commit_seq": row["restored_commit_seq"],
        "highest_applied_commit_seq": applied,
        "highest_offered_commit_seq": row["highest_offered_commit_seq"],
        "never_replayed": never_replayed,
        "reason": reason.strip(),
        "actor_id": ctx.actor_id,
    }
