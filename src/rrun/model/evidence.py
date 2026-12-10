# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Immutable job evidence and restart-safe observation merging."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Mapping


@dataclass(frozen=True)
class JobEvidence:
    """One scheduler observation or exit receipt for a job attempt."""

    scheduler_state: str | None = None
    exit_status: int | None = None
    exit_signal: int | None = None
    exit_receipt: int | None = None
    restart: int | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    observed_at: datetime | None = None
    deleted: bool = False
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.restart is not None and self.restart < 0:
            raise ValueError("restart number must be non-negative")
        if not isinstance(self.notes, tuple) or any(not isinstance(note, str) for note in self.notes):
            raise TypeError("evidence notes must be a tuple of strings")
        for name in ("started_at", "ended_at", "observed_at"):
            value = getattr(self, name)
            if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
                raise ValueError(f"{name} must be an aware UTC datetime")


@dataclass(frozen=True)
class MergeResult:
    """The selected evidence and why an observation was accepted or ignored."""

    evidence: JobEvidence
    reason: str
    restarted: bool = False
    retained_terminal: bool = False


def evidence_restart(evidence: JobEvidence | str | None) -> int | None:
    """Read a restart number from typed evidence or a legacy ``+restart=N`` marker."""
    if isinstance(evidence, JobEvidence):
        return evidence.restart
    if evidence is None:
        return None
    for component in evidence.split("+"):
        if component.startswith("restart="):
            try:
                return int(component.removeprefix("restart="))
            except ValueError:
                return None
    return None


def accounting_matches_attempt(row: Mapping[str, object], attempt: JobEvidence | None) -> bool:
    """Reject an accounting row that ended before this attempt's recorded start."""
    if attempt is None or attempt.started_at is None:
        return True
    ended = row.get("end", row.get("ended_at"))
    return not isinstance(ended, datetime) or ended >= attempt.started_at


def merge(
    scheduler: str,
    old: JobEvidence | None,
    new: JobEvidence,
    *,
    old_state: str | None = None,
    new_state: str | None = None,
) -> MergeResult:
    """Merge evidence using both supplied canonical states or classifying native states."""
    from .outcome import classify

    if old is None:
        return MergeResult(new, "accepted first observation")
    if old.observed_at is not None and new.observed_at is not None and new.observed_at < old.observed_at:
        return MergeResult(old, "ignored older observation")

    old_restart = evidence_restart(old)
    new_restart = evidence_restart(new)
    if old_restart is not None and new_restart is not None and new_restart < old_restart:
        return MergeResult(old, f"ignored restart {new_restart}; restart {old_restart} is newer")
    restarted = new_restart is not None and (old_restart is None or new_restart > old_restart)

    terminal_outcomes = {"succeeded", "failed", "cancelled"}
    canonical = old_state is not None and new_state is not None
    if not restarted and (old_state if canonical else classify(scheduler, old).outcome) in terminal_outcomes:
        if not new.scheduler_state or not new.scheduler_state.strip():
            return MergeResult(old, "kept terminal evidence after scheduler disappearance", retained_terminal=True)
        if (new_state if canonical else classify(scheduler, new).outcome) in {"pending", "running"}:
            return MergeResult(old, "ignored active state without a higher restart")

    chosen_restart = new_restart if new_restart is not None else old_restart
    chosen = replace(new, restart=chosen_restart)
    if not restarted and new.exit_receipt is None and old.exit_receipt is not None:
        chosen = replace(chosen, exit_receipt=old.exit_receipt)
    return MergeResult(
        chosen,
        "accepted higher restart" if restarted else "accepted current observation",
        restarted,
        False,
    )


def is_stuck(
    first_unknown_at: datetime,
    now: datetime,
    unknown_poll_days: int = 14,
) -> bool:
    """Return true once an unknown job has remained unknown for the configured period."""
    if unknown_poll_days < 0:
        raise ValueError("unknown_poll_days must be non-negative")
    for name, value in (("first_unknown_at", first_unknown_at), ("now", now)):
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError(f"{name} must be an aware UTC datetime")
    return now - first_unknown_at >= timedelta(days=unknown_poll_days)
