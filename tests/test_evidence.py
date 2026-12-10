# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for restart-aware and observation-time-aware job evidence."""

from datetime import datetime, timedelta, timezone

from rrun.model.evidence import (
    JobEvidence,
    accounting_matches_attempt,
    evidence_restart,
    is_stuck,
    merge,
)
from rrun.model.outcome import classify


def at(day: int, hour: int = 0) -> datetime:
    return datetime(2026, 12, day, hour, tzinfo=timezone.utc)


def test_older_observation_does_not_replace_newer_evidence() -> None:
    stored = JobEvidence(scheduler_state="RUNNING", restart=1, observed_at=at(5, 12))
    stale = JobEvidence(scheduler_state="PENDING", restart=1, observed_at=at(5, 11))
    result = merge("slurm", stored, stale)
    assert result.evidence is stored
    assert result.reason == "ignored older observation"


def test_higher_restart_wins_and_lower_restart_is_ignored() -> None:
    old = JobEvidence(scheduler_state="FAILED", exit_status=1, restart=1, observed_at=at(4))
    new = JobEvidence(scheduler_state="RUNNING", restart=2, observed_at=at(5))
    result = merge("slurm", old, new)
    assert result.evidence == new
    assert result.restarted
    lower = JobEvidence(scheduler_state="COMPLETED", restart=1, observed_at=at(6))
    ignored = merge("slurm", result.evidence, lower)
    assert ignored.evidence == result.evidence
    assert "restart 1" in ignored.reason
    assert evidence_restart("queue+restart=3+exit_status_file") == 3
    assert evidence_restart(result.evidence) == 2


def test_terminal_evidence_survives_scheduler_disappearance() -> None:
    terminal = JobEvidence(
        scheduler_state="COMPLETED",
        exit_status=0,
        exit_signal=0,
        restart=2,
        observed_at=at(5),
    )
    disappeared = JobEvidence(restart=2, observed_at=at(6))
    result = merge("slurm", terminal, disappeared)
    assert result.evidence is terminal
    assert result.retained_terminal
    assert "kept terminal" in result.reason


def test_torque_exiting_job_disappears_with_exit_receipt() -> None:
    old = JobEvidence(scheduler_state="E", exit_receipt=0, observed_at=at(5))
    result = merge("torque", old, JobEvidence(observed_at=at(6)))
    assert not result.retained_terminal
    assert result.evidence == JobEvidence(exit_receipt=0, observed_at=at(6))
    assert classify("torque", result.evidence).outcome == "succeeded"


def test_terminal_evidence_checks_active_states_under_its_scheduler() -> None:
    terminal = JobEvidence(scheduler_state="C", exit_status=0, observed_at=at(5))
    active = JobEvidence(scheduler_state="E", observed_at=at(6))
    assert merge("torque", terminal, active).evidence is terminal

    unrecognized = JobEvidence(scheduler_state="RUNNING", observed_at=at(6))
    assert merge("torque", terminal, unrecognized).evidence == unrecognized


def test_accounting_row_before_attempt_start_is_rejected() -> None:
    attempt = JobEvidence(started_at=at(5, 10), restart=2)
    assert not accounting_matches_attempt({"end": at(5, 9)}, attempt)
    assert accounting_matches_attempt({"end": at(5, 10)}, attempt)
    assert accounting_matches_attempt({"end": at(5, 11)}, attempt)
    assert accounting_matches_attempt({"end": at(5, 9)}, None)


def test_unknown_job_is_stuck_after_configured_days_without_becoming_failed() -> None:
    first = at(1)
    assert not is_stuck(first, first + timedelta(days=13, hours=23))
    assert is_stuck(first, first + timedelta(days=14))
    assert is_stuck(first, first + timedelta(days=9), unknown_poll_days=9)
