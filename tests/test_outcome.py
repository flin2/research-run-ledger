# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for scheduler classification and run outcome helpers."""

import pytest

from rrun import codes
from rrun.model.evidence import JobEvidence
from rrun.model.facts import RunFacts, seal_outputs, set_jobs
from rrun.model.outcome import (
    JobOutcome,
    PatternError,
    TaskAttempt,
    aggregate_array,
    aggregate_jobs,
    classify,
    expectations_result,
    freeze_allowed,
    job_wait_verdict,
    match_pattern,
    parse_slurm_exitcode,
    split_torque_exit,
    summarize_outcomes,
    validate_pattern,
    wait_verdict,
)


def test_slurm_classification_and_exit_receipt_conflict() -> None:
    assert classify("slurm", JobEvidence(scheduler_state="COMPLETED")).outcome == "succeeded"
    assert classify("slurm", JobEvidence(scheduler_state="PENDING")).outcome == "pending"
    assert classify("slurm", JobEvidence(scheduler_state="REQUEUED")).outcome == "pending"
    assert classify("slurm", JobEvidence(scheduler_state="RUNNING")).outcome == "running"
    assert classify("slurm", JobEvidence(scheduler_state="CANCELLED by 1234")).outcome == "cancelled"
    assert classify("slurm", JobEvidence(scheduler_state="CANCELLED+")).outcome == "cancelled"
    assert classify("slurm", JobEvidence(scheduler_state="TIMEOUT")).outcome == "failed"
    for state in ("FAILED", "NODE_FAIL", "PREEMPTED", "DEADLINE", "BOOT_FAIL", "OUT_OF_MEMORY"):
        assert classify("slurm", JobEvidence(scheduler_state=state)).outcome == "failed"
    conflict = classify("slurm", JobEvidence(scheduler_state="COMPLETED", exit_receipt=143))
    assert conflict.outcome == "failed"
    assert "exit receipt says 143" in conflict.reason


def test_torque_and_direct_classification() -> None:
    assert classify("torque", JobEvidence(scheduler_state="C", exit_status=0)).outcome == "succeeded"
    killed = classify("torque", JobEvidence(scheduler_state="C", exit_status=271))
    assert (killed.outcome, killed.exit_status, killed.exit_signal) == ("failed", 271, 15)
    assert classify("torque", JobEvidence(scheduler_state="C", exit_status=-1)).outcome == "failed"
    assert classify("torque", JobEvidence(scheduler_state="C", deleted=True)).outcome == "cancelled"
    assert classify("torque", JobEvidence(scheduler_state="Q")).outcome == "pending"
    assert classify("torque", JobEvidence(scheduler_state="C", exit_status=1)).outcome == "failed"
    assert classify("torque", JobEvidence(scheduler_state="C")).outcome == "unknown"
    assert classify("torque", JobEvidence(scheduler_state="C", exit_receipt=0)).outcome == "succeeded"
    assert classify("torque", JobEvidence(scheduler_state="C", exit_receipt=3)).outcome == "failed"
    assert classify("direct", JobEvidence(scheduler_state="running")).outcome == "running"
    assert classify("direct", JobEvidence(scheduler_state="exited", exit_status=0)).outcome == "succeeded"


def test_missing_and_unrecognized_scheduler_evidence_stays_unknown() -> None:
    vanished = classify("slurm", JobEvidence())
    assert vanished.outcome == "unknown"
    assert job_wait_verdict(vanished) == ("unknown", codes.UNKNOWN)
    assert classify("slurm", JobEvidence(scheduler_state="ODD_STATE")).reason.endswith("'ODD_STATE'")
    assert classify("slurm", JobEvidence(exit_receipt=0)).outcome == "succeeded"
    assert classify("slurm", JobEvidence(exit_receipt=3)).outcome == "failed"


def test_exit_code_parsers() -> None:
    assert parse_slurm_exitcode("0:15") == (0, 15)
    assert parse_slurm_exitcode("2:0") == (2, 0)
    assert parse_slurm_exitcode(None) == (None, None)
    assert split_torque_exit(271) == (271, 15)
    assert split_torque_exit(3) == (3, None)
    assert split_torque_exit(None) == (None, None)


def test_task_summary_precedence_and_latest_restart() -> None:
    assert summarize_outcomes(["succeeded", "running"]) == "running"
    assert summarize_outcomes(["succeeded", "pending"]) == "pending"
    assert summarize_outcomes(["failed", "unknown"]) == "failed"
    assert summarize_outcomes(["unknown", "cancelled"]) == "unknown"
    assert summarize_outcomes(["cancelled", "succeeded"]) == "cancelled"
    assert summarize_outcomes(["succeeded", "succeeded"]) == "succeeded"
    assert summarize_outcomes([]) == "unknown"
    array = aggregate_array(
        [
            TaskAttempt(2, 0, "failed"),
            TaskAttempt(2, 1, "succeeded"),
            TaskAttempt(4, 0, "failed"),
        ]
    )
    assert array.outcome == "failed"
    assert array.failed_indices == (4,)
    assert array.latest == ((2, "succeeded"), (4, "failed"))


def test_run_job_aggregate_order_and_attention_names() -> None:
    aggregate = aggregate_jobs(
        {
            "j-cancel": "cancelled",
            "j-unknown": "unknown",
            "j-fail": "failed",
            "j-run": "running",
        }
    )
    assert aggregate.fact == "running"
    assert aggregate.failed_jobs == ("j-fail",)
    assert aggregate.unknown_jobs == ("j-unknown",)
    assert aggregate.cancelled_jobs == ("j-cancel",)
    assert aggregate_jobs({"a": "pending", "b": "running"}).fact == "running"
    assert aggregate_jobs({"a": "pending"}).fact == "pending"
    assert aggregate_jobs({"a": "failed", "b": "unknown"}).fact == "failed"
    assert aggregate_jobs({"a": "unknown", "b": "cancelled"}).fact == "unknown"
    assert aggregate_jobs({"a": "cancelled", "b": "succeeded"}).fact == "cancelled"
    assert aggregate_jobs({"a": "succeeded"}).fact == "succeeded"
    assert aggregate_jobs({}).fact == "unknown"


def test_freeze_only_after_jobs_stop_or_failure() -> None:
    assert not freeze_allowed({})
    assert not freeze_allowed({"a": "running", "b": "failed"})
    assert freeze_allowed({"a": "succeeded", "b": "cancelled"})
    assert freeze_allowed({"a": "failed", "b": "unknown"})
    assert not freeze_allowed({"a": "unknown"})


def test_expectation_globs_and_validation() -> None:
    assert match_pattern("output/*.csv", "output/a.csv")
    assert not match_pattern("output/*.csv", "output/sub/a.csv")
    assert match_pattern("output/**/*.csv", "output/sub/a.csv")
    assert match_pattern("output/**/*.csv", "output/a.csv")
    assert match_pattern("output/**/fit?.json", "output/fit1.json")
    assert match_pattern("./output/fit.json", "output/fit.json")
    assert not match_pattern("output/fit.json", "output/fit.json.bak")
    assert validate_pattern("././output/x") == "output/x"
    for invalid in ("/abs/x", "../x", "output/../../x", ""):
        with pytest.raises(PatternError):
            validate_pattern(invalid)
    assert expectations_result([], ["output/a.csv"]) == ("none", ())
    assert expectations_result(["output/*.csv"], ["output/a.csv"]) == ("met", ())
    assert expectations_result(["output/*.csv", "output/fit.json"], ["output/a.csv"]) == (
        "unmet",
        ("output/fit.json",),
    )


def test_unmet_expectation_is_outputs_failure_and_wait_failure() -> None:
    facts = set_jobs(RunFacts(launch="submitted"), "succeeded")
    facts = seal_outputs(facts, "seal-a", "unmet")
    assert facts.jobs == "succeeded"
    assert facts.outputs.expectations == "unmet"
    assert wait_verdict(facts) == ("failed", codes.FAILED)


def test_wait_known_verdicts_precede_reachability_and_deadline() -> None:
    succeeded = seal_outputs(set_jobs(RunFacts(launch="submitted"), "succeeded"), "seal-a", "met")
    assert wait_verdict(succeeded, reachable=False, deadline_reached=True) == ("done", codes.DONE)
    assert wait_verdict(RunFacts(launch="submitted", jobs="unknown")) == (
        "unknown",
        codes.UNKNOWN,
    )
    assert wait_verdict(RunFacts(launch="submit_unknown"), reachable=False) == (
        "unknown",
        codes.UNKNOWN,
    )
    assert wait_verdict(RunFacts(launch="submitted", jobs="pending"), reachable=False) == (
        "unreachable",
        codes.UNREACHABLE,
    )
    assert wait_verdict(RunFacts(launch="submitted", jobs="running"), deadline_reached=True) == (
        "deadline",
        codes.DEADLINE,
    )
    assert wait_verdict(RunFacts(launch="submitted", jobs="running")) == (None, None)


def test_bare_job_wait_verdict() -> None:
    assert job_wait_verdict("succeeded") == ("done", codes.DONE)
    assert job_wait_verdict(JobOutcome("cancelled", None, None, "cancelled")) == (
        "failed",
        codes.FAILED,
    )
    assert job_wait_verdict("running") == (None, None)
