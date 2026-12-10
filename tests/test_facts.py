# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for the five facts and their transition rules."""

import itertools

import pytest

from rrun.model.facts import (
    JOB_STATES,
    LAUNCH_STATES,
    OUTPUT_STATES,
    RETRIEVAL_STATES,
    SITE_DATA_STATES,
    OutputsFact,
    RetrievalFact,
    RunFacts,
    TransitionError,
    headline,
    record_retrieval,
    reopen_outputs,
    seal_outputs,
    set_jobs,
    transition_launch,
    transition_site_data,
)


def test_launch_transition_graph() -> None:
    allowed = {
        ("registered", "staged"),
        ("registered", "submit_unknown"),
        ("registered", "abandoned"),
        ("staged", "submitted"),
        ("staged", "submit_unknown"),
        ("staged", "abandoned"),
        ("submitted", "abandoned"),
        ("submit_unknown", "submitted"),
        ("submit_unknown", "abandoned"),
    }
    for old, new in itertools.product(LAUNCH_STATES, repeat=2):
        facts = RunFacts(launch=old)
        if old == new or (old, new) in allowed:
            assert transition_launch(facts, new).launch == new
        else:
            with pytest.raises(TransitionError, match="launch"):
                transition_launch(facts, new)


def test_job_terminal_result_requires_reopened_for_new_work() -> None:
    for old in ("succeeded", "failed", "cancelled"):
        for target in ("pending", "running"):
            facts = RunFacts(jobs=old)
            with pytest.raises(TransitionError, match="jobs"):
                set_jobs(facts, target)
            assert set_jobs(facts, target, reopened=True).jobs == target
    assert JOB_STATES == {"pending", "running", "succeeded", "failed", "cancelled", "unknown"}


def test_seal_resets_retrieval_and_not_needed_can_be_revised() -> None:
    facts = seal_outputs(RunFacts(), "seal-a", "met")
    assert facts.retrieval == RetrievalFact("none", "seal-a")
    facts = record_retrieval(facts, "not_needed", "seal-a")
    facts = record_retrieval(facts, "complete", "seal-a")
    assert facts.retrieval == RetrievalFact("complete", "seal-a")
    with pytest.raises(TransitionError, match="complete.*partial"):
        record_retrieval(facts, "partial", "seal-a")
    facts = seal_outputs(facts, "seal-b", "none")
    assert facts.retrieval == RetrievalFact("none", "seal-b")
    assert facts.outputs == OutputsFact("sealed", "seal-b", "none")
    with pytest.raises(TransitionError, match="not current"):
        record_retrieval(facts, "partial", "seal-a")
    facts = record_retrieval(facts, "partial", "seal-b")
    assert record_retrieval(facts, "complete", "seal-b").retrieval.state == "complete"


def test_outputs_reopen_only_for_resubmit() -> None:
    facts = seal_outputs(RunFacts(), "seal-a", "met")
    with pytest.raises(TransitionError, match="resubmit"):
        reopen_outputs(facts)
    reopened = reopen_outputs(facts, resubmit=True)
    assert reopened.outputs == OutputsFact()
    assert reopened.retrieval == RetrievalFact()


def test_site_data_requires_verified_clean_and_intact_abandonment() -> None:
    facts = transition_site_data(RunFacts(), "present")
    facts = transition_site_data(facts, "cleaning")
    with pytest.raises(TransitionError, match="verified"):
        transition_site_data(facts, "cleaned")
    with pytest.raises(TransitionError, match="targets intact"):
        transition_site_data(facts, "present", clean_abandoned=True)
    facts = transition_site_data(facts, "present", clean_abandoned=True, targets_intact=True)
    facts = transition_site_data(facts, "cleaning")
    assert transition_site_data(facts, "cleaned", verified=True).site_data == "cleaned"
    present = transition_site_data(RunFacts(), "present")
    missing = transition_site_data(present, "missing")
    assert missing.site_data == "missing"
    assert transition_site_data(missing, "cleaning").site_data == "cleaning"
    assert transition_site_data(missing, "present").site_data == "present"
    assert SITE_DATA_STATES == {"absent", "present", "cleaning", "cleaned", "missing"}


def test_cleaned_site_data_is_terminal() -> None:
    cleaned = RunFacts(site_data="cleaned")
    for target in SITE_DATA_STATES - {"cleaned"}:
        with pytest.raises(TransitionError, match="site data"):
            transition_site_data(
                cleaned,
                target,
                verified=True,
                clean_abandoned=True,
                targets_intact=True,
            )


def test_unmet_expectation_changes_headline_without_changing_jobs() -> None:
    facts = set_jobs(RunFacts(launch="submitted"), "succeeded")
    facts = seal_outputs(facts, "seal-a", "unmet")
    assert facts.jobs == "succeeded"
    assert headline(facts) == ("failed", "outputs")


def test_headline_uses_launch_then_jobs_and_outputs() -> None:
    assert headline(RunFacts(launch="registered")) == ("queued", None)
    assert headline(RunFacts(launch="staged")) == ("queued", None)
    assert headline(RunFacts(launch="submit_unknown")) == ("unknown", None)
    assert headline(RunFacts(launch="abandoned")) == ("abandoned", None)
    assert headline(RunFacts(launch="submitted", jobs="running")) == ("running", None)
    assert headline(RunFacts(launch="submitted", jobs="failed")) == ("failed", "job")
    assert headline(RunFacts(launch="submitted", jobs="cancelled")) == ("cancelled", None)
    succeeded = set_jobs(RunFacts(launch="submitted"), "succeeded")
    assert headline(succeeded) == ("sealing", None)
    assert headline(seal_outputs(succeeded, "seal-a", "none")) == ("succeeded", None)


def test_retrieval_state_words_are_frozen() -> None:
    assert RETRIEVAL_STATES == {"none", "partial", "complete", "not_needed"}
    assert OUTPUT_STATES == {"open", "sealed"}
