# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""The five run facts, their transition rules, and the derived headline."""

from dataclasses import dataclass, replace


LAUNCH_STATES = frozenset({"registered", "staged", "submitted", "submit_unknown", "abandoned"})
JOB_STATES = frozenset({"pending", "running", "succeeded", "failed", "cancelled", "unknown"})
OUTPUT_STATES = frozenset({"open", "sealed"})
EXPECTATION_STATES = frozenset({"met", "unmet", "none"})
RETRIEVAL_STATES = frozenset({"none", "partial", "complete", "not_needed"})
SITE_DATA_STATES = frozenset({"absent", "present", "cleaning", "cleaned", "missing"})
_TERMINAL_JOBS = frozenset({"succeeded", "failed", "cancelled"})


class TransitionError(ValueError):
    """A requested fact transition is not allowed."""

    def __init__(self, fact: str, old: str, new: str, detail: str | None = None) -> None:
        message = f"invalid {fact} transition: {old!r} -> {new!r}"
        if detail:
            message += f" ({detail})"
        super().__init__(message)
        self.fact = fact
        self.old = old
        self.new = new


@dataclass(frozen=True)
class OutputsFact:
    """Open outputs or a seal with its digest and expectation result."""

    state: str = "open"
    digest: str | None = None
    expectations: str | None = None

    def __post_init__(self) -> None:
        if self.state == "open":
            if self.digest is not None or self.expectations is not None:
                raise ValueError("open outputs cannot carry a digest or expectation result")
        elif self.state == "sealed":
            if not self.digest:
                raise ValueError("sealed outputs require a digest")
            if self.expectations not in EXPECTATION_STATES:
                raise ValueError("sealed outputs require met, unmet, or none expectations")
        else:
            raise ValueError(f"unknown outputs state {self.state!r}")


@dataclass(frozen=True)
class RetrievalFact:
    """Retrieval status bound to one seal digest, if a seal exists."""

    state: str = "none"
    seal_digest: str | None = None

    def __post_init__(self) -> None:
        if self.state not in RETRIEVAL_STATES:
            raise ValueError(f"unknown retrieval state {self.state!r}")
        if self.state == "none" and self.seal_digest is None:
            return
        if not self.seal_digest:
            raise ValueError("retrieval facts other than open-output none require a seal digest")


@dataclass(frozen=True)
class RunFacts:
    """Immutable launch, job, outputs, retrieval, and site-data facts."""

    launch: str = "registered"
    jobs: str = "pending"
    outputs: OutputsFact = OutputsFact()
    retrieval: RetrievalFact = RetrievalFact()
    site_data: str = "absent"

    def __post_init__(self) -> None:
        if self.launch not in LAUNCH_STATES:
            raise ValueError(f"unknown launch state {self.launch!r}")
        if self.jobs not in JOB_STATES:
            raise ValueError(f"unknown jobs state {self.jobs!r}")
        if self.site_data not in SITE_DATA_STATES:
            raise ValueError(f"unknown site-data state {self.site_data!r}")
        if not isinstance(self.outputs, OutputsFact) or not isinstance(self.retrieval, RetrievalFact):
            raise TypeError("outputs and retrieval must be their fact records")
        if self.outputs.state == "open":
            if self.retrieval != RetrievalFact():
                raise ValueError("open outputs require retrieval none with no seal digest")
        elif self.retrieval.seal_digest != self.outputs.digest:
            raise ValueError("retrieval must be bound to the current seal digest")


def transition_launch(facts: RunFacts, target: str) -> RunFacts:
    """Advance launch through staging and submission, or abandon it."""
    old = facts.launch
    allowed = {
        "registered": {"staged", "submit_unknown", "abandoned"},
        "staged": {"submitted", "submit_unknown", "abandoned"},
        "submitted": {"abandoned"},
        "submit_unknown": {"submitted", "abandoned"},
        "abandoned": set(),
    }
    if target == old:
        return facts
    if target not in LAUNCH_STATES or target not in allowed[old]:
        raise TransitionError("launch", old, target)
    return replace(facts, launch=target)


def set_jobs(facts: RunFacts, target: str, *, reopened: bool = False) -> RunFacts:
    """Set the jobs aggregate, requiring explicit new work to reopen a terminal result."""
    old = facts.jobs
    if target not in JOB_STATES:
        raise TransitionError("jobs", old, target)
    if old == target:
        return facts
    if old in _TERMINAL_JOBS and target in {"pending", "running"} and not reopened:
        raise TransitionError("jobs", old, target, "new work requires reopened=True")
    return replace(facts, jobs=target)


def seal_outputs(facts: RunFacts, digest: str, expectations: str) -> RunFacts:
    """Record a new seal and reset retrieval to none for that seal."""
    if not digest:
        raise ValueError("seal digest must not be empty")
    if expectations not in EXPECTATION_STATES:
        raise TransitionError("outputs expectations", facts.outputs.expectations or "open", expectations)
    outputs = OutputsFact("sealed", digest, expectations)
    retrieval = RetrievalFact("none", digest)
    return replace(facts, outputs=outputs, retrieval=retrieval)


def reopen_outputs(facts: RunFacts, *, resubmit: bool = False) -> RunFacts:
    """Reopen sealed outputs only as part of a resubmission."""
    if facts.outputs.state == "open":
        return facts
    if not resubmit:
        raise TransitionError("outputs", "sealed", "open", "requires resubmit=True")
    return replace(facts, outputs=OutputsFact(), retrieval=RetrievalFact())


def record_retrieval(facts: RunFacts, target: str, seal_digest: str) -> RunFacts:
    """Record retrieval progress against the current seal."""
    old = facts.retrieval.state
    if facts.outputs.state != "sealed":
        raise TransitionError("retrieval", old, target, "outputs are open")
    if seal_digest != facts.outputs.digest:
        raise TransitionError("retrieval", old, target, "seal digest is not current")
    if target not in RETRIEVAL_STATES or target == "none":
        raise TransitionError("retrieval", old, target)
    allowed = {
        "none": {"partial", "complete", "not_needed"},
        "partial": {"complete", "not_needed"},
        "not_needed": {"partial", "complete"},
        "complete": set(),
    }
    if target == old:
        return facts
    if target not in allowed[old]:
        raise TransitionError("retrieval", old, target)
    return replace(facts, retrieval=RetrievalFact(target, seal_digest))


def transition_site_data(
    facts: RunFacts,
    target: str,
    *,
    verified: bool = False,
    clean_abandoned: bool = False,
    targets_intact: bool = False,
) -> RunFacts:
    """Move site data through presence and verified cleanup states."""
    old = facts.site_data
    if target == old:
        return facts
    allowed = {
        "absent": {"present"},
        "present": {"cleaning", "missing"},
        "cleaning": {"cleaned", "missing", "present"},
        "cleaned": set(),
        "missing": {"cleaning", "present"},
    }
    if target not in SITE_DATA_STATES or target not in allowed[old]:
        raise TransitionError("site data", old, target)
    if old == "cleaning" and target == "cleaned" and not verified:
        raise TransitionError("site data", old, target, "removal must be verified")
    if old == "cleaning" and target == "present" and not (clean_abandoned and targets_intact):
        raise TransitionError("site data", old, target, "abandoned clean must leave all targets intact")
    return replace(facts, site_data=target)


def headline(facts: RunFacts) -> tuple[str, str | None]:
    """Return the user-facing headline and, for failures, its source."""
    if facts.launch == "abandoned":
        return "abandoned", None
    if facts.launch == "submit_unknown":
        return "unknown", None
    if facts.launch in {"registered", "staged"}:
        return "queued", None
    if facts.jobs == "pending":
        return "queued", None
    if facts.jobs == "running":
        return "running", None
    if facts.jobs == "unknown":
        return "unknown", None
    if facts.jobs == "failed":
        return "failed", "job"
    if facts.jobs == "cancelled":
        return "cancelled", None
    if facts.outputs.state == "open":
        return "sealing", None
    if facts.outputs.expectations == "unmet":
        return "failed", "outputs"
    return "succeeded", None
