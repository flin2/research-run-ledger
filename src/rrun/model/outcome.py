# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Pure scheduler outcome classification, aggregation, globs, and wait verdicts."""

from dataclasses import dataclass
import fnmatch
from typing import Iterable, Mapping

from rrun import codes

from .evidence import JobEvidence
from .facts import RunFacts


SLURM_PENDING = frozenset({"PENDING", "REQUEUED", "REQUEUE_FED", "RESIZING", "SUSPENDED"})
SLURM_RUNNING = frozenset({"RUNNING", "COMPLETING", "SIGNALING", "STAGE_OUT"})
SLURM_FAILED = frozenset(
    {
        "FAILED",
        "TIMEOUT",
        "OUT_OF_MEMORY",
        "NODE_FAIL",
        "PREEMPTED",
        "DEADLINE",
        "BOOT_FAIL",
        "REVOKED",
        "SPECIAL_EXIT",
    }
)
TORQUE_PENDING = frozenset({"Q", "H", "W", "T", "S", "U", "M", "B"})
TORQUE_RUNNING = frozenset({"R", "E"})
TORQUE_DONE = frozenset({"C", "F", "X"})
_ACTIVE = frozenset({"pending", "running"})


class PatternError(ValueError):
    """A file expectation is not a relative path pattern."""


@dataclass(frozen=True)
class JobOutcome:
    """Classification of one scheduler job or array task."""

    outcome: str
    exit_status: int | None
    exit_signal: int | None
    reason: str


@dataclass(frozen=True)
class JobsAggregate:
    """Run-level job fact and the named jobs in each attention category."""

    fact: str
    failed_jobs: tuple[str, ...]
    unknown_jobs: tuple[str, ...]
    cancelled_jobs: tuple[str, ...]


@dataclass(frozen=True)
class TaskAttempt:
    """One classified array task attempt."""

    index: int
    restart: int
    outcome: str


@dataclass(frozen=True)
class ArrayOutcome:
    """Array summary formed from each task's latest restart."""

    outcome: str
    failed_indices: tuple[int, ...]
    latest: tuple[tuple[int, str], ...]


def parse_slurm_exitcode(text: str | None) -> tuple[int | None, int | None]:
    """Parse Slurm's ``ExitCode`` value, ``status:signal``."""
    if text is None or text == "":
        return None, None
    status, _, signal = str(text).partition(":")
    return int(status), (int(signal) if signal else None)


def split_torque_exit(raw: int | None) -> tuple[int | None, int | None]:
    """Split Torque's signal encoding, where values at least 256 encode a signal."""
    if raw is None:
        return None, None
    raw = int(raw)
    return raw, (raw - 256 if raw >= 256 else None)


def classify(scheduler: str, evidence: JobEvidence) -> JobOutcome:
    """Classify by scheduler state first and an exit receipt second."""
    if scheduler not in {"slurm", "torque", "direct"}:
        raise ValueError(f"unknown scheduler {scheduler!r}")
    state = evidence.scheduler_state
    status = evidence.exit_status
    signal = evidence.exit_signal
    receipt = evidence.exit_receipt
    if state is None or str(state).strip() == "":
        if receipt is None:
            return JobOutcome("unknown", None, None, "no scheduler state and no exit receipt")
        return JobOutcome(
            "succeeded" if receipt == 0 else "failed",
            receipt,
            None,
            f"exit receipt only: {receipt}",
        )
    conflict = f"; exit receipt says {receipt}" if receipt is not None else ""
    if scheduler == "slurm":
        word = str(state).strip().split()[0].rstrip("+").upper()
        code = f"{status}:{signal}" if status is not None else "?"
        if word in SLURM_PENDING:
            return JobOutcome("pending", status, signal, word)
        if word in SLURM_RUNNING:
            return JobOutcome("running", status, signal, word)
        if word == "COMPLETED":
            if receipt not in (None, 0):
                return JobOutcome("failed", status, signal, f"COMPLETED but exit receipt says {receipt}")
            return JobOutcome("succeeded", status, signal, "COMPLETED")
        if word == "CANCELLED":
            return JobOutcome("cancelled", status, signal, str(state).strip())
        if word in SLURM_FAILED:
            return JobOutcome("failed", status, signal, f"{word} (exit {code}){conflict}")
        return JobOutcome("unknown", status, signal, f"unrecognized Slurm state {state!r}")
    if scheduler == "torque":
        word = str(state).strip().upper()
        if word in TORQUE_PENDING:
            return JobOutcome("pending", status, signal, f"job_state={word}")
        if word in TORQUE_RUNNING:
            return JobOutcome("running", status, signal, f"job_state={word}")
        if word in TORQUE_DONE:
            if evidence.deleted:
                return JobOutcome("cancelled", status, signal, f"job_state={word}, deleted")
            if status is None:
                if receipt is None:
                    return JobOutcome("unknown", None, None, f"job_state={word} without exit status")
                return JobOutcome(
                    "succeeded" if receipt == 0 else "failed",
                    receipt,
                    None,
                    f"job_state={word}, exit receipt only: {receipt}",
                )
            if signal is None and status >= 256:
                status, signal = split_torque_exit(status)
            if signal is not None:
                return JobOutcome("failed", status, signal, f"killed by signal {signal}{conflict}")
            if status < 0:
                return JobOutcome("failed", status, None, f"system failure (exit_status {status}){conflict}")
            if status != 0:
                return JobOutcome("failed", status, None, f"exit_status {status}{conflict}")
            if receipt not in (None, 0):
                return JobOutcome("failed", status, None, f"exit_status 0 but exit receipt says {receipt}")
            return JobOutcome("succeeded", 0, None, f"job_state={word}, exit_status 0")
        return JobOutcome("unknown", status, signal, f"unrecognized Torque state {state!r}")
    word = str(state).strip().lower()
    if word in _ACTIVE:
        return JobOutcome(word, None, None, word)
    code = status if status is not None else receipt
    if code is None:
        return JobOutcome("unknown", None, None, f"direct state {word!r} without exit code")
    succeeded = code == 0 and not signal
    return JobOutcome("succeeded" if succeeded else "failed", code, signal, f"direct exit {code}")


def summarize_outcomes(outcomes: Iterable[str]) -> str:
    """Summarize tasks: active, failed, unknown, cancelled, then all succeeded."""
    values = list(outcomes)
    if not values:
        return "unknown"
    for outcome in ("running", "pending", "failed", "unknown", "cancelled"):
        if outcome in values:
            return outcome
    return "succeeded"


def aggregate_array(attempts: Iterable[TaskAttempt]) -> ArrayOutcome:
    """Use the highest restart for each task and report failed task indices."""
    latest: dict[int, TaskAttempt] = {}
    for attempt in attempts:
        previous = latest.get(attempt.index)
        if previous is None or attempt.restart >= previous.restart:
            latest[attempt.index] = attempt
    chosen = tuple((index, latest[index].outcome) for index in sorted(latest))
    return ArrayOutcome(
        summarize_outcomes(outcome for _, outcome in chosen),
        tuple(index for index, outcome in chosen if outcome == "failed"),
        chosen,
    )


def aggregate_jobs(job_outcomes: Mapping[str, str | JobOutcome]) -> JobsAggregate:
    """Aggregate a run's jobs and report failed, unknown, and cancelled names."""
    values = {
        name: outcome.outcome if isinstance(outcome, JobOutcome) else outcome for name, outcome in job_outcomes.items()
    }
    failed = tuple(sorted(name for name, value in values.items() if value == "failed"))
    unknown = tuple(sorted(name for name, value in values.items() if value == "unknown"))
    cancelled = tuple(sorted(name for name, value in values.items() if value == "cancelled"))
    states = set(values.values())
    if "running" in states:
        fact = "running"
    elif "pending" in states:
        fact = "pending"
    elif failed:
        fact = "failed"
    elif unknown:
        fact = "unknown"
    elif cancelled:
        fact = "cancelled"
    else:
        fact = "succeeded" if values else "unknown"
    return JobsAggregate(fact, failed, unknown, cancelled)


def freeze_allowed(job_outcomes: Mapping[str, str | JobOutcome]) -> bool:
    """Allow sealing only after active jobs stop, or after a job has failed."""
    values = [outcome.outcome if isinstance(outcome, JobOutcome) else outcome for outcome in job_outcomes.values()]
    if not values or any(value in _ACTIVE for value in values):
        return False
    stopped = {"succeeded", "failed", "cancelled"}
    return all(value in stopped for value in values) or "failed" in values


def match_pattern(pattern: str, path: str) -> bool:
    """Match path components; ``*`` and ``?`` stay local and ``**`` spans components."""
    pattern_parts = [part for part in pattern.strip("/").split("/") if part not in ("", ".")]
    path_parts = [part for part in path.strip("/").split("/") if part not in ("", ".")]

    def matches(pattern_index: int, path_index: int) -> bool:
        if pattern_index == len(pattern_parts):
            return path_index == len(path_parts)
        if pattern_parts[pattern_index] == "**":
            return any(matches(pattern_index + 1, next_path) for next_path in range(path_index, len(path_parts) + 1))
        return (
            path_index < len(path_parts)
            and fnmatch.fnmatchcase(path_parts[path_index], pattern_parts[pattern_index])
            and matches(pattern_index + 1, path_index + 1)
        )

    return matches(0, 0)


def validate_pattern(pattern: str) -> str:
    """Require a relative expectation, stripping leading ``./`` components."""
    value = pattern.strip()
    while value.startswith("./"):
        value = value[2:]
    if not value or value.startswith("/") or ".." in value.split("/"):
        raise PatternError(f"expectation {pattern!r} must be relative and contain no '..' component")
    return value


def expectations_result(patterns: Iterable[str], manifest_paths: Iterable[str]) -> tuple[str, tuple[str, ...]]:
    """Return ``none``, ``met``, or ``unmet`` and the expectations without a match."""
    expected = tuple(validate_pattern(pattern) for pattern in patterns)
    if not expected:
        return "none", ()
    paths = tuple(manifest_paths)
    unmatched = tuple(pattern for pattern in expected if not any(match_pattern(pattern, path) for path in paths))
    return ("unmet" if unmatched else "met"), unmatched


def wait_verdict(
    facts: RunFacts, *, reachable: bool = True, deadline_reached: bool = False
) -> tuple[str | None, int | None]:
    """Return a run's known wait verdict, or ``(None, None)`` while it is unresolved."""
    if facts.launch == "abandoned":
        return "failed", codes.FAILED
    if facts.jobs in {"failed", "cancelled"}:
        return "failed", codes.FAILED
    if facts.outputs.state == "sealed" and facts.outputs.expectations == "unmet":
        return "failed", codes.FAILED
    if facts.jobs == "succeeded" and facts.outputs.state == "sealed" and facts.outputs.expectations in {"met", "none"}:
        return "done", codes.DONE
    if facts.launch == "submit_unknown" or facts.jobs == "unknown":
        return "unknown", codes.UNKNOWN
    if not reachable:
        return "unreachable", codes.UNREACHABLE
    if deadline_reached:
        return "deadline", codes.DEADLINE
    return None, None


def job_wait_verdict(outcome: str | JobOutcome) -> tuple[str | None, int | None]:
    """Return the wait verdict for a bare scheduler job without a seal."""
    value = outcome.outcome if isinstance(outcome, JobOutcome) else outcome
    if value == "succeeded":
        return "done", codes.DONE
    if value in {"failed", "cancelled"}:
        return "failed", codes.FAILED
    if value == "unknown":
        return "unknown", codes.UNKNOWN
    return None, None
