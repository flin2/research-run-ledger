# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Parse Slurm queue and accounting snapshots."""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import re

from rrun.endpoint.reconcile import SACCT_FIELDS
from rrun.model.evidence import JobEvidence, accounting_matches_attempt
from rrun.model.outcome import parse_slurm_exitcode
from . import ExitReceipt, SchedulerOutputError, utc_time

SQUEUE_FORMAT = "%i|%T|%r"
SQUEUE_ARGS = ("-h", "-r", "-u", "{user}", "-o", SQUEUE_FORMAT)
SACCT_ARGS = ("-n", "-P", "--duplicates", "-S", "{start}", "-o", SACCT_FIELDS)
SACCT_ENV = (("SLURM_TIME_FORMAT", "%s"),)


@dataclass(frozen=True)
class JobID:
    full: str
    base: str
    index: int | None = None
    indices: tuple[int, ...] = ()
    het: str | None = None
    step: str | None = None

    @property
    def parent(self) -> str:
        return f"{self.base}+{self.het}" if self.het else self.base


def expand_array_spec(spec: str | None, limit: int = 100000) -> tuple[int, ...]:
    try:
        if not spec:
            return ()
        out: set[int] = set()
        for part in spec.strip().strip("[]").split("%")[0].split(","):
            match = re.fullmatch(r"(\d+)(?:-(\d+))?(?::(\d+))?", part.strip())
            if not match:
                raise ValueError("invalid array spec")
            a, b, step = int(match[1]), int(match[2] or match[1]), int(match[3] or 1)
            if not step or b < a or (b - a) // step + 1 > limit:
                raise ValueError("invalid or excessive array spec")
            out.update(range(a, b + 1, step))
            if len(out) > limit:
                raise ValueError("excessive array spec")
        return tuple(sorted(out))
    except ValueError as exc:
        raise SchedulerOutputError("slurm", "invalid array specification") from exc


def split_job_id(text: str) -> JobID:
    try:
        match = re.fullmatch(r"(\d+)(?:_(\d+|\[[^]]+\]))?(?:\+(\d+))?(?:\.([A-Za-z0-9_-]+))?", text.strip())
        if not match:
            raise ValueError("invalid job ID")
        part = match[2]
        return JobID(
            text.strip(),
            match[1],
            int(part) if part and part.isdigit() else None,
            expand_array_spec(part) if part and part.startswith("[") else (),
            match[3],
            match[4],
        )
    except (ValueError, OverflowError) as exc:
        raise SchedulerOutputError("slurm", "invalid job ID") from exc


@dataclass(frozen=True)
class SlurmRow:
    job_id: JobID
    state: str
    reason: str | None = None
    exit_status: int | None = None
    exit_signal: int | None = None
    restart: int | None = None
    submitted_at: datetime | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    elapsed: str | None = None
    node_list: str | None = None
    node_count: int | None = None
    raw_id: str | None = None


@dataclass(frozen=True)
class Accounting:
    available: bool
    jobs: tuple[SlurmRow, ...] = ()
    steps: tuple[SlurmRow, ...] = ()
    reason: str | None = None


def parse_squeue(text: str) -> tuple[SlurmRow, ...]:
    try:
        rows = []
        for line in text.splitlines():
            if not line.strip():
                continue
            fields = line.strip().split("|")
            if len(fields) not in (2, 3, 4) or not fields[1].strip() or (len(fields) == 4 and not fields[3].isdigit()):
                raise ValueError("invalid queue row")
            rows.append(
                SlurmRow(
                    split_job_id(fields[0]),
                    fields[1].strip(),
                    fields[2].strip() if len(fields) >= 3 else None,
                    restart=int(fields[3]) if len(fields) == 4 else None,
                )
            )
        return tuple(rows)
    except (ValueError, OverflowError) as exc:
        raise SchedulerOutputError("slurm", "invalid squeue output") from exc


def parse_sacct(text: str) -> Accounting:
    if re.search(
        r"accounting storage is disabled|unable to contact|connection (?:refused|failure|failed)|"
        r"failed to connect|slurmdbd.*(?:error|unavailable)|sacct:\s*error:|connection timed out",
        text,
        re.I,
    ):
        return Accounting(False, reason=text.strip())
    jobs, steps = [], []
    try:
        for line in text.splitlines():
            if not line.strip():
                continue
            fields = line.strip().split("|")
            if len(fields) not in (7, 9, 10, 11):
                raise ValueError("wrong field count")
            raw, job, state, exit_code, submitted, start, end = fields[:7]
            if not state:
                raise ValueError("missing state")
            status, signal = parse_slurm_exitcode(exit_code)
            nodes, count = fields[7:9] if len(fields) >= 9 else ("", "")
            elapsed, restarts = (fields[9:] + ["", ""])[:2]
            if restarts and not restarts.isdigit():
                raise ValueError("invalid restart count")
            row = SlurmRow(
                split_job_id(job),
                state,
                exit_status=status,
                exit_signal=signal,
                restart=int(restarts) if restarts.isdigit() else None,
                submitted_at=utc_time(submitted),
                started_at=utc_time(start),
                ended_at=utc_time(end),
                elapsed=elapsed or None,
                node_list=nodes or None,
                node_count=int(count) if count.isdigit() else None,
                raw_id=raw,
            )
            (steps if row.job_id.step else jobs).append(row)
        return Accounting(True, tuple(jobs), tuple(steps))
    except (ValueError, OverflowError, OSError) as exc:
        raise SchedulerOutputError("slurm", "invalid sacct output") from exc


def observe_slurm_job(
    job_id: str,
    queue: tuple[SlurmRow, ...],
    accounting: Accounting,
    receipts: tuple[ExitReceipt, ...],
    observed_at: datetime,
) -> tuple[tuple[int | None, int, JobEvidence], ...]:
    return tuple(
        (index, restart, evidence)
        for index, restart, evidence, _, _ in slurm_job_attempts(job_id, queue, accounting.jobs, receipts, observed_at)
    )


def _accounting_evidence(row, observed_at, attempt):
    return JobEvidence(
        row.state,
        row.exit_status,
        row.exit_signal,
        attempt.exit_receipt if attempt else None,
        row.restart if row.restart is not None else (attempt.restart if attempt else None),
        row.started_at or (attempt.started_at if attempt else None),
        row.ended_at,
        observed_at,
    )


def _accounting_time(row):
    """Order rows without restart numbers by execution time."""
    earliest = datetime.min.replace(tzinfo=timezone.utc)
    return row.started_at or row.submitted_at or earliest, row.submitted_at or earliest, row.ended_at or earliest


def slurm_job_attempts(
    job_id: str,
    queue: tuple[SlurmRow, ...],
    accounting: tuple[SlurmRow, ...],
    receipts: tuple[ExitReceipt, ...],
    observed_at: datetime,
) -> tuple[tuple[int | None, int, JobEvidence, str | None, str | None], ...]:
    """Return each attempt with metadata from the rows used for its evidence."""
    target = split_job_id(job_id)
    selected: dict[tuple[int | None, int], JobEvidence] = {}
    latest: dict[int | None, int] = {}
    nodes: dict[tuple[int | None, int], str | None] = {}
    reasons: dict[tuple[int | None, int], str | None] = {}
    unnumbered: dict[int | None, SlurmRow] = {}
    relevant = [
        r
        for r in receipts
        if (r.job_id == target.parent or (not r.job_id and target.het is None))
        and (target.index is None or r.index == target.index)
    ]
    for receipt in relevant:
        latest[receipt.index] = max(latest.get(receipt.index, 0), receipt.restart)
        selected[(receipt.index, receipt.restart)] = JobEvidence(
            exit_receipt=receipt.code, restart=receipt.restart, started_at=receipt.started_at, observed_at=observed_at
        )
    for row in accounting:
        if (
            row.job_id.base != target.base
            or row.job_id.het != target.het
            or (
                target.index is not None and row.job_id.index != target.index and target.index not in row.job_id.indices
            )
        ):
            continue
        restart = row.restart
        for idx in row.job_id.indices or (row.job_id.index,):
            if target.index is not None and idx != target.index:
                continue
            if restart is None:
                prior = unnumbered.get(idx)
                if prior is None or _accounting_time(row) >= _accounting_time(prior):
                    unnumbered[idx] = row
                continue
            key = (idx, restart)
            old = selected.get(key)
            if not accounting_matches_attempt({"end": row.ended_at}, old):
                continue
            latest[idx] = max(latest.get(idx, 0), restart)
            nodes[key] = row.node_list
            selected[key] = _accounting_evidence(row, observed_at, old)
    for idx, row in unnumbered.items():
        # Use the latest known slot without inferring another restart number from duplicate accounting rows.
        key = (idx, latest.get(idx, 0))
        old = selected.get(key)
        if old and (old.scheduler_state is not None or not accounting_matches_attempt({"end": row.ended_at}, old)):
            continue
        # The receipt belongs to this row only if its attempt marker falls within the scheduler allocation.
        matched = (
            old
            if old
            and old.started_at
            and row.started_at
            and row.started_at <= old.started_at <= (row.ended_at or observed_at)
            else None
        )
        nodes[key] = row.node_list
        selected[key] = _accounting_evidence(row, observed_at, matched)
    for row in queue:
        if (
            row.job_id.base != target.base
            or row.job_id.het != target.het
            or (
                target.index is not None and row.job_id.index != target.index and target.index not in row.job_id.indices
            )
        ):
            continue
        for idx in row.job_id.indices or (row.job_id.index,):
            if target.index is not None and idx != target.index:
                continue
            restart = row.restart if row.restart is not None else latest.get(idx, 0)
            key = (idx, restart)
            latest[idx] = max(latest.get(idx, 0), restart)
            reasons[key] = row.reason
            old = selected.get(key, JobEvidence(restart=restart, observed_at=observed_at))
            selected[key] = replace(old, scheduler_state=row.state, ended_at=None, observed_at=observed_at)
    if not selected:
        selected[(target.index, 0)] = JobEvidence(restart=0, observed_at=observed_at)
    return tuple(
        (idx, restart, evidence, reasons.get((idx, restart)), nodes.get((idx, restart)))
        for (idx, restart), evidence in sorted(
            selected.items(), key=lambda x: (-1 if x[0][0] is None else x[0][0], x[0][1])
        )
    )
