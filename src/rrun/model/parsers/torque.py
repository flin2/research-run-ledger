# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Parse complete Torque XML snapshots."""

from dataclasses import dataclass
from datetime import datetime
import re
import xml.etree.ElementTree as ET

from rrun.model.evidence import JobEvidence, accounting_matches_attempt
from rrun.model.outcome import split_torque_exit
from . import ExitReceipt, SchedulerOutputError, utc_time

QSTAT_ARGS = ("-x", "-t")


@dataclass(frozen=True)
class TorqueRow:
    job_id: str
    base: str
    index: int | None
    state: str
    exit_status: int | None
    exit_signal: int | None
    started_at: datetime | None
    ended_at: datetime | None
    queue: str | None
    node_list: str | None
    owner: str | None = None
    euser: str | None = None
    start_count: int | None = None


def split_job_id(text: str) -> tuple[str, int | None, bool]:
    try:
        match = re.fullmatch(r"(\d+)(?:\[(\d*)\])?(?:\.[A-Za-z0-9_.-]+)?", text.strip())
        if not match:
            raise ValueError("invalid job ID")
        return match[1], int(match[2]) if match[2] else None, match[2] is not None
    except (ValueError, OverflowError) as exc:
        raise SchedulerOutputError("torque", "invalid job ID") from exc


def parent_job_id(job_id: str, base: str) -> str:
    _, separator, server = job_id.partition(".")
    return base + separator + server


def parse_qstat(text: str) -> tuple[TorqueRow, ...]:
    try:
        root = ET.fromstring(text)
        if (
            root.tag != "Data"
            or (root.text and root.text.strip())
            or any(child.tag != "Job" or (child.tail and child.tail.strip()) for child in root)
        ):
            raise ValueError("expected Data document")
        rows = []
        for job in root:
            if len(job.findall("Job_Id")) != 1 or len(job.findall("job_state")) != 1:
                raise ValueError("missing or repeated job fields")
            jid = (job.findtext("Job_Id") or "").strip()
            state = (job.findtext("job_state") or "").strip()
            if not state:
                raise ValueError("missing state")
            base, idx, _ = split_job_id(jid)
            array_id = job.findtext("job_array_id")
            if idx is None and array_id and array_id.strip().isdigit():
                idx = int(array_id)
            value = job.findtext("exit_status")
            status, signal = split_torque_exit(int(value)) if value and value.strip() else (None, None)
            count = (job.findtext("start_count") or "").strip()
            if count and not count.isdecimal():
                raise ValueError("invalid start_count")
            rows.append(
                TorqueRow(
                    jid,
                    base,
                    idx,
                    state,
                    status,
                    signal,
                    utc_time(job.findtext("start_time")),
                    utc_time(job.findtext("comp_time")),
                    job.findtext("queue"),
                    job.findtext("exec_host"),
                    (job.findtext("Job_Owner") or "").strip() or None,
                    (job.findtext("euser") or "").strip() or None,
                    int(count) if count else None,
                )
            )
        return tuple(rows)
    except (ET.ParseError, ValueError, OverflowError, OSError) as exc:
        raise SchedulerOutputError("torque", "invalid or incomplete qstat XML") from exc


def observe_torque_job(
    job_id: str, rows: tuple[TorqueRow, ...], receipts: tuple[ExitReceipt, ...], observed_at: datetime
) -> tuple[tuple[int | None, int, JobEvidence], ...]:
    return tuple(
        (index, restart, evidence)
        for index, restart, evidence, _ in torque_job_attempts(job_id, rows, receipts, observed_at)
    )


def torque_job_attempts(
    job_id: str, rows: tuple[TorqueRow, ...], receipts: tuple[ExitReceipt, ...], observed_at: datetime
) -> tuple[tuple[int | None, int, JobEvidence, str | None], ...]:
    """Return each attempt and the node from its accepted scheduler row, if any."""
    base, only, _ = split_job_id(job_id)
    target_server = job_id.partition(".")[2]
    selected: dict[tuple[int | None, int], JobEvidence] = {}
    latest_receipt: dict[int | None, int] = {}
    nodes: dict[tuple[int | None, int], str | None] = {}
    for receipt in receipts:
        if receipt.job_id in ("", base) and (only is None or only == receipt.index):
            latest_receipt[receipt.index] = max(latest_receipt.get(receipt.index, 0), receipt.restart)
            selected[(receipt.index, receipt.restart)] = JobEvidence(
                exit_receipt=receipt.code,
                restart=receipt.restart,
                started_at=receipt.started_at,
                observed_at=observed_at,
            )
    for row in rows:
        row_server = row.job_id.partition(".")[2]
        if (
            row.base != base
            or (only is not None and row.index != only)
            or (target_server and target_server != row_server)
        ):
            continue
        restart = max(0, row.start_count - 1) if row.start_count is not None else latest_receipt.get(row.index, 0)
        key = (row.index, restart)
        old = selected.get(key)
        if accounting_matches_attempt({"end": row.ended_at}, old):
            nodes[key] = row.node_list
            selected[key] = JobEvidence(
                row.state,
                row.exit_status,
                row.exit_signal,
                old.exit_receipt if old else None,
                restart,
                row.started_at or (old.started_at if old else None),
                row.ended_at,
                observed_at,
            )
    if not selected:
        selected[(only, 0)] = JobEvidence(restart=0, observed_at=observed_at)
    return tuple(
        (idx, restart, ev, nodes.get((idx, restart)))
        for (idx, restart), ev in sorted(selected.items(), key=lambda x: (-1 if x[0][0] is None else x[0][0], x[0][1]))
    )
