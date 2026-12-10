# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Parse systemd property blocks and combine them with scoped exit receipts."""

from dataclasses import dataclass
from datetime import datetime, timezone
import re

from rrun.model.evidence import JobEvidence
from . import ExitReceipt, SchedulerOutputError, utc_time

SYSTEMCTL_PROPERTIES = (
    "Id",
    "ActiveState",
    "SubState",
    "Result",
    "ExecMainStatus",
    "ExecMainCode",
    "ExecMainStartTimestamp",
    "ExecMainExitTimestamp",
    "InvocationID",
)
SYSTEMCTL_ARGS = ("--user", "show", "--property=" + ",".join(SYSTEMCTL_PROPERTIES))
SYSTEMCTL_ENV = (("TZ", "UTC"),)


@dataclass(frozen=True)
class DirectRow:
    unit: str
    active_state: str
    sub_state: str | None = None
    result: str | None = None
    exec_main_status: int | None = None
    exec_main_code: str | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    invocation_id: str | None = None


def _systemd_time(value: str | None) -> datetime | None:
    if not value or value in {"n/a", "0", "-"}:
        return None
    try:
        return utc_time(value)
    except ValueError:
        pass
    for fmt in ("%a %Y-%m-%d %H:%M:%S %Z", "%a %Y-%m-%d %H:%M:%S %z"):
        if fmt.endswith("%Z") and value.rsplit(" ", 1)[-1] not in {"UTC", "GMT"}:
            continue
        try:
            parsed = datetime.strptime(value, fmt)
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        except ValueError:
            continue
    raise ValueError("invalid systemd timestamp")


def parse_direct(text: str) -> tuple[DirectRow, ...]:
    """Read one or more blank-line-separated ``systemctl show`` blocks."""
    try:
        rows = []
        for block in re.split(r"\n\s*\n", text.strip()):
            if not block.strip():
                continue
            fields = {}
            for line in block.splitlines():
                key, sep, value = line.partition("=")
                if not sep or not key or key in fields:
                    raise ValueError("invalid property")
                fields[key] = value
            if not fields.get("Id") or not fields.get("ActiveState"):
                raise ValueError("missing required property")
            status = fields.get("ExecMainStatus")
            rows.append(
                DirectRow(
                    fields["Id"],
                    fields["ActiveState"],
                    fields.get("SubState"),
                    fields.get("Result"),
                    int(status) if status else None,
                    fields.get("ExecMainCode") or None,
                    _systemd_time(fields.get("ExecMainStartTimestamp")),
                    _systemd_time(fields.get("ExecMainExitTimestamp")),
                    fields.get("InvocationID") or None,
                )
            )
        return tuple(rows)
    except (ValueError, OverflowError, OSError) as exc:
        raise SchedulerOutputError("direct", "invalid systemctl output") from exc


def observe_direct_job(
    unit: str, rows: tuple[DirectRow, ...], receipts: tuple[ExitReceipt, ...], observed_at: datetime
) -> tuple[tuple[int | None, int, JobEvidence], ...]:
    """Observe a unit using receipts already attributed to it by the caller."""
    row = next((row for row in rows if row.unit == unit), None)
    if not receipts:
        receipts = (ExitReceipt(unit, None, 0, None),)
    latest = max(receipt.restart for receipt in receipts)
    result = []
    for receipt in receipts:
        state = (
            "running"
            if row and row.active_state == "active" and row.sub_state == "running" and receipt.restart == latest
            else None
        )
        result.append(
            (
                receipt.index,
                receipt.restart,
                JobEvidence(
                    scheduler_state=state,
                    exit_receipt=receipt.code,
                    restart=receipt.restart,
                    started_at=receipt.started_at or (row.started_at if row and receipt.restart == latest else None),
                    observed_at=observed_at,
                ),
            )
        )
    return tuple(result)


def parse_direct_receipts(job_id: str, files: dict[str, str]):
    """Adapt direct receipt names to the common scheduler receipt parser."""
    from . import parse_exit_receipts

    lines = ["present 1"]
    pattern = re.compile(r"(exit_status|attempt_started)\." + re.escape(job_id) + r"\.r(\d+)")
    for name, value in files.items():
        match = pattern.fullmatch(name)
        if not match or not re.fullmatch(r"-?\d+", value.strip()):
            raise SchedulerOutputError("receipts", "invalid direct receipt")
        lines.append(f"exit {match[1]}.1.r{match[2]} {value.strip()}")
    return parse_exit_receipts("\n".join(lines)).executions
