# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Pure scheduler output parsers and execution receipts."""

from dataclasses import dataclass
from datetime import datetime, timezone
import re


class SchedulerOutputError(ValueError):
    """A scheduler returned malformed output."""

    def __init__(self, scheduler: str, reason: str):
        self.scheduler = scheduler
        self.reason = reason
        super().__init__(f"{scheduler}: {reason}")


@dataclass(frozen=True)
class ExitReceipt:
    job_id: str
    index: int | None
    restart: int
    code: int | None
    started_at: datetime | None = None


@dataclass(frozen=True)
class Receipts:
    present: bool
    executions: tuple[ExitReceipt, ...]


def utc_time(value: str | None) -> datetime | None:
    """Read scheduler epoch seconds or an ISO timestamp as UTC."""
    if not value or value.strip() in {"0", "Unknown", "N/A", "None", "-", ""}:
        return None
    value = value.strip()
    if value.isdecimal():
        return datetime.fromtimestamp(int(value), timezone.utc)
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result.astimezone(timezone.utc)


def parse_exit_receipts(text: str) -> Receipts:
    """Parse framed exit-file listings and correlate attempt-start markers."""
    present = False
    files: dict[str, int | None] = {}
    try:
        for line in text.splitlines():
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "present" and len(parts) == 2 and parts[1] in {"0", "1"}:
                present = parts[1] == "1"
            elif parts[0] == "exit" and len(parts) in {2, 3}:
                files[parts[1]] = int(parts[2]) if len(parts) == 3 and re.fullmatch(r"-?\d+", parts[2]) else None
            else:
                raise ValueError("invalid receipt line")
        stems = {name.split(".", 1)[1] for name in files if name.startswith(("exit_status.", "attempt_started."))}
        result = []
        for stem in sorted(stems):
            match = re.fullmatch(r"(\d+)(?:\.(\d+))?\.r(\d+)", stem)
            if not match:
                raise ValueError("invalid receipt name")
            start = files.get("attempt_started." + stem)
            result.append(
                ExitReceipt(
                    match[1],
                    int(match[2]) if match[2] else None,
                    int(match[3]),
                    files.get("exit_status." + stem),
                    utc_time(str(start)) if start else None,
                )
            )
        return Receipts(present, tuple(result))
    except (ValueError, OverflowError, OSError) as exc:
        raise SchedulerOutputError("receipts", "invalid receipt listing") from exc
