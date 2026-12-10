# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Durable ordered write spool and exclusive flush coordination."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import re
import time
from typing import Any, Callable, TYPE_CHECKING
import uuid

from rrun.codes import LedgerError
from rrun.client._files import atomic_json, ensure_directory, fsync_directory, read_json_object
from rrun.client.transport import Unreachable
from rrun.store.protocol import reply_error

if TYPE_CHECKING:
    from rrun.client.journal import Journal


_NAME_RE = re.compile(
    r"^\d{8}T\d{6}\.\d{6}Z-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
    r"[0-9a-f]{4}-[0-9a-f]{12}\.json$"
)


def spool_name(request_id: str, now: datetime | None = None) -> str:
    """Return the frozen UTC spool and journal filename for a request ID."""
    parsed = uuid.UUID(request_id)
    if str(parsed) != request_id:
        raise ValueError("request ID must be lowercase canonical UUID text")
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%S.%fZ")
    return "{}-{}.json".format(stamp, request_id)


def disposition(reply: dict[str, Any]) -> str:
    """Classify a store reply for safe spool removal or retention."""
    commit_seq = reply.get("commit_seq")
    if type(commit_seq) is int and commit_seq > 0:
        return "applied" if reply.get("ok") is True else "rejected"
    error = reply.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    if code in {"bad_request", "store_operation_unknown"}:
        return "bad_request"
    if code == "dependency_missing":
        return "held"
    if code in {"maintenance", "store_busy"}:
        return "retry"
    if code == "protocol_mismatch":
        return "stop"
    if code == "internal" or reply.get("ok") is True:
        return "internal"
    return "stop"


@dataclass
class FlushReport:
    """Summary of one locked flush attempt."""

    results: dict[str, tuple[str, dict[str, Any]]] = field(default_factory=dict)
    stopped: str | None = None
    stopped_code: str | None = None
    stopped_error: dict[str, Any] | None = None
    remaining: int = 0
    rejected: list[str] = field(default_factory=list)


class Spool:
    """Write requests durably and send them in filename order under a process lock."""

    def __init__(self, state_dir: str | os.PathLike[str], lock_timeout: float = 5.0) -> None:
        self.state_dir = Path(state_dir)
        self.dir = self.state_dir / "spool"
        self.rejected_dir = self.dir / "rejected"
        self.lock_path = self.dir / ".lock"
        self.lock_timeout = lock_timeout
        ensure_directory(self.rejected_dir)

    def pending(self) -> list[str]:
        """List pending write filenames in send order."""
        return sorted(path.name for path in self.dir.iterdir() if path.is_file() and _NAME_RE.fullmatch(path.name))

    def read(self, name: str) -> dict[str, Any]:
        """Read one pending request by its validated filename."""
        if _NAME_RE.fullmatch(name) is None:
            raise ValueError("invalid spool filename")
        return read_json_object(self.dir / name)

    def put(self, request: dict[str, Any]) -> str:
        """Durably add one request before returning its spool filename."""
        request_id = request.get("request_id")
        if not isinstance(request_id, str):
            raise ValueError("spooled request must have a request ID")

        def checkpoint_spooled() -> None:
            from rrun.common.checkpoints import checkpoint

            checkpoint("client.spooled")

        for name in self.pending():
            if name.endswith("-{}.json".format(request_id)):
                if self.read(name) != request:
                    raise ValueError("request ID already has different spooled content")
                checkpoint_spooled()
                return name
        name = spool_name(request_id)
        destination = self.dir / name
        atomic_json(destination, request)
        checkpoint_spooled()
        return name

    def resolve(self, name: str, reason: str, actor: dict[str, str]) -> dict[str, Any]:
        """Move a pending or rejected request out of the send queue under its lock."""
        from rrun.store.schema import format_time

        if not reason.strip():
            raise LedgerError("bad_request", "a nonempty reason is required")
        if _NAME_RE.fullmatch(name) is None:
            raise LedgerError("spool_entry_not_found", "no spool entry named {!r}".format(name))
        descriptor = self._lock()
        if descriptor is None:
            raise LedgerError("busy", "another spool flush is still running")
        try:
            source = next((path for path in (self.dir / name, self.rejected_dir / name) if path.is_file()), None)
            if source is None:
                raise LedgerError("spool_entry_not_found", "no spool entry named {!r}".format(name))
            value = read_json_object(source)
            request = value.get("request", value)
            resolved = {"request": request, "reason": reason, "actor": actor, "resolved_at": format_time()}
            destination = self.dir / "resolved"
            ensure_directory(destination)
            try:
                atomic_json(destination / name, resolved, replace=False)
            except FileExistsError:
                resolved = read_json_object(destination / name)
                if resolved.get("request") != request:
                    raise
                fsync_directory(destination)
            source.unlink()
            fsync_directory(source.parent)
            return resolved
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)

    def _lock(self) -> int | None:
        descriptor = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        deadline = time.monotonic() + self.lock_timeout
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return descriptor
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    os.close(descriptor)
                    return None
                time.sleep(min(0.025, max(0.0, deadline - time.monotonic())))

    def flush(
        self,
        transport: Any,
        journal: "Journal",
        before_send: Callable[[dict[str, Any]], None] | None = None,
    ) -> FlushReport:
        """Flush under a bounded exclusive lock, retaining every non-acknowledged write."""
        descriptor = self._lock()
        if descriptor is None:
            return FlushReport(
                stopped="another spool flush is still running",
                stopped_code="busy",
                remaining=len(self.pending()),
            )
        try:
            return self._flush_locked(transport, journal, before_send)
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)

    def _flush_locked(
        self,
        transport: Any,
        journal: "Journal",
        before_send: Callable[[dict[str, Any]], None] | None,
    ) -> FlushReport:
        report = FlushReport()
        for name in self.pending():
            path = self.dir / name
            if (self.dir / "resolved" / name).is_file():
                path.unlink()
                fsync_directory(self.dir)
                continue
            try:
                request = self.read(name)
            except (OSError, ValueError) as exc:
                report.stopped = "cannot read spooled request {}: {}".format(name, exc)
                report.stopped_code = "internal"
                break
            request_id = request.get("request_id")
            if not isinstance(request_id, str):
                report.stopped = "spooled request {} has no request ID".format(name)
                report.stopped_code = "internal"
                break
            try:
                if before_send is not None:
                    before_send(request)
                reply = transport.send(request)
            except Unreachable as exc:
                report.stopped = exc.message
                report.stopped_code = "store_unreachable"
                break
            except LedgerError as exc:
                reply = reply_error(request_id, exc)
                if exc.code != "store_operation_unknown":
                    report.stopped = exc.message
                    report.stopped_code = exc.code
                    report.stopped_error = reply["error"]
                    break

            result = disposition(reply)
            report.results[request_id] = (result, reply)
            error = reply.get("error")
            error_code = error.get("code") if isinstance(error, dict) else None
            if result in {"stop", "retry", "internal"}:
                report.stopped = error.get("message", result) if isinstance(error, dict) else result
                report.stopped_code = error_code or result
                report.stopped_error = error if isinstance(error, dict) else None
                break
            if result == "held":
                continue

            if result in {"applied", "rejected"}:
                from rrun.common.checkpoints import checkpoint

                checkpoint("client.acknowledged")
                journal.record(name, request, reply)

            if result in {"rejected", "bad_request"}:
                rejected = self.rejected_dir / name
                atomic_json(rejected, {"request": request, "reply": reply})
                report.rejected.append(name)

            path.unlink()
            fsync_directory(self.dir)

        report.remaining = len(self.pending())
        return report
