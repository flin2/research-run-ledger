# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Client orchestration for write spooling, direct registration and reads."""

from contextlib import contextmanager, nullcontext
from copy import deepcopy
from functools import wraps
import base64
import os
from pathlib import Path
import tempfile
from typing import TYPE_CHECKING, Any, Mapping
import uuid

from rrun.codes import LedgerError, lookup
from rrun.client._files import atomic_json, ensure_directory, fsync_directory, read_json_object
from rrun.client.journal import Journal
from rrun.client.machine import client_identity, host_identity
from rrun.client.spool import FlushReport, Spool, spool_name
from rrun.client.transport import Unreachable
from rrun.store.protocol import PROTOCOL_VERSION
from rrun.store.schema import format_time

if TYPE_CHECKING:
    from rrun.sites.config import ResolvedLedger


def _error_reply(rid: str, code: str, message: str, **details: object) -> dict[str, object]:
    record = lookup(code)
    return {
        "protocol": PROTOCOL_VERSION,
        "request_id": rid,
        "ok": False,
        "error": {
            "code": record.name,
            "message": message,
            "retry": record.retry,
            "fix": record.fix,
            "details": details,
        },
    }


def _raise_reply_error(reply: Mapping[str, Any]) -> None:
    error = reply.get("error")
    if not isinstance(error, Mapping):
        raise LedgerError("internal", "store returned an error reply without an error object")
    code = error.get("code")
    if not isinstance(code, str):
        raise LedgerError("internal", "store returned an error without a code")
    try:
        lookup(code)
    except KeyError:
        raise LedgerError(
            "internal",
            "store returned an unregistered error code {!r}".format(code),
            store_code=code,
        ) from None
    details = error.get("details")
    if not isinstance(details, Mapping):
        details = {}
    fix = error.get("fix") if code in {"sqlite_too_old", "store_too_old", "maintenance", "ledger_diverged"} else None
    raise LedgerError(code, str(error.get("message", code)), fix=fix if isinstance(fix, str) else None, **dict(details))


def _atomic_bytes(path: Path, value: bytes) -> None:
    descriptor, temporary_name = tempfile.mkstemp(prefix=".tmp-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(value)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        fsync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _saved_registration(directory: Path, request_id: str) -> tuple[Path, dict[str, Any]]:
    if str(uuid.UUID(request_id)) != request_id:
        raise ValueError("request ID must be lowercase canonical UUID text")
    for path in directory.glob("*-{}.json".format(request_id)):
        try:
            request = read_json_object(path)
        except FileNotFoundError:
            continue
        if request.get("request_id") != request_id:
            raise LedgerError("internal", "saved registration envelope has a different request ID")
        return path, request
    raise LedgerError(
        "bad_request",
        "no saved registration envelope for request {}".format(request_id),
        request_id=request_id,
    )


def _locked_write(method):
    @wraps(method)
    def call(client, *args, **kwargs):
        with client.write_lock():
            return method(client, *args, **kwargs)

    return call


class Client:
    """Durable client for one state directory, store transport and actor identity."""

    def __init__(
        self,
        state_dir: str | os.PathLike[str],
        transport: Any,
        actor: Mapping[str, str],
        *,
        ledger: "ResolvedLedger | None" = None,
    ):
        if not isinstance(actor, Mapping):
            raise TypeError("actor must be a mapping")
        self.state_dir = Path(state_dir)
        ensure_directory(self.state_dir)
        self.transport = transport
        self.ledger = ledger
        self.actor = dict(actor)
        self.host_id = host_identity()
        self.client_id = client_identity(self.state_dir, self.host_id)
        handover = getattr(self.transport, "handover", None)
        with handover.locked() if handover is not None else nullcontext():
            self.spool = Spool(self.state_dir)
            self.journal = Journal(self.state_dir)
        self._operations: dict[str, int] | None = None
        self._hello_versions: dict[str, object] = {}
        self._manifest_uploading = False

    @contextmanager
    def write_lock(self):
        """Keep local journal and pending writes together during a divergence repair."""
        handover = getattr(self.transport, "handover", None)
        with handover.locked() if handover is not None else nullcontext():
            if handover is not None:
                handover.require_repair_complete()
            yield

    def _request(self, op: str, args: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "protocol": PROTOCOL_VERSION,
            "request_id": str(uuid.uuid4()),
            "op": op,
            "client": {"client_id": self.client_id, "host_id": self.host_id},
            "actor": deepcopy(self.actor),
            "observed_at": format_time(),
            "args": deepcopy(dict(args)),
        }

    def _hello(self) -> dict[str, int]:
        request = self._request("store.hello", {})
        reply = self.transport.send(request)
        if not reply.get("ok"):
            _raise_reply_error(reply)
        if reply.get("protocol") != PROTOCOL_VERSION:
            store_protocol = reply.get("protocol")
            raise LedgerError(
                "protocol_mismatch",
                "client protocol {} does not match store protocol {}".format(PROTOCOL_VERSION, store_protocol),
                client_protocol=PROTOCOL_VERSION,
                store_protocol=store_protocol,
            )
        result = reply.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("operations"), list):
            raise LedgerError("internal", "store.hello returned an invalid operations list")
        operations = {}
        for entry in result["operations"]:
            if (
                not isinstance(entry, dict)
                or not isinstance(entry.get("name"), str)
                or type(entry.get("version")) is not int
            ):
                raise LedgerError("internal", "store.hello returned a malformed operation")
            operations[entry["name"]] = entry["version"]
        self._hello_versions = {
            "protocol": result.get("protocol"),
            "schema_version": result.get("schema_version"),
        }
        self._operations = operations
        return operations

    def _ensure_operation(self, op: str) -> None:
        operations = self._operations
        if operations is None:
            operations = self._hello()
        if op not in operations:
            versions = ", ".join("{}@{}".format(name, version) for name, version in sorted(operations.items()))
            raise LedgerError(
                "store_operation_unknown",
                "store does not advertise operation {!r} (protocol {}; schema {}; operations: {})".format(
                    op,
                    self._hello_versions.get("protocol"),
                    self._hello_versions.get("schema_version"),
                    versions or "none",
                ),
                operation=op,
                protocol=self._hello_versions.get("protocol"),
                schema_version=self._hello_versions.get("schema_version"),
                operations=operations,
            )

    def require_operation_version(self, op: str, minimum: int, *, upgrade_target: str) -> None:
        """Check a capability before starting work that depends on it."""
        try:
            operations = self._operations if self._operations is not None else self._hello()
        except Unreachable as exc:
            raise LedgerError(
                "store_unreachable",
                "could not reach the store for operation 'store.hello' ({})".format(exc.message),
                operation="store.hello",
            ) from exc
        if operations.get(op, 0) < minimum:
            raise LedgerError(
                "store_too_old",
                f"store does not advertise {op} version {minimum} or newer",
                fix=f"upgrade rrun on {upgrade_target}",
                operation=op,
                required_version=minimum,
                store_version=operations.get(op),
            )

    @_locked_write
    def flush(self) -> FlushReport:
        """Flush pending requests after checking each one against store capabilities."""
        report = self.spool.flush(self.transport, self.journal, self._before_send)
        if not self._manifest_uploading and not report.stopped and not report.remaining:
            from rrun.client.manifest_release import release_retained

            release_retained(self)
        return report

    def _before_send(self, request: dict[str, Any]) -> None:
        operation = request.get("op")
        if not isinstance(operation, str):
            raise LedgerError("bad_request", "spooled request has no operation name")
        self._ensure_operation(operation)

    @_locked_write
    def write(self, op: str, args: Mapping[str, Any]) -> dict[str, Any]:
        """Spool one write, flush in order, and return its reply or incomplete outcome."""
        if op == "observe.lock":
            raise ValueError("lease operations must use Client.lease")
        if op in {"replay.close", "transfer.request", "transfer.attempt", "transfer.final", "transfer.takeover"}:
            return self.register(op, args)
        request = self._request(op, args)
        name = self.spool.put(request)
        report = self.flush()
        request_id = request["request_id"]
        result = report.results.get(request_id)
        if result is None and not (self.spool.dir / name).exists():
            for directory in (self.journal.dir, self.spool.rejected_dir):
                try:
                    reply = read_json_object(directory / name)["reply"]
                except FileNotFoundError:
                    continue
                result = (self._reply_disposition(reply), reply)
                break
        if result is None:
            reason = report.stopped_code or "unacknowledged"
            reason_message = report.stopped or "no acknowledgement received"
        else:
            disposition, reply = result
            error = reply.get("error")
            if not isinstance(error, Mapping):
                error = {}
            if disposition in {"applied", "rejected", "bad_request"}:
                if error.get("code") == "store_operation_unknown":
                    _raise_reply_error(reply)
                return reply
            reason = error.get("code") or disposition
            reason_message = error.get("message") or disposition

        if reason in {
            "sqlite_too_old",
            "store_too_old",
            "ledger_missing",
            "ledger_mismatch",
            "ledger_diverged",
            "ledger_conflict",
        }:
            return {"protocol": PROTOCOL_VERSION, "request_id": request_id, "ok": False, "error": report.stopped_error}
        return _error_reply(
            request_id,
            "write_spooled",
            "write request {} was durably spooled. The next rrun command flushes it, and "
            "rrun repair spool lists it".format(request_id),
            request_id=request_id,
            spool_file=name,
            reason=reason,
            reason_message=reason_message,
        )

    @_locked_write
    def register(self, op: str, args: Mapping[str, Any], *, request_id: str | None = None) -> dict[str, Any]:
        """Send a non-spooled write, saving its envelope until the reply is journaled.

        An explicit request ID resumes the saved envelope with its original operation and arguments.
        """
        if op == "observe.lock":
            raise ValueError("lease operations must use Client.lease")
        directory = self.state_dir / "register"
        if request_id is None:
            request = self._request(op, args)
            path = directory / spool_name(request["request_id"])
        else:
            path, request = _saved_registration(directory, request_id)
        try:
            self._ensure_operation(request["op"])
        except Unreachable:
            pass
        if request_id is None:
            ensure_directory(directory)
            atomic_json(path, request, replace=False)
        try:
            try:
                reply = self.transport.send(request)
            except Unreachable:
                reply = self.transport.send(request)
        except Unreachable as exc:
            raise LedgerError(
                "store_unreachable",
                "store did not acknowledge request {}; retry using the same request ID: {}".format(
                    request["request_id"], exc.message
                ),
                request_id=request["request_id"],
            ) from exc

        result = self._reply_disposition(reply)
        if result in {"applied", "rejected"}:
            from rrun.common.checkpoints import checkpoint

            checkpoint("client.acknowledged")
            self.journal.record(path.name, request, reply)
            path.unlink(missing_ok=True)
            fsync_directory(directory)
        elif request["op"] == "project.register":
            error = reply.get("error")
            details = (
                error.get("details") if isinstance(error, Mapping) and error.get("code") == "project_bound" else None
            )
            if isinstance(details, Mapping) and details.get("previously_committed") is False:
                path.unlink(missing_ok=True)
                fsync_directory(directory)
        if request["op"] == "replay.close" and reply.get("ok") is True:
            self.flush()
        return reply

    @_locked_write
    def close_replay(self, reason: str, *, request_id: str | None = None) -> dict[str, Any]:
        """Close replay directly, then flush pending writes after acknowledgement."""
        if request_id is not None:
            return self.register("replay.close", {}, request_id=request_id)

        op = "replay.status"
        request = self._request(op, {})
        try:
            reply = self.transport.send(request)
        except Unreachable as exc:
            raise LedgerError(
                "store_unreachable",
                "could not reach the store for operation {!r} ({})".format(op, exc.message),
                operation=op,
            ) from exc
        if not reply.get("ok"):
            _raise_reply_error(reply)
        status = reply.get("result")
        if not isinstance(status, dict) or type(status.get("open")) is not bool:
            raise LedgerError("internal", "replay.status returned an invalid result")
        if not status["open"]:
            raise LedgerError("replay_window_changed", "there is no open replay window to close")
        opened_at = status.get("opened_at")
        if not isinstance(opened_at, str) or not opened_at:
            raise LedgerError("internal", "replay.status returned an invalid opening time")
        return self.register("replay.close", {"reason": reason, "window_opened_at": opened_at})

    @staticmethod
    def _reply_disposition(reply: dict[str, Any]) -> str:
        from rrun.client.spool import disposition

        return disposition(reply)

    def lease(self, op: str, args: Mapping[str, Any]) -> dict[str, Any]:
        """Send an ephemeral lease request without spooling or journaling it."""
        if op != "observe.lock":
            raise ValueError("unknown lease operation")
        try:
            return self.transport.send(self._request(op, args))
        except Unreachable as exc:
            raise LedgerError(
                "store_unreachable", "could not reach the store for lease ({})".format(exc.message)
            ) from exc

    def query(self, op: str, args: Mapping[str, Any]) -> dict[str, Any]:
        """Attempt a spool flush, then issue a read even when the flush could not connect."""
        self.flush()
        request = self._request(op, args)
        try:
            return self.transport.send(request)
        except Unreachable as exc:
            raise LedgerError(
                "store_unreachable",
                "could not reach the store for operation {!r} ({})".format(op, exc.message),
                operation=op,
            ) from exc

    @_locked_write
    def upload_manifest(self, manifest_bytes: bytes, role: str = "seal") -> dict[str, Any]:
        """Retain canonical compressed manifest bytes before sending ``manifest.put``."""
        from rrun.store.manifests import validate_compressed_manifest

        _entries, canonical, digest, file_count, byte_total = validate_compressed_manifest(manifest_bytes)
        from rrun.client.manifest_release import manifest_lock, release_retained, state_identity

        with manifest_lock(self.state_dir):
            directory = self.state_dir / "manifests" / digest[:2]
            ensure_directory(directory)
            retained = directory / (digest + ".jsonl.gz")
            if retained.exists():
                if retained.read_bytes() != canonical:
                    raise LedgerError(
                        "internal", "retained manifest {} has different content".format(digest), digest=digest
                    )
            else:
                _atomic_bytes(retained, canonical)
            self._manifest_uploading = True
            try:
                reply = self.write(
                    "manifest.put",
                    {
                        "digest": digest,
                        "file_count": file_count,
                        "byte_total": byte_total,
                        "role": role,
                        "manifest_b64": base64.b64encode(canonical).decode("ascii"),
                        "state_id": state_identity(self.state_dir),
                    },
                )
            finally:
                self._manifest_uploading = False
        if reply.get("ok"):
            release_retained(self)
        return reply
