# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Versioned request and reply shapes for the store protocol."""

from dataclasses import dataclass
import json
import re
import uuid
from typing import Any, Mapping

from rrun.codes import LedgerError
from rrun.store.schema import PROTOCOL_VERSION, SCHEMA_VERSION, parse_time


@dataclass(frozen=True)
class Operation:
    """One operation advertised by ``store.hello``."""

    name: str
    kind: str
    version: int


OPERATIONS = (
    Operation("store.hello", "read", 1),
    Operation("transfer.open", "read", 1),
    Operation("notify.pending", "read", 1),
    Operation("run.resolve", "read", 1),
    Operation("run.submission", "read", 1),
    Operation("runs.list", "read", 1),
    Operation("run.show", "read", 1),
    Operation("run.report", "read", 1),
    Operation("run.jobs", "read", 1),
    Operation("run.events", "read", 1),
    Operation("events.since", "read", 1),
    Operation("run.manifest", "read", 1),
    Operation("runs.summary", "read", 1),
    Operation("observe.last", "read", 1),
    Operation("observe.jobs", "read", 1),
    Operation("reconcile.runs", "read", 1),
    Operation("reconcile.receipt_status", "read", 1),
    Operation("clean.context", "read", 1),
    Operation("clean.check", "read", 1),
    Operation("store.stats", "read", 1),
    Operation("project.get", "read", 1),
    Operation("kinds.effective", "read", 1),
    Operation("replay.status", "read", 1),
    Operation("manifest.release_check", "read", 1),
    Operation("observe.lock", "lease", 1),
    Operation("transfer.request", "write", 1),
    Operation("transfer.attempt", "write", 1),
    Operation("transfer.final", "write", 1),
    Operation("transfer.takeover", "write", 1),
    Operation("notify.claim", "write", 1),
    Operation("notify.record", "write", 1),
    Operation("observe.apply", "write", 1),
    Operation("project.register", "write", 1),
    Operation("manifest.put", "write", 1),
    Operation("manifest.release", "write", 1),
    Operation("seal.record", "write", 1),
    Operation("retrieval.record", "write", 1),
    Operation("reconcile.seal", "write", 1),
    Operation("reconcile.seal_job", "write", 1),
    Operation("reconcile.cleanup", "write", 1),
    Operation("clean.begin", "write", 1),
    Operation("clean.verify", "write", 1),
    Operation("clean.finish", "write", 1),
    Operation("replay.close", "write", 1),
    Operation("replay.offer", "write", 1),
    Operation("run.takeover", "write", 1),
    Operation("run.require_owner", "write", 1),
    Operation("run.note", "write", 1),
    Operation("run.pin", "write", 1),
    Operation("run.unpin", "write", 1),
    Operation("run.abandon", "write", 1),
    Operation("run.not_needed", "write", 1),
    Operation("run.cancel", "write", 1),
    Operation("run.alter", "write", 1),
    Operation("run.register", "write", 2),
    Operation("run.staged", "write", 1),
    Operation("run.placed", "write", 1),
    Operation("run.rundir", "write", 1),
    Operation("run.submitted", "write", 1),
    Operation("run.submit_unknown", "write", 1),
    Operation("resubmit.register", "write", 1),
    Operation("resubmit.record", "write", 1),
)
OPERATION_BY_NAME = {operation.name: operation for operation in OPERATIONS}
ACTOR_KINDS = frozenset({"person", "agent", "script", "system"})


def operation_list() -> list[dict[str, object]]:
    """Return operation names, kinds, and per-operation versions in stable order."""
    return [{"name": operation.name, "kind": operation.kind, "version": operation.version} for operation in OPERATIONS]


def validate_request(request: object) -> dict[str, Any]:
    """Validate and return a protocol request, raising ``ValueError`` if malformed."""
    if not isinstance(request, dict):
        raise ValueError("request must be an object")
    allowed = {"protocol", "request_id", "op", "client", "actor", "observed_at", "args", "replay"}
    if set(request) - allowed:
        raise ValueError("request has unknown fields")
    if type(request.get("protocol")) is not int:
        raise ValueError("protocol must be an integer")
    request_id = request.get("request_id")
    if not isinstance(request_id, str):
        raise ValueError("request_id must be UUID text")
    try:
        parsed_id = uuid.UUID(request_id)
    except (ValueError, AttributeError) as exc:
        raise ValueError("request_id must be UUID text") from exc
    if str(parsed_id) != request_id:
        raise ValueError("request_id must be a lowercase canonical UUID")
    operation = request.get("op")
    if not isinstance(operation, str) or not operation:
        raise ValueError("op must be a nonempty string")
    client = request.get("client")
    if not isinstance(client, dict) or set(client) != {"client_id", "host_id"}:
        raise ValueError("client must contain client_id and host_id")
    client_id = client["client_id"]
    if not isinstance(client_id, str) or not client_id or "\x00" in client_id:
        raise ValueError("client.client_id must be nonempty text")
    host_id = client["host_id"]
    if host_id is not None and (not isinstance(host_id, str) or not host_id or "\x00" in host_id):
        raise ValueError("client.host_id must be nonempty text or null")
    actor = request.get("actor")
    if not isinstance(actor, dict):
        raise ValueError("actor must be an object")
    allowed_actor = {"kind", "user", "host", "tool", "session", "model"}
    if set(actor) - allowed_actor:
        raise ValueError("actor has unknown fields")
    for name, value in actor.items():
        if not isinstance(value, str) or not value or "\x00" in value:
            raise ValueError("actor.{} must be nonempty text".format(name))
    if "kind" in actor and actor["kind"] not in ACTOR_KINDS:
        raise ValueError("actor.kind is not a supported actor kind")
    if "host" in actor and actor["host"] != client["host_id"]:
        raise ValueError("actor.host must match client.host_id")
    observed_at = request.get("observed_at")
    try:
        parse_time(observed_at)
    except (TypeError, ValueError) as exc:
        raise ValueError("observed_at must be canonical UTC time text") from exc
    if not isinstance(request.get("args"), dict):
        raise ValueError("args must be an object")
    replay = request.get("replay")
    if replay is not None:
        fields = (
            {"commit_seq", "reply", "replay_window"} if operation == "replay.close" else {"commit_seq", "replay_window"}
        )
        if not isinstance(replay, dict) or set(replay) - fields:
            raise ValueError("replay has unknown fields or is not an object")
        sequence = validate_commit_sequence(replay.get("commit_seq"), "replay.commit_seq")
        if replay.get("replay_window") is not None:
            try:
                parse_time(replay["replay_window"])
            except (TypeError, ValueError) as exc:
                raise ValueError("invalid replay window stamp") from exc
        if "reply" in replay:
            reply = replay["reply"]
            if not isinstance(reply, dict) or type(reply.get("ok")) is not bool:
                raise ValueError("replay.reply must be the original close acknowledgement")
            payload = "result" if reply["ok"] else "error"
            if (
                set(reply) - {"replay_window"} != {"protocol", "request_id", "ok", payload, "commit_seq"}
                or reply["protocol"] != request["protocol"]
                or reply["request_id"] != request_id
                or type(reply["commit_seq"]) is not int
                or reply["commit_seq"] != sequence
                or not isinstance(reply[payload], dict)
            ):
                raise ValueError("replay.reply must match the close request and commit sequence")
            if reply.get("replay_window") is not None:
                try:
                    parse_time(reply["replay_window"])
                except (TypeError, ValueError) as exc:
                    raise ValueError("invalid close reply window stamp") from exc
    return request


def validate_commit_sequence(value: object, field: str) -> int:
    """Validate a positive commit number in SQLite's integer range."""
    if type(value) is not int or not 1 <= value <= 2**63 - 1:
        raise ValueError("{} must be a positive integer".format(field))
    return value


def canonical_json(value: object) -> str:
    """Serialize JSON values deterministically for stored replies and event details."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def error_object(error: LedgerError) -> dict[str, object]:
    """Return the frozen error object used by store replies."""
    details = error.details
    if not isinstance(details, Mapping):
        details = {"value": details}
    return {
        "code": error.code,
        "message": error.message,
        "retry": error.retry,
        "fix": error.fix,
        "details": dict(details),
    }


def reply_error(request_id: str | None, error: LedgerError) -> dict[str, object]:
    """Create a protocol-versioned error reply without a commit sequence."""
    return {
        "protocol": PROTOCOL_VERSION,
        "request_id": request_id,
        "ok": False,
        "error": error_object(error),
    }


def bad_request(request_id: str | None, message: str, **details: object) -> dict[str, object]:
    """Create an unstored malformed-request reply."""
    return reply_error(request_id, LedgerError("bad_request", message, **details))


def protocol_mismatch(request_id: str, found: int) -> dict[str, object]:
    """Create the unstored response used when protocol versions differ."""
    error = LedgerError(
        "protocol_mismatch",
        "request protocol {} does not match store protocol {}".format(found, PROTOCOL_VERSION),
        request_protocol=found,
        store_protocol=PROTOCOL_VERSION,
    )
    return reply_error(request_id, error)


def hello_result(store_id: str) -> dict[str, object]:
    """Build the capabilities payload returned by ``store.hello``."""
    return {
        "protocol": PROTOCOL_VERSION,
        "schema_version": SCHEMA_VERSION,
        "store_id": store_id,
        "operations": operation_list(),
    }


def validate_digest(value: object) -> str:
    """Validate a lowercase SHA-256 manifest digest."""
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError("digest must be 64 lowercase hexadecimal characters")
    return value


def validate_hex_id(value: object, name: str) -> str:
    """Validate the project's fixed-width random identifiers."""
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{32}", value) is None:
        raise ValueError("{} must be 32 lowercase hexadecimal characters".format(name))
    return value
