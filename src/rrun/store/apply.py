# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Atomic store request dispatch and exact write replay."""

from dataclasses import dataclass
import fcntl
import json
import sqlite3
import uuid
from typing import Any, Callable, Mapping

from rrun.codes import LedgerError
from rrun.store import StoreConfig, _sqlite_is_busy
from rrun.store.handlers import LEASE_HANDLERS, READ_HANDLERS, WRITE_HANDLERS
from rrun.store.handlers.actors import resolve_actor
from rrun.store.handlers.replay import latest_window
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.queries import database_directory, next_commit_sequence
from rrun.store.protocol import (
    OPERATION_BY_NAME,
    bad_request,
    canonical_json,
    hello_result,
    protocol_mismatch,
    reply_error,
    validate_commit_sequence,
    validate_request,
)
from rrun.store.schema import PROTOCOL_VERSION, format_time


Handler = Callable[[Any, dict[str, Any]], dict[str, object]]
WriteCheck = Callable[[sqlite3.Connection], None]


@dataclass
class ApplyContext:
    """Values shared by one handler and its deterministic event recorder."""

    connection: sqlite3.Connection
    request: Mapping[str, Any]
    actor: Mapping[str, str]
    actor_id: int
    at: str
    replay_window: sqlite3.Row | None
    config: StoreConfig
    manifest_dir: Any
    store_id: str

    def __post_init__(self) -> None:
        self._event_ordinal = 0

    def event(
        self,
        *,
        kind: str,
        run_id: str | None = None,
        field: str | None = None,
        old: str | None = None,
        new: str | None = None,
        detail: dict[str, object] | None = None,
    ) -> str:
        """Insert an event whose UUID is stable for this request and ordinal."""
        self._event_ordinal += 1
        request_id = self.request["request_id"]
        event_id = str(uuid.uuid5(uuid.UUID(request_id), "event-{}".format(self._event_ordinal)))
        detail_json = None if not detail else canonical_json(detail)
        content = (
            request_id,
            run_id,
            self.at,
            self.actor_id,
            kind,
            field,
            old,
            new,
            detail_json,
        )
        have = self.connection.execute(
            "SELECT request_id, run_id, at, actor_id, kind, field, old_value, new_value, "
            "detail_json FROM events WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if have is not None:
            if tuple(have) != content:
                raise RuntimeError("event UUID {} already has different content".format(event_id))
            return event_id
        self.connection.execute(
            "INSERT INTO events "
            "(event_id, request_id, run_id, at, actor_id, kind, field, old_value, "
            "new_value, detail_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (event_id, *content),
        )
        return event_id


def _replay_window_error(window: sqlite3.Row | None) -> LedgerError:
    if window is not None:
        return LedgerError(
            "replay_window_closed",
            "the replay window is closed; this request was not stored",
        )
    return LedgerError("bad_request", "replay is only accepted while a replay window is open")


def _offer_sequence(connection: sqlite3.Connection, window: sqlite3.Row, sequence: int) -> int:
    highest = window["highest_offered_commit_seq"]
    if sequence > highest:
        connection.execute(
            "UPDATE replay_window SET highest_offered_commit_seq = ? WHERE replay_window_id = ?",
            (sequence, window["replay_window_id"]),
        )
        return sequence
    return highest


def _archived_refusal(connection: sqlite3.Connection, sequence: int, stamp: str | None) -> sqlite3.Row | None:
    return connection.execute(
        "SELECT w.opened_at, w.closed_at, w.close_reason FROM replay_window w "
        "WHERE w.actor_id IS NULL AND w.close_reason LIKE 'rrun:archived:window:%' "
        "AND (? IS NULL OR ? < w.opened_at) "
        "AND (? > w.highest_offered_commit_seq OR EXISTS (SELECT 1 FROM replay_window_skipped s "
        "WHERE s.replay_window_id = w.replay_window_id AND s.commit_seq = ?)) "
        "ORDER BY w.opened_at DESC LIMIT 1",
        (stamp, stamp, sequence, sequence),
    ).fetchone()


def _consume_archived_skips(connection: sqlite3.Connection, active: sqlite3.Row) -> None:
    while True:
        number = next_commit_sequence(connection)
        # Only explicit skips consume numbers. A later close or redo can reuse a number above the old high-water mark.
        skipped = connection.execute(
            "SELECT 1 FROM replay_window_skipped s JOIN replay_window w ON w.replay_window_id = s.replay_window_id "
            "WHERE w.actor_id IS NULL AND w.close_reason LIKE 'rrun:archived:window:%' AND s.commit_seq = ?",
            (number,),
        ).fetchone()
        if skipped is None:
            return
        connection.execute(
            "INSERT OR IGNORE INTO replay_window_skipped (replay_window_id, commit_seq) VALUES (?, ?)",
            (active["replay_window_id"], number),
        )
        connection.execute(
            "UPDATE replay_window SET highest_offered_commit_seq = MAX(highest_offered_commit_seq, ?) "
            "WHERE replay_window_id = ?",
            (number, active["replay_window_id"]),
        )


def _maintenance_error(request_id: str, message: str) -> dict[str, object]:
    return reply_error(request_id, LedgerError("maintenance", message))


def _apply_transaction(
    connection: sqlite3.Connection,
    validated: dict[str, Any],
    request_id: str,
    protocol: int,
    handler: Handler | None,
    effective_config: StoreConfig,
    manifest_dir: Any,
    store_id: str,
    received_at: str,
    before_write: WriteCheck | None,
) -> dict[str, object]:
    """Apply a validated write while its shared maintenance lock is held."""
    connection.execute("BEGIN IMMEDIATE")
    if before_write is not None:
        before_write(connection)
    operation = validated["op"]
    replay = validated.get("replay")
    window = latest_window(connection)
    active = window if window is not None and window["closed_at"] is None else None
    if (replay is not None or operation == "replay.offer") and active is None:
        connection.execute("ROLLBACK")
        return reply_error(request_id, _replay_window_error(window))

    if operation == "replay.offer":
        args = validated["args"]
        try:
            if replay is not None or set(args) != {"commit_seq"}:
                raise ValueError("replay.offer requires only a commit_seq argument")
            sequence = validate_commit_sequence(args["commit_seq"], "commit_seq")
        except ValueError as exc:
            connection.execute("ROLLBACK")
            return _bad_request_from_exception(request_id, exc)
        highest = _offer_sequence(connection, active, sequence)
        connection.execute("COMMIT")
        return {
            "protocol": PROTOCOL_VERSION,
            "request_id": request_id,
            "ok": True,
            "result": {"highest_offered_commit_seq": highest},
        }

    previous = _stored_reply(connection, request_id)
    if previous is not None:
        connection.execute("COMMIT")
        return previous

    if active is not None and replay is None and operation != "replay.close":
        connection.execute("ROLLBACK")
        return _maintenance_error(request_id, "the store is replaying restored writes")

    if replay is not None:
        offered = replay["commit_seq"]
        archived = _archived_refusal(connection, offered, replay.get("replay_window"))
        _offer_sequence(connection, active, offered)
        _consume_archived_skips(connection, active)
        if archived is not None:
            connection.execute("COMMIT")
            reason = json.loads(archived["close_reason"][len("rrun:archived:window:") :])
            return reply_error(
                request_id,
                LedgerError(
                    "replay_previously_skipped",
                    "an earlier replay window declared this write lost",
                    declaring_window={
                        "opened_at": archived["opened_at"],
                        "closed_at": archived["closed_at"],
                        "reason": reason,
                    },
                ),
            )
        next_commit_seq = next_commit_sequence(connection)
        if offered > next_commit_seq:
            connection.execute("COMMIT")
            error = LedgerError(
                "replay_out_of_order",
                "replay commit {} is waiting for commit {}".format(offered, next_commit_seq),
                offered=offered,
                next=next_commit_seq,
            )
            return reply_error(request_id, error)
        if offered < next_commit_seq:
            connection.execute("COMMIT")
            return bad_request(
                request_id,
                "replay commit sequence {} is already occupied; next is {}".format(offered, next_commit_seq),
                offered=offered,
                next=next_commit_seq,
            )

    observed_at = validated["observed_at"]
    connection.execute("SAVEPOINT request_effects")
    try:
        client_host_id = _register_client(connection, validated["client"], observed_at)
    except LedgerError as exc:
        connection.execute("ROLLBACK")
        return reply_error(request_id, exc)

    connection.execute("PRAGMA defer_foreign_keys = ON")
    saved_close_reply = None
    connection.execute("SAVEPOINT apply_handler")
    try:
        actor_id = resolve_actor(connection, validated["actor"], client_host_id)
        saved_close_reply = replay.get("reply") if replay is not None else None
        if saved_close_reply is not None:
            # A historical close describes a different window and has no window effects here.
            reply = dict(saved_close_reply)
            outcome = "applied" if reply["ok"] else "rejected"
            if outcome == "rejected":
                connection.execute("ROLLBACK TO apply_handler")
        else:
            assert handler is not None
            context = ApplyContext(
                connection=connection,
                request=validated,
                actor=validated["actor"],
                actor_id=actor_id,
                at=observed_at,
                replay_window=active,
                config=effective_config,
                manifest_dir=manifest_dir,
                store_id=store_id,
            )
            result = handler(context, validated["args"])
            if not isinstance(result, dict):
                raise TypeError("write handler must return an object")
            reply = {
                "protocol": PROTOCOL_VERSION,
                "request_id": request_id,
                "ok": True,
                "result": result,
            }
            outcome = "applied"
        connection.execute("RELEASE apply_handler")
        connection.execute("RELEASE request_effects")
    except LedgerError as exc:
        connection.execute("ROLLBACK TO apply_handler")
        connection.execute("RELEASE apply_handler")
        if exc.code in {"dependency_missing", "maintenance", "bad_request", "internal", "replay_window_changed"}:
            connection.execute("ROLLBACK TO request_effects")
            connection.execute("RELEASE request_effects")
            if replay is None:
                connection.execute("ROLLBACK")
            else:
                connection.execute("COMMIT")
            return reply_error(request_id, exc)
        connection.execute("RELEASE request_effects")
        reply = reply_error(request_id, exc)
        outcome = "rejected"
    except ValueError as exc:
        connection.execute("ROLLBACK TO apply_handler")
        connection.execute("RELEASE apply_handler")
        connection.execute("ROLLBACK TO request_effects")
        connection.execute("RELEASE request_effects")
        connection.execute("ROLLBACK")
        return _bad_request_from_exception(request_id, exc)

    commit_seq = next_commit_sequence(connection) if replay is None else replay["commit_seq"]
    reply["commit_seq"] = commit_seq
    if replay is None:
        reply["replay_window"] = None if window is None else window["opened_at"]
    elif "replay_window" in replay or saved_close_reply is None:
        reply["replay_window"] = replay.get("replay_window")
    connection.execute(
        "INSERT INTO requests "
        "(request_id, client_id, operation, protocol_version, received_at, "
        "client_observed_at, outcome, reply_json, commit_seq, replayed) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            request_id,
            validated["client"]["client_id"],
            validated["op"],
            protocol,
            received_at,
            observed_at,
            outcome,
            canonical_json(reply),
            commit_seq,
            int(replay is not None),
        ),
    )
    connection.execute("COMMIT")
    return reply


def _request_header(request: object) -> tuple[str | None, int | None, str | None]:
    """Read only the fields needed to route malformed and version-mismatch replies."""
    if not isinstance(request, dict):
        return None, None, "request must be an object"
    request_id = request.get("request_id")
    if not isinstance(request_id, str):
        return None, None, "request_id must be UUID text"
    try:
        parsed = uuid.UUID(request_id)
    except (ValueError, AttributeError):
        return None, None, "request_id must be UUID text"
    if str(parsed) != request_id:
        return None, None, "request_id must be a lowercase canonical UUID"
    protocol = request.get("protocol")
    if type(protocol) is not int:
        return request_id, None, "protocol must be an integer"
    return request_id, protocol, None


def _unexpected_reply(request_id: str, exc: BaseException) -> dict[str, object]:
    """Report SQLite contention or a stable internal error without filesystem details."""
    if isinstance(exc, sqlite3.OperationalError) and _sqlite_is_busy(exc):
        return reply_error(request_id, LedgerError("store_busy", "the store is busy"))
    error = LedgerError(
        "internal",
        "unexpected store failure ({})".format(type(exc).__name__),
        exception=type(exc).__name__,
    )
    return reply_error(request_id, error)


def _bad_request_from_exception(request_id: str, exc: BaseException) -> dict[str, object]:
    """Turn a handler's malformed-input exception into an unstored reply."""
    error = LedgerError("bad_request", "malformed request: {}".format(str(exc)))
    return reply_error(request_id, error)


def _register_client(
    connection: sqlite3.Connection,
    client: Mapping[str, Any],
    observed_at: str,
) -> str | None:
    """Record client liveness and retain a known host identity when available."""
    row = connection.execute("SELECT host_id FROM clients WHERE client_id = ?", (client["client_id"],)).fetchone()
    host_id = client["host_id"]
    if row is None:
        connection.execute(
            "INSERT INTO clients (client_id, host_id, first_seen_at, last_seen_at) VALUES (?, ?, ?, ?)",
            (client["client_id"], host_id, observed_at, observed_at),
        )
        return host_id
    known_host = row["host_id"]
    if known_host is not None and host_id is not None and known_host != host_id:
        raise LedgerError("client_host_mismatch", "client_id is already associated with another host identity")
    if known_host is None and host_id is not None:
        known_host = host_id
        connection.execute(
            "UPDATE clients SET host_id = ?, last_seen_at = MAX(last_seen_at, ?) WHERE client_id = ?",
            (known_host, observed_at, client["client_id"]),
        )
    else:
        connection.execute(
            "UPDATE clients SET last_seen_at = MAX(last_seen_at, ?) WHERE client_id = ?",
            (observed_at, client["client_id"]),
        )
    return known_host


def _stored_reply(connection: sqlite3.Connection, request_id: str) -> dict[str, object] | None:
    """Return a duplicate request's exact reply or its retained outcome."""
    row = connection.execute(
        "SELECT reply_json, outcome, commit_seq FROM requests WHERE request_id = ?",
        (request_id,),
    ).fetchone()
    if row is None:
        return None
    if row["reply_json"] is None:
        if row["outcome"] == "applied":
            return {
                "protocol": PROTOCOL_VERSION,
                "request_id": request_id,
                "ok": True,
                "commit_seq": row["commit_seq"],
                "result": {"reply_expired": True},
            }
        error = LedgerError(
            "request_reply_expired",
            "the request was rejected and its stored reply has expired",
            reply_expired=True,
        )
        reply = reply_error(request_id, error)
        reply["commit_seq"] = row["commit_seq"]
        return reply
    value = json.loads(row["reply_json"])
    if not isinstance(value, dict):
        raise RuntimeError("stored request reply is not an object")
    return value


def apply_request(
    connection: sqlite3.Connection,
    request: object,
    *,
    config: StoreConfig | None = None,
    manifest_dir: Any = None,
    store_id: str = "",
    before_write: WriteCheck | None = None,
) -> dict[str, object]:
    """Apply one write atomically, storing applied and merit-rejected replies."""
    request_id, protocol, header_error = _request_header(request)
    if header_error is not None:
        return bad_request(request_id, header_error)
    assert request_id is not None and protocol is not None
    if protocol != PROTOCOL_VERSION:
        return protocol_mismatch(request_id, protocol)
    try:
        validated = validate_request(request)
    except (TypeError, ValueError) as exc:
        return bad_request(request_id, str(exc))

    operation = OPERATION_BY_NAME.get(validated["op"])
    if operation is None:
        return bad_request(request_id, "unknown operation {!r}".format(validated["op"]))
    if operation.kind != "write":
        return bad_request(request_id, "operation {!r} is read-only".format(operation.name))
    handler = WRITE_HANDLERS.get(operation.name)
    if handler is None and operation.name != "replay.offer":
        return bad_request(request_id, "operation {!r} has no write handler".format(operation.name))
    effective_config = StoreConfig() if config is None else config
    if not isinstance(effective_config, StoreConfig):
        return bad_request(request_id, "invalid store configuration")

    received_at = format_time()
    lock = None
    try:
        directory = database_directory(connection)
        if directory is not None:
            try:
                lock = FileLock(maintenance_lock_path(directory), fcntl.LOCK_SH, nonblocking=True)
            except BlockingIOError:
                return _maintenance_error(request_id, "store maintenance is in progress")
            if install_marker_path(directory).exists():
                return _maintenance_error(request_id, "store installation needs to be resumed")
        return _apply_transaction(
            connection,
            validated,
            request_id,
            protocol,
            handler,
            effective_config,
            manifest_dir,
            store_id,
            received_at,
            before_write,
        )
    except LedgerError as exc:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        return reply_error(request_id, exc)
    except BaseException as exc:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        return _unexpected_reply(request_id, exc)
    finally:
        if lock is not None:
            lock.release()


def dispatch_request(
    connection: sqlite3.Connection,
    request: object,
    *,
    config: StoreConfig | None = None,
    manifest_dir: Any = None,
    store_id: str = "",
    before_write: WriteCheck | None = None,
) -> dict[str, object]:
    """Dispatch a read or write request using the frozen protocol envelope."""
    request_id, protocol, header_error = _request_header(request)
    if header_error is not None:
        return bad_request(request_id, header_error)
    assert request_id is not None and protocol is not None
    if protocol != PROTOCOL_VERSION:
        return protocol_mismatch(request_id, protocol)
    try:
        validated = validate_request(request)
    except (TypeError, ValueError) as exc:
        return bad_request(request_id, str(exc))
    operation = OPERATION_BY_NAME.get(validated["op"])
    if operation is None:
        return bad_request(request_id, "unknown operation {!r}".format(validated["op"]))
    if operation.kind == "write":
        return apply_request(
            connection,
            validated,
            config=config,
            manifest_dir=manifest_dir,
            store_id=store_id,
            before_write=before_write,
        )

    if operation.kind == "lease":
        if validated.get("replay") is not None:
            return bad_request(request_id, "leases cannot be replayed")
        lock = None
        try:
            directory = database_directory(connection)
            if directory is not None:
                try:
                    lock = FileLock(maintenance_lock_path(directory), fcntl.LOCK_SH, nonblocking=True)
                except BlockingIOError:
                    return _maintenance_error(request_id, "store maintenance is in progress")
                if install_marker_path(directory).exists():
                    return _maintenance_error(request_id, "store installation needs to be resumed")
            connection.execute("BEGIN IMMEDIATE")
            if before_write is not None:
                before_write(connection)
            if (window := latest_window(connection)) is not None and window["closed_at"] is None:
                connection.execute("ROLLBACK")
                return _maintenance_error(request_id, "the store is replaying restored writes")
            context = type("LeaseContext", (), {"connection": connection})()
            result = LEASE_HANDLERS[operation.name](context, validated["args"])
            connection.execute("COMMIT")
            return {"protocol": PROTOCOL_VERSION, "request_id": request_id, "ok": True, "result": result}
        except LedgerError as exc:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            return reply_error(request_id, exc)
        except ValueError as exc:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            return _bad_request_from_exception(request_id, exc)
        except BaseException as exc:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            return _unexpected_reply(request_id, exc)
        finally:
            if lock is not None:
                lock.release()

    handler = READ_HANDLERS.get(operation.name)
    try:
        if operation.name == "store.hello":
            if validated["args"]:
                raise ValueError("store.hello accepts no arguments")
            result = hello_result(store_id)
        elif handler is not None:
            context = type(
                "ReadContext",
                (),
                {
                    "connection": connection,
                    "config": StoreConfig() if config is None else config,
                    "store_id": store_id,
                },
            )()
            result = handler(context, validated["args"])
        else:
            raise RuntimeError("operation has no read handler")
        return {
            "protocol": PROTOCOL_VERSION,
            "request_id": request_id,
            "ok": True,
            "result": result,
        }
    except LedgerError as exc:
        return reply_error(request_id, exc)
    except ValueError as exc:
        return _bad_request_from_exception(request_id, exc)
    except BaseException as exc:
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        return _unexpected_reply(request_id, exc)
