# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""SQLite-backed store and its effective kind configuration."""

from dataclasses import dataclass, field
import fcntl
from pathlib import Path
import secrets
import sqlite3
from types import MappingProxyType
from typing import TYPE_CHECKING, Mapping

from rrun.codes import LedgerError
from rrun.model.ids import is_store_id
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.protocol import OPERATION_BY_NAME, reply_error
from rrun.store.schema import (
    BUSY_TIMEOUT_MS,
    PROTOCOL_VERSION,
    SCHEMA_VERSION,
    create_schema,
    format_time,
    user_tables,
)


if TYPE_CHECKING:
    from rrun.store.apply import WriteCheck


def _sqlite_is_busy(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    if code is not None:
        return (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    return str(exc).lower() in ("database is locked", "database is busy", "busy")


def require_ledger_database(path: Path, expected_store_id: str | None) -> None:
    """Refuse a missing database before taking a lock that may create files."""
    if not path.is_file():
        expected = f" (expected {expected_store_id})" if expected_store_id is not None else ""
        raise LedgerError("ledger_missing", f"ledger database {path} is missing{expected}")


def check_store_identity(connection: sqlite3.Connection, expected_store_id: str) -> None:
    """Check the ID of the database on this connection before using it."""
    try:
        row = connection.execute("SELECT store_id FROM meta WHERE singleton = 1").fetchone()
    except sqlite3.DatabaseError as exc:
        code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
        if code == sqlite3.SQLITE_CORRUPT:
            raise LedgerError("store_unreachable", f"ledger database is corrupt: {exc}") from exc
        if code not in (sqlite3.SQLITE_ERROR, sqlite3.SQLITE_NOTADB):
            raise
        row = None
    if row is None or row[0] != expected_store_id:
        actual = "unavailable" if row is None else repr(row[0])
        raise LedgerError("ledger_mismatch", f"ledger store ID is {actual} (expected {expected_store_id})")


def open_ledger_database(
    database: Path, expected_store_id: str | None, *, mode: str = "rw", **options
) -> sqlite3.Connection:
    """Open an existing database without creation and check any pinned ID."""
    if expected_store_id is not None:
        require_ledger_database(database, expected_store_id)
    try:
        connection = sqlite3.connect(database.absolute().as_uri() + "?mode=" + mode, uri=True, **options)
    except sqlite3.OperationalError:
        require_ledger_database(database, expected_store_id)
        raise
    if expected_store_id is not None:
        try:
            check_store_identity(connection, expected_store_id)
        except BaseException:
            connection.close()
            raise
    return connection


@dataclass(frozen=True)
class KindPolicy:
    """Effective submission and retention policy for one run kind."""

    expect_required: bool
    suggest_clean_after_days: int | None
    record_days: int | None = None
    auto_clean_after_days: int | None = None
    auto_clean_sites: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if type(self.expect_required) is not bool:
            raise TypeError("expect_required must be a bool")
        for name in ("suggest_clean_after_days", "record_days", "auto_clean_after_days"):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError("{} must be a nonnegative integer or None".format(name))
        if self.auto_clean_after_days == 0:
            raise ValueError("auto_clean_after_days must be positive")
        if not isinstance(self.auto_clean_sites, tuple) or any(
            not isinstance(site, str) or not site for site in self.auto_clean_sites
        ):
            raise ValueError("auto_clean_sites must be a tuple of nonempty strings")

    def as_dict(self) -> dict[str, bool | int | None]:
        """Return the protocol representation of this policy."""
        return {
            "expect_required": self.expect_required,
            "suggest_clean_after_days": self.suggest_clean_after_days,
            "record_days": self.record_days,
        }


DEFAULT_KINDS = {
    "production": KindPolicy(True, 14),
    "validation": KindPolicy(False, 7),
    "probe": KindPolicy(False, 7),
}


@dataclass(frozen=True)
class StoreConfig:
    """Store-side effective run-kind policies; configuration files are added later."""

    kinds: Mapping[str, KindPolicy | Mapping[str, object]] = field(default_factory=dict)
    backup_targets: tuple[str, ...] = ()
    backup_off_disk: tuple[str, ...] = ()
    backup_bases: Mapping[str, str] = field(default_factory=dict)
    in_project: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.kinds, Mapping):
            raise TypeError("kinds must be a mapping")
        merged: dict[str, KindPolicy] = dict(DEFAULT_KINDS)
        for name, raw_policy in self.kinds.items():
            if not isinstance(name, str) or not name.strip():
                raise ValueError("kind names must be nonempty strings")
            if isinstance(raw_policy, KindPolicy):
                policy = raw_policy
            elif isinstance(raw_policy, Mapping):
                allowed = {
                    "expect_required",
                    "suggest_clean_after_days",
                    "record_days",
                    "auto_clean_after_days",
                    "auto_clean_sites",
                }
                if set(raw_policy) - allowed:
                    raise ValueError("unknown policy fields for kind {!r}".format(name))
                if "expect_required" not in raw_policy or "suggest_clean_after_days" not in raw_policy:
                    raise ValueError("kind {!r} requires expect_required and suggest_clean_after_days".format(name))
                policy = KindPolicy(
                    raw_policy["expect_required"],
                    raw_policy["suggest_clean_after_days"],
                    raw_policy.get("record_days"),
                    raw_policy.get("auto_clean_after_days"),
                    tuple(raw_policy.get("auto_clean_sites", ())),
                )
            else:
                raise TypeError("policy for kind {!r} must be a KindPolicy or mapping".format(name))
            merged[name] = policy
        object.__setattr__(self, "kinds", MappingProxyType(merged))

    def effective_kinds(self) -> dict[str, dict[str, bool | int | None]]:
        """Return all effective kind policies in stable order."""
        return {name: self.kinds[name].as_dict() for name in sorted(self.kinds)}


class Store:
    """A directory containing ``store.sqlite3`` and digest-named manifests."""

    def __init__(
        self,
        path: str | Path,
        config: StoreConfig | None = None,
        *,
        expected_store_id: str | None = None,
        existing_only: bool = False,
    ) -> None:
        if sqlite3.sqlite_version_info < (3, 37, 0):
            running = ".".join(map(str, sqlite3.sqlite_version_info))
            raise LedgerError(
                "sqlite_too_old",
                f"the store requires SQLite 3.37.0 or newer (running {running})",
                fix=f"upgrade the store's SQLite library from {running} to 3.37.0 or newer",
            )
        self.path = Path(path)
        self.manifest_dir = self.path / "manifests"
        self.database_path = self.path / "store.sqlite3"
        self.expected_store_id = expected_store_id
        self.existing_only = existing_only or expected_store_id is not None
        if not self.existing_only:
            self.path.mkdir(parents=True, exist_ok=True)
            self.manifest_dir.mkdir(exist_ok=True)
        else:
            require_ledger_database(self.database_path, expected_store_id)
        self.config = StoreConfig() if config is None else config
        if not isinstance(self.config, StoreConfig):
            raise TypeError("config must be a StoreConfig")
        connection = None
        try:
            with FileLock(maintenance_lock_path(self.path), fcntl.LOCK_SH, create_parent=not self.existing_only):
                if install_marker_path(self.path).exists() and not self.database_path.exists():
                    raise LedgerError("maintenance", "store installation needs to be resumed")
                connection = self._connect(initializing=True)
                self.connection = self.conn = connection
                with connection:
                    connection.execute("BEGIN IMMEDIATE")
                    mode = connection.execute("PRAGMA journal_mode").fetchone()[0]
                    if mode.lower() != "wal":
                        raise RuntimeError("SQLite refused WAL journal mode")
                    self._initialize()
                self._database_signature = self._signature()
                if self.existing_only:
                    self.manifest_dir.mkdir(exist_ok=True)
        except BaseException as exc:
            if connection is not None:
                connection.close()
            if self.existing_only and isinstance(exc, FileNotFoundError):
                require_ledger_database(self.database_path, expected_store_id)
            if isinstance(exc, sqlite3.OperationalError) and _sqlite_is_busy(exc):
                raise LedgerError("store_busy", "the store is busy") from exc
            raise

    def _connect(self, *, initializing: bool = False) -> sqlite3.Connection:
        options = {"timeout": BUSY_TIMEOUT_MS / 1000, "isolation_level": None}
        if self.existing_only:
            connection = open_ledger_database(self.database_path, self.expected_store_id, **options)
        else:
            connection = sqlite3.connect(self.database_path, **options)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = FULL")
        connection.execute("PRAGMA busy_timeout = {}".format(BUSY_TIMEOUT_MS))
        try:
            mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        except sqlite3.OperationalError as exc:
            if initializing and _sqlite_is_busy(exc):
                # Another opener may be setting WAL. Check once we hold the initialization lock.
                return connection
            connection.close()
            raise
        if mode.lower() != "wal":
            connection.close()
            raise RuntimeError("SQLite refused WAL journal mode")
        return connection

    def _initialize(self) -> None:
        if self.expected_store_id is None:
            tables = user_tables(self.connection)
            if "meta" not in tables:
                if tables or self.existing_only:
                    raise LedgerError(
                        "store_schema_older",
                        "store has no schema metadata; no migrations are available",
                    )
                create_schema(
                    self.connection,
                    store_id=secrets.token_hex(16),
                    created_at=format_time(),
                )
        row = self.connection.execute(
            "SELECT schema_version, store_id, created_at FROM meta WHERE singleton = 1"
        ).fetchone()
        if row is None:
            raise LedgerError(
                "store_schema_older",
                "store has no schema metadata; no migrations are available",
            )
        version = row["schema_version"]
        if version > SCHEMA_VERSION:
            raise LedgerError(
                "store_schema_newer",
                "store schema version {} is newer than supported version {}".format(version, SCHEMA_VERSION),
                stored=version,
                supported=SCHEMA_VERSION,
            )
        if version < SCHEMA_VERSION:
            message = (
                "store schema version {} is older than supported version {}; no migrations are available"
            ).format(version, SCHEMA_VERSION)
            raise LedgerError(
                "store_schema_older",
                message,
                stored=version,
                supported=SCHEMA_VERSION,
            )
        if not is_store_id(row["store_id"]):
            raise LedgerError("store_schema_older", "store metadata has an invalid store ID")
        self.store_id = row["store_id"]
        self.schema_version = version
        self.created_at = row["created_at"]

    def open_connection(self) -> sqlite3.Connection:
        """Open an independently configured connection to this store database."""
        return self._connect()

    def _signature(self) -> tuple[int, int, int, int]:
        try:
            stat = self.database_path.stat()
        except FileNotFoundError:
            if self.existing_only:
                require_ledger_database(self.database_path, self.expected_store_id)
            raise
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns

    def _refresh_connection(self, *, force: bool = False) -> None:
        """Reopen a connection when maintenance atomically replaces the database file."""
        signature = self._signature()
        if not force and signature == getattr(self, "_database_signature", None):
            return
        old = getattr(self, "connection", None)
        if old is not None:
            old.close()
        connection = self._connect()
        self.connection = self.conn = connection
        try:
            self._initialize()
        except BaseException:
            connection.close()
            raise
        self._database_signature = signature

    def serve(self, request: object, *, before_write: "WriteCheck | None" = None) -> dict[str, object]:
        """Dispatch one protocol request against this store."""
        from rrun.store.apply import dispatch_request

        request_id = request.get("request_id") if isinstance(request, dict) else None
        operation_name = request.get("op") if isinstance(request, dict) else None
        operation = OPERATION_BY_NAME.get(operation_name) if isinstance(operation_name, str) else None
        if operation is not None and operation.kind == "write":
            try:
                lock = FileLock(
                    maintenance_lock_path(self.path),
                    fcntl.LOCK_SH,
                    nonblocking=True,
                    create_parent=not self.existing_only,
                )
            except FileNotFoundError:
                if self.existing_only:
                    require_ledger_database(self.database_path, self.expected_store_id)
                raise
            except BlockingIOError:
                return reply_error(
                    request_id if isinstance(request_id, str) else None,
                    LedgerError("maintenance", "store maintenance is in progress"),
                )
            try:
                if install_marker_path(self.path).exists():
                    return reply_error(
                        request_id if isinstance(request_id, str) else None,
                        LedgerError("maintenance", "store installation needs to be resumed"),
                    )
                self._refresh_connection()
                return dispatch_request(
                    self.connection,
                    request,
                    config=self.config,
                    manifest_dir=self.manifest_dir,
                    store_id=self.store_id,
                    before_write=before_write,
                )
            finally:
                lock.release()

        self._refresh_connection()
        return dispatch_request(
            self.connection,
            request,
            config=self.config,
            manifest_dir=self.manifest_dir,
            store_id=self.store_id,
            before_write=before_write,
        )

    def close(self) -> None:
        """Close the store's connection."""
        self.connection.close()

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


__all__ = [
    "DEFAULT_KINDS",
    "KindPolicy",
    "PROTOCOL_VERSION",
    "Store",
    "StoreConfig",
    "format_time",
]
