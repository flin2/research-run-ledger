# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Database installation and replay-window maintenance."""

from contextlib import closing
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import uuid
from typing import Any

from rrun.codes import LedgerError
from rrun.store import _sqlite_is_busy, open_ledger_database
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.queries import latest_commit_sequence
from rrun.store.schema import SCHEMA_VERSION, format_time, user_tables


_STORE_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_SQLITE_BUSY_TIMEOUT_MS = 300_000
_SIDECARS = ("-wal", "-shm", "-journal")


def _database_path(store: Any) -> Path:
    path = getattr(store, "database_path", None)
    if path is None:
        path = Path(store) / "store.sqlite3"
    return Path(path).resolve()


def _connect_readonly(database: Path) -> sqlite3.Connection:
    return sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=_SQLITE_BUSY_TIMEOUT_MS / 1000)


def _live_store(database: Path) -> tuple[bool, str | None, bool]:
    """Return whether the live file exists, its known identity, and whether SQLite can read it."""
    try:
        with database.open("rb") as stream:
            if stream.read(16) != b"SQLite format 3\x00":
                return True, None, False
    except FileNotFoundError:
        return False, None, False

    store_id = None
    try:
        with closing(_connect_readonly(database)) as connection:
            row = connection.execute("SELECT store_id FROM meta WHERE singleton = 1").fetchone()
            if row is not None and isinstance(row[0], str) and _STORE_ID_RE.fullmatch(row[0]):
                store_id = row[0]
            active = connection.execute("SELECT 1 FROM replay_window WHERE closed_at IS NULL").fetchone()
    except sqlite3.Error as exc:
        if isinstance(exc, sqlite3.OperationalError) and _sqlite_is_busy(exc):
            raise
        return True, store_id, False
    if active is not None:
        raise LedgerError(
            "replay_window_open",
            "a replay window is already open; close it before another install",
        )
    return True, store_id, True


def _validate_database(database: Path) -> str:
    """Check SQLite integrity, foreign keys, schema version, and store identity."""
    with closing(_connect_readonly(database)) as connection:
        connection.row_factory = sqlite3.Row
        integrity = [row[0] for row in connection.execute("PRAGMA integrity_check")]
        if integrity != ["ok"]:
            raise ValueError("integrity_check failed")
        if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise ValueError("foreign_key_check failed")
        required = {"meta", "requests", "replay_window", "replay_window_skipped"}
        if not required.issubset(user_tables(connection)):
            raise ValueError("required store tables are missing")
        row = connection.execute("SELECT schema_version, store_id FROM meta WHERE singleton = 1").fetchone()
        if row is None or row["schema_version"] != SCHEMA_VERSION:
            raise ValueError("schema version does not match this code")
        store_id = row["store_id"]
        if not isinstance(store_id, str) or _STORE_ID_RE.fullmatch(store_id) is None:
            raise ValueError("store ID is invalid")
        return store_id


def _fsync_directory(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_marker(path: Path, value: dict[str, object]) -> None:
    descriptor, temporary_name = tempfile.mkstemp(prefix=".maintenance-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _read_marker(path: Path) -> dict[str, object] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as exc:
        raise LedgerError(
            "install_source_invalid",
            "the interrupted-install marker is unreadable ({})".format(type(exc).__name__),
        ) from exc
    if not isinstance(value, dict):
        raise LedgerError("install_source_invalid", "the interrupted-install marker is invalid")
    return value


def _copy_file_fsync(source: Path, destination: Path) -> None:
    with source.open("rb") as reader, destination.open("xb") as writer:
        shutil.copyfileobj(reader, writer)
        writer.flush()
        os.fsync(writer.fileno())


def _remove_sidecars(database: Path) -> None:
    for suffix in _SIDECARS:
        database.with_name(database.name + suffix).unlink(missing_ok=True)


def _backup_database(source: Path, destination: Path) -> None:
    destination.unlink(missing_ok=True)
    _remove_sidecars(destination)
    with (
        closing(_connect_readonly(source)) as reader,
        closing(sqlite3.connect(destination)) as target,
    ):
        reader.backup(target)
        mode = target.execute("PRAGMA journal_mode = DELETE").fetchone()[0]
        if mode.lower() != "delete":
            raise RuntimeError("SQLite refused to make a standalone backup")
    with destination.open("rb") as stream:
        os.fsync(stream.fileno())


def _pre_restore_copy(database: Path, destination: Path, *, readable: bool) -> None:
    if not destination.parent.exists():
        destination.parent.mkdir(mode=0o700)
        _fsync_directory(destination.parent.parent)
    temporary = destination.with_suffix(".copying")
    if readable:
        with closing(sqlite3.connect(database, timeout=_SQLITE_BUSY_TIMEOUT_MS / 1000)) as barrier:
            barrier.execute("BEGIN IMMEDIATE")
            _backup_database(database, temporary)
            os.replace(temporary, destination)
    else:
        for suffix in ("", *_SIDECARS):
            source_file = database.with_name(database.name + suffix)
            if suffix and not source_file.exists():
                continue
            temporary.unlink(missing_ok=True)
            _copy_file_fsync(source_file, temporary)
            os.replace(temporary, destination.with_name(destination.name + suffix))
    _fsync_directory(destination.parent)


def _stage_database(source: Path, staged: Path) -> str:
    if not source.is_file():
        raise LedgerError("install_source_invalid", "source is not a database file")
    try:
        _backup_database(source, staged)
        store_id = _validate_database(staged)
        _fsync_directory(staged.parent)
        return store_id
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        raise LedgerError("install_source_invalid", "source database failed validation ({})".format(str(exc))) from exc


def _archive_closed_windows(
    connection: sqlite3.Connection, database: Path, pre_restore: str | None, token: str
) -> bool:
    """Preserve closed windows and their skipped numbers for later replay."""
    status_prefix = "rrun:archived:status:" + token + ":"
    existing = connection.execute(
        "SELECT close_reason FROM replay_window WHERE actor_id IS NULL AND close_reason LIKE ? LIMIT 1",
        (status_prefix + "%",),
    ).fetchone()
    if existing is not None:
        return existing[0].endswith(":available")
    available = False
    records = []
    backups = []
    if pre_restore is not None:
        try:
            previous = Path(pre_restore)
            available = _validate_database(previous) == _validate_database(database)
            if available:
                with closing(_connect_readonly(previous)) as old:
                    old.row_factory = sqlite3.Row
                    backups = old.execute(
                        "SELECT target, name, commit_seq, created_at, size, verified_at, pruned_at FROM backups"
                    ).fetchall()
                    rows = old.execute(
                        "SELECT * FROM replay_window WHERE closed_at IS NOT NULL "
                        "AND NOT (actor_id IS NULL AND close_reason LIKE 'rrun:archived:status:%')"
                    ).fetchall()
                    for row in rows:
                        skipped = [
                            item[0]
                            for item in old.execute(
                                "SELECT commit_seq FROM replay_window_skipped "
                                "WHERE replay_window_id = ? ORDER BY commit_seq",
                                (row["replay_window_id"],),
                            )
                        ]
                        reason = row["close_reason"]
                        if row["actor_id"] is not None or not reason.startswith("rrun:archived:window:"):
                            reason = "rrun:archived:window:" + json.dumps(reason, ensure_ascii=False)
                        records.append((row, skipped, reason))
        except (OSError, sqlite3.Error, ValueError):
            available = False
            records = []
            backups = []
    for backup in backups:
        connection.execute(
            "INSERT OR REPLACE INTO backups (target, name, commit_seq, created_at, size, verified_at, pruned_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            tuple(backup),
        )
    for row, skipped, reason in records:
        existing = connection.execute(
            "SELECT replay_window_id FROM replay_window WHERE actor_id IS NULL AND opened_at = ? "
            "AND closed_at = ? AND close_reason = ? LIMIT 1",
            (row["opened_at"], row["closed_at"], reason),
        ).fetchone()
        if existing is None:
            cursor = connection.execute(
                "INSERT INTO replay_window (opened_at, restored_commit_seq, highest_offered_commit_seq, "
                "closed_at, close_reason) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    row["opened_at"],
                    row["restored_commit_seq"],
                    row["highest_offered_commit_seq"],
                    row["closed_at"],
                    reason,
                ),
            )
            archive_id = cursor.lastrowid
        else:
            archive_id = existing[0]
        connection.executemany(
            "INSERT OR IGNORE INTO replay_window_skipped (replay_window_id, commit_seq) VALUES (?, ?)",
            [(archive_id, seq) for seq in skipped],
        )
    now = format_time()
    connection.execute(
        "INSERT INTO replay_window (opened_at, restored_commit_seq, highest_offered_commit_seq, "
        "closed_at, close_reason) "
        "VALUES (?, 0, 0, ?, ?)",
        (now, now, status_prefix + ("available" if available else "unavailable")),
    )
    return available


def _open_replay_window(database: Path, pre_restore: str | None, token: str) -> dict[str, object]:
    connection = sqlite3.connect(database.as_uri() + "?mode=rw", uri=True, timeout=_SQLITE_BUSY_TIMEOUT_MS / 1000)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("DELETE FROM locks")
        _archive_closed_windows(connection, database, pre_restore, token)
        active = connection.execute("SELECT replay_window_id FROM replay_window WHERE closed_at IS NULL").fetchone()
        if active is not None:
            connection.execute(
                "UPDATE replay_window SET opened_at = ? WHERE replay_window_id = ?",
                (format_time(), active["replay_window_id"]),
            )
            row = connection.execute(
                "SELECT replay_window_id, restored_commit_seq, highest_offered_commit_seq "
                "FROM replay_window WHERE replay_window_id = ?",
                (active["replay_window_id"],),
            ).fetchone()
            connection.execute("COMMIT")
            return dict(row)
        restored = latest_commit_sequence(connection)
        cursor = connection.execute(
            "INSERT INTO replay_window (opened_at, restored_commit_seq, highest_offered_commit_seq) VALUES (?, ?, ?)",
            (format_time(), restored, restored),
        )
        row = connection.execute(
            "SELECT replay_window_id, restored_commit_seq, highest_offered_commit_seq "
            "FROM replay_window WHERE replay_window_id = ?",
            (cursor.lastrowid,),
        ).fetchone()
        connection.execute("COMMIT")
        return dict(row)
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()


def install_database(
    store: Any,
    source: str | os.PathLike[str],
    *,
    allow_other_store: bool = False,
    allow_unknown_store: bool = False,
    expected_store_id: str | None = None,
    before_install=None,
) -> dict[str, object]:
    """Install a validated database, keep one pre-restore copy, then open replay."""
    database = _database_path(store)
    store_dir = database.parent
    source_path = Path(source).resolve()
    if source_path == database:
        raise LedgerError("install_source_invalid", "source must not be the live database")
    store_dir.mkdir(parents=True, exist_ok=True)

    staged = store_dir / ".installing.sqlite3"
    if source_path == staged:
        raise LedgerError("install_source_invalid", "source must not be the install staging file")
    with FileLock(maintenance_lock_path(store_dir), fcntl.LOCK_EX):
        marker_path = install_marker_path(store_dir)
        marker = _read_marker(marker_path)
        resuming = marker is not None
        if marker is None:
            if before_install is not None:
                from rrun.common.checkpoints import checkpoint

                checkpoint("restore.paused")
            try:
                source_store_id = _stage_database(source_path, staged)
                if expected_store_id is not None and source_store_id != expected_store_id:
                    raise LedgerError(
                        "ledger_mismatch", f"backup store ID is {source_store_id} (expected {expected_store_id})"
                    )
                live_exists, live_store_id, readable = _live_store(database)
                if not (
                    source_store_id == live_store_id
                    or allow_other_store
                    or (allow_unknown_store and live_store_id is None and not readable)
                ):
                    raise LedgerError(
                        "install_source_invalid",
                        "source store ID does not match a known live store ID",
                        source_store_id=source_store_id,
                        live_store_id=live_store_id,
                    )
                if before_install is not None:
                    before_install()
            except BaseException:
                staged.unlink(missing_ok=True)
                _remove_sidecars(staged)
                raise
            pre_restore = None
            if live_exists:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
                pre_restore = str(store_dir / "pre-restore" / "store-{}.sqlite3".format(stamp))
            marker = {
                "source": str(source_path),
                "pre_restore": pre_restore,
                "live_readable": readable,
                "phase": "staged",
                "history_token": uuid.uuid4().hex,
            }
            _write_marker(marker_path, marker)

        if marker.get("source") != str(source_path):
            raise LedgerError("install_source_invalid", "a different source cannot resume the installation")
        phase = marker.get("phase")
        pre_restore = marker.get("pre_restore")
        readable = marker.get("live_readable")
        if (
            phase not in ("staged", "pre_restore_copied", "renamed")
            or type(readable) is not bool
            or "pre_restore" not in marker
            or (
                pre_restore is not None
                and (not isinstance(pre_restore, str) or Path(pre_restore).parent != store_dir / "pre-restore")
            )
        ):
            raise LedgerError("install_source_invalid", "the install marker is invalid")

        # Recreate the staged copy from the validated selection if installation stopped before recording the rename.
        if resuming and phase != "renamed" and (before_install is not None or not staged.exists()):
            _stage_database(source_path, staged)

        if expected_store_id is not None:
            candidate = staged if phase != "renamed" and staged.is_file() else database
            with closing(open_ledger_database(candidate, expected_store_id, mode="ro")):
                pass

        if phase == "staged":
            if not staged.is_file():
                raise LedgerError("install_source_invalid", "the staged database is missing")
            if pre_restore is not None:
                _pre_restore_copy(database, Path(pre_restore), readable=readable)
            phase = marker["phase"] = "pre_restore_copied"
            _write_marker(marker_path, marker)

        if phase == "pre_restore_copied":
            if staged.is_file():
                if hasattr(store, "connection"):
                    store.connection.close()
                try:
                    _remove_sidecars(database)
                    os.replace(staged, database)
                except OSError:
                    if pre_restore is not None and readable:
                        rollback = store_dir / ".rollback.sqlite3"
                        _backup_database(Path(pre_restore), rollback)
                        os.replace(rollback, database)
                        _fsync_directory(store_dir)
                        staged.unlink(missing_ok=True)
                        marker_path.unlink(missing_ok=True)
                        _fsync_directory(store_dir)
                        if hasattr(store, "_refresh_connection"):
                            store._refresh_connection(force=True)
                    raise
            else:
                raise LedgerError("install_source_invalid", "the staged database is missing")
            _fsync_directory(store_dir)
            marker["phase"] = "renamed"
            _write_marker(marker_path, marker)

            from rrun.common.checkpoints import checkpoint

            checkpoint("maintenance.installed")

        active = _open_replay_window(
            database, pre_restore if readable else None, str(marker.get("history_token", "legacy"))
        )
        marker_path.unlink(missing_ok=True)
        _fsync_directory(store_dir)
        if hasattr(store, "_refresh_connection"):
            store._refresh_connection(force=True)
        return {
            "installed": str(source_path),
            "pre_restore": pre_restore,
            "replay_window_id": active["replay_window_id"],
            "restored_commit_seq": active["restored_commit_seq"],
        }
