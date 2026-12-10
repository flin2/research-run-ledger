# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Online store backups and backup target operations."""

from contextlib import closing
from datetime import datetime, timezone
import fcntl
import hashlib
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import uuid

from rrun.codes import LedgerError
from rrun.common.checkpoints import checkpoint
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.maintenance import _validate_database
from rrun.store.queries import latest_commit_sequence
from rrun.store.schema import format_time


def _validate_copy(path: Path) -> int:
    """Validate a snapshot and return the sequence actually in that snapshot."""
    _validate_database(path)
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        return latest_commit_sequence(connection)


def create_dir_backup(store_dir: Path, target: str) -> dict:
    """Copy, validate, publish and record one directory-target database snapshot."""
    store_dir = Path(store_dir)
    destination = Path(target[4:]).expanduser()
    database = (store_dir / "store.sqlite3").resolve()
    with FileLock(maintenance_lock_path(store_dir), fcntl.LOCK_SH):
        if install_marker_path(store_dir).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        descriptor, name = tempfile.mkstemp(prefix=".rrun-backup-", suffix=".tmp", dir=destination)
        os.close(descriptor)
        temporary = Path(name)
        try:
            with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as source:
                with closing(sqlite3.connect(temporary)) as copy:
                    source.backup(copy)
            sequence = _validate_copy(temporary)
            checkpoint("backup.validated")
            now = datetime.now(timezone.utc)
            created_at = format_time(now)
            filename = "rrun-{}-{}-{}.sqlite3".format(now.strftime("%Y%m%dT%H%M%S%fZ"), sequence, uuid.uuid4().hex)
            with temporary.open("rb") as stream:
                os.fsync(stream.fileno())
            os.rename(temporary, destination / filename)
            directory_fd = os.open(destination, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            size = (destination / filename).stat().st_size
            with closing(sqlite3.connect(database, timeout=30)) as connection:
                with connection:
                    connection.execute(
                        "INSERT INTO backups (target, name, commit_seq, created_at, size, verified_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (target, filename, sequence, created_at, size, created_at),
                    )
                copy_manifests(connection, store_dir / "manifests", target)
            return {
                "target": target,
                "name": filename,
                "commit_seq": sequence,
                "created_at": created_at,
                "size": size,
                "verified_at": created_at,
            }
        finally:
            _remove_with_sidecars(temporary)


def _remove_with_sidecars(path: Path) -> None:
    """Remove a temporary copy and the WAL sidecars SQLite creates beside it."""
    for item in (path, path.with_name(path.name + "-wal"), path.with_name(path.name + "-shm")):
        item.unlink(missing_ok=True)


def _manifest_path(root: Path, digest: str) -> Path:
    return root / digest[:2] / (digest + ".jsonl.gz")


def _verified_manifest(data: bytes, digest: str) -> None:
    from rrun.store.manifests import validate_compressed_manifest

    if validate_compressed_manifest(data)[2] != digest:
        raise ValueError("manifest digest mismatch")


def _record_manifest(connection: sqlite3.Connection, target: str, digest: str) -> None:
    now = format_time()
    updated = connection.execute(
        "UPDATE manifest_copies SET verified_at = ?, released_at = NULL "
        "WHERE digest = ? AND location_kind = 'backup_target' AND location = ? "
        "AND host_id IS NULL AND client_id IS NULL",
        (now, digest, target),
    )
    if updated.rowcount == 0:
        connection.execute(
            "INSERT INTO manifest_copies (digest, location_kind, location, verified_at) "
            "VALUES (?, 'backup_target', ?, ?)",
            (digest, target, now),
        )


def copy_dir_manifest(connection: sqlite3.Connection, manifest_dir: Path, target: str, digest: str) -> None:
    """Verify and copy one manifest, recording only a verified destination."""
    from rrun.store.manifests import write_manifest_file

    data = _manifest_path(manifest_dir, digest).read_bytes()
    _verified_manifest(data, digest)
    target_root = Path(target[4:]).expanduser() / "manifests"
    destination = _manifest_path(target_root, digest)
    try:
        existing = destination.read_bytes()
        _verified_manifest(existing, digest)
        if existing != data:
            raise ValueError("manifest bytes differ")
    except (OSError, ValueError):
        write_manifest_file(target_root, digest, data)
        _verified_manifest(destination.read_bytes(), digest)
    _record_manifest(connection, target, digest)


def copy_manifests(connection: sqlite3.Connection, manifest_dir: Path, target: str) -> list[str]:
    """Copy all registered manifests to one directory target."""
    copied = []
    for (digest,) in connection.execute("SELECT digest FROM manifests ORDER BY digest").fetchall():
        with connection:
            if target.startswith("dir:"):
                copy_dir_manifest(connection, manifest_dir, target, digest)
            else:
                copy_remote_manifest(connection, manifest_dir, target, digest)
        copied.append(digest)
    return copied


def retention_plan(rows: list[dict], today, keep: dict) -> list[str]:
    """Return names outside the daily, weekly and monthly retention windows."""
    import calendar
    from datetime import date

    if not rows:
        return []
    ordered = sorted(rows, key=lambda row: (row["created_at"], row["name"]))
    selected = {ordered[-1]["name"]}
    weeks = {}
    months = {}
    offset = today.year * 12 + today.month - 1 - keep["weekly_months"]
    year, month_zero = divmod(offset, 12)
    month = month_zero + 1
    cutoff = date(year, month, min(today.day, calendar.monthrange(year, month)[1]))
    for row in ordered:
        day = date.fromisoformat(row["created_at"][:10])
        if (today - day).days < keep["daily"]:
            selected.add(row["name"])
        weeks.setdefault(tuple(day.isocalendar())[:2], row)
        months.setdefault((day.year, day.month), row)
    if keep["weekly_months"]:
        selected.update(row["name"] for row in weeks.values() if date.fromisoformat(row["created_at"][:10]) >= cutoff)
    month_rows = list(months.values())
    monthly = keep["monthly"]
    if monthly != "all":
        count = int(monthly)
        month_rows = month_rows[-count:] if count else []
    selected.update(row["name"] for row in month_rows)
    return [row["name"] for row in ordered if row["name"] not in selected]


def prune_dir_backups(store_dir: Path, target: str, keep: dict, today=None) -> list[str]:
    """Remove only recorded backups outside the policy after a verified replacement."""
    today = today or datetime.now(timezone.utc).date()
    database = (Path(store_dir) / "store.sqlite3").resolve()
    with closing(sqlite3.connect(database, timeout=30)) as connection:
        connection.row_factory = sqlite3.Row
        rows = [
            dict(row)
            for row in connection.execute(
                "SELECT name, created_at FROM backups WHERE target = ? "
                "AND verified_at IS NOT NULL AND pruned_at IS NULL",
                (target,),
            )
        ]
        deleted = retention_plan(rows, today, keep)
        for name in deleted:
            if target.startswith("dir:"):
                (Path(target[4:]).expanduser() / name).unlink(missing_ok=True)
            else:
                _rclone("deletefile", _remote_path(target, name))
            with connection:
                connection.execute(
                    "UPDATE backups SET pruned_at = ? WHERE target = ? AND name = ?", (format_time(), target, name)
                )
        return deleted


def _remote_path(target: str, name: str) -> str:
    return target[len("rclone:") :].rstrip("/") + "/" + name


def _rclone(*args: str) -> bytes:
    result = subprocess.run(["rclone", *args], capture_output=True, check=False)
    if result.returncode:
        raise OSError("rclone {} failed: {}".format(args[0], result.stderr.decode(errors="replace").strip()))
    return result.stdout


def _local_digest(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


def _remote_digest(remote: str) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with tempfile.TemporaryFile() as errors:
        process = subprocess.Popen(["rclone", "cat", remote], stdout=subprocess.PIPE, stderr=errors)
        assert process.stdout is not None
        with process.stdout:
            for chunk in iter(lambda: process.stdout.read(1024 * 1024), b""):
                digest.update(chunk)
                size += len(chunk)
        if process.wait() != 0:
            errors.seek(0)
            raise OSError("rclone cat failed: " + errors.read().decode(errors="replace").strip())
    return size, digest.hexdigest()


def copy_remote_manifest(connection: sqlite3.Connection, manifest_dir: Path, target: str, digest: str) -> None:
    """Copy and verify a manifest on a remote target."""
    source = _manifest_path(manifest_dir, digest)
    _verified_manifest(source.read_bytes(), digest)
    remote = _remote_path(target, "manifests/{}/{}.jsonl.gz".format(digest[:2], digest))
    expected = _local_digest(source)
    try:
        equal = _remote_digest(remote) == expected
    except OSError:
        equal = False
    if not equal:
        _rclone("copyto", str(source), remote)
        if _remote_digest(remote) != expected:
            raise ValueError("remote manifest verification failed")
    _record_manifest(connection, target, digest)


def create_remote_backup(store_dir: Path, target: str) -> dict:
    """Take a snapshot in scratch and publish it to an rclone target."""
    store_dir = Path(store_dir)
    database = (store_dir / "store.sqlite3").resolve()
    with FileLock(maintenance_lock_path(store_dir), fcntl.LOCK_SH):
        if install_marker_path(store_dir).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        descriptor, name = tempfile.mkstemp(prefix="rrun-backup-", suffix=".sqlite3")
        os.close(descriptor)
        temporary = Path(name)
        try:
            with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as source:
                with closing(sqlite3.connect(temporary)) as copy:
                    source.backup(copy)
            sequence = _validate_copy(temporary)
            checkpoint("backup.validated")
            now = datetime.now(timezone.utc)
            created_at = format_time(now)
            filename = "rrun-{}-{}-{}.sqlite3".format(now.strftime("%Y%m%dT%H%M%S%fZ"), sequence, uuid.uuid4().hex)
            remote = _remote_path(target, filename)
            expected = _local_digest(temporary)
            _rclone("copyto", str(temporary), remote)
            if _remote_digest(remote) != expected:
                raise ValueError("remote backup verification failed")
            with closing(sqlite3.connect(database, timeout=30)) as connection:
                with connection:
                    connection.execute(
                        "INSERT INTO backups (target, name, commit_seq, created_at, size, verified_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (target, filename, sequence, created_at, expected[0], created_at),
                    )
                copy_manifests(connection, store_dir / "manifests", target)
            return {
                "target": target,
                "name": filename,
                "commit_seq": sequence,
                "created_at": created_at,
                "size": expected[0],
                "verified_at": created_at,
            }
        finally:
            _remove_with_sidecars(temporary)
