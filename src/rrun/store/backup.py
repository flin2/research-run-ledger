# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Online store backups and backup target operations."""

from contextlib import closing
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import uuid

from rrun.codes import LedgerError
from rrun.client._files import fsync_directory
from rrun.common.checkpoints import checkpoint
from rrun.store import open_ledger_database
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.maintenance import _validate_database
from rrun.store.queries import latest_commit_sequence
from rrun.store.schema import format_time


def _validate_copy(path: Path) -> int:
    """Validate a snapshot and return the sequence actually in that snapshot."""
    _validate_database(path)
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        return latest_commit_sequence(connection)


def _dir_target(target: str, base_target: str | None) -> Path:
    destination = Path(target[4:]).expanduser()
    if base_target is not None:
        base = Path(base_target[4:]).expanduser()
        parent = base
        for name in destination.relative_to(base).parts:
            child = parent / name
            child.mkdir(exist_ok=True)
            if child.is_symlink():
                raise ValueError(f"ledger backup target directory {child} is a symbolic link")
            fsync_directory(parent)
            parent = child
    return destination


def create_dir_backup(
    store_dir: Path,
    target: str,
    *,
    expected_store_id: str | None = None,
    base_target: str | None = None,
    write_guard=None,
) -> dict:
    """Copy, validate, publish and record one directory-target database snapshot."""
    store_dir = Path(store_dir)
    database = (store_dir / "store.sqlite3").resolve()
    with FileLock(maintenance_lock_path(store_dir), fcntl.LOCK_SH, create_parent=expected_store_id is None):
        if install_marker_path(store_dir).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        destination = _dir_target(target, base_target)
        descriptor, name = tempfile.mkstemp(prefix=".rrun-backup-", suffix=".tmp", dir=destination)
        os.close(descriptor)
        temporary = Path(name)
        try:
            with closing(open_ledger_database(database, expected_store_id, mode="ro")) as source:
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
            with closing(open_ledger_database(database, expected_store_id, timeout=30)) as connection:
                with write_guard(connection) if write_guard is not None else connection:
                    connection.execute(
                        "INSERT INTO backups (target, name, commit_seq, created_at, size, verified_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (target, filename, sequence, created_at, size, created_at),
                    )
                copy_manifests(connection, store_dir / "manifests", target, write_guard=write_guard)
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


def copy_dir_manifest(
    connection: sqlite3.Connection,
    manifest_dir: Path,
    target: str,
    digest: str,
    *,
    base_target: str | None = None,
    write_guard=None,
) -> None:
    """Verify and copy one manifest, recording only a verified destination."""
    from rrun.store.manifests import write_manifest_file

    data = _manifest_path(manifest_dir, digest).read_bytes()
    _verified_manifest(data, digest)
    target_root = _dir_target(target, base_target) / "manifests"
    destination = _manifest_path(target_root, digest)
    try:
        existing = destination.read_bytes()
        _verified_manifest(existing, digest)
        if existing != data:
            raise ValueError("manifest bytes differ")
    except (OSError, ValueError):
        write_manifest_file(target_root, digest, data)
        _verified_manifest(destination.read_bytes(), digest)
    if write_guard is None:
        _record_manifest(connection, target, digest)
    else:
        with write_guard(connection):
            _record_manifest(connection, target, digest)


def copy_manifests(connection: sqlite3.Connection, manifest_dir: Path, target: str, *, write_guard=None) -> list[str]:
    """Copy all registered manifests to one directory target."""
    copied = []
    for (digest,) in connection.execute("SELECT digest FROM manifests ORDER BY digest").fetchall():
        copy = copy_dir_manifest if target.startswith("dir:") else copy_remote_manifest
        with connection:
            copy(connection, manifest_dir, target, digest, write_guard=write_guard)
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


def prune_dir_backups(
    store_dir: Path,
    target: str,
    keep: dict,
    today=None,
    *,
    expected_store_id: str | None = None,
    preserve_missing: bool = False,
    write_guard=None,
) -> list[str]:
    """Remove only recorded backups outside the policy after a verified replacement."""
    today = today or datetime.now(timezone.utc).date()
    database = (Path(store_dir) / "store.sqlite3").resolve()
    with closing(open_ledger_database(database, expected_store_id, timeout=30)) as connection:
        connection.row_factory = sqlite3.Row
        rows = [
            dict(row)
            for row in connection.execute(
                "SELECT name, created_at FROM backups WHERE target = ? "
                "AND verified_at IS NOT NULL AND pruned_at IS NULL",
                (target,),
            )
        ]
        deleted = []
        for name in retention_plan(rows, today, keep):
            with write_guard(connection) if write_guard is not None else connection:
                if target.startswith("dir:"):
                    try:
                        (Path(target[4:]).expanduser() / name).unlink(missing_ok=not preserve_missing)
                    except FileNotFoundError:
                        continue
                else:
                    try:
                        _rclone("deletefile", _remote_path(target, name))
                    except OSError:
                        if not preserve_missing:
                            raise
                        # rclone versions disagree on the exit code for a missing object. Confirm absence in its parent.
                        entries = _rclone("lsf", target[7:]).decode().splitlines()
                        if name in entries or name + "/" in entries:
                            raise
                        continue
                connection.execute(
                    "UPDATE backups SET pruned_at = ? WHERE target = ? AND name = ?", (format_time(), target, name)
                )
            deleted.append(name)
        return deleted


def _remote_path(target: str, name: str) -> str:
    return target[len("rclone:") :].rstrip("/") + "/" + name


def _rclone(*args: str) -> bytes:
    result = subprocess.run(["rclone", *args], capture_output=True, check=False)
    if result.returncode:
        raise OSError("rclone {} failed: {}".format(args[0], result.stderr.decode(errors="replace").strip()))
    return result.stdout


def _require_remote_directory(target: str) -> None:
    remote = target[len("rclone:") :]
    stat = json.loads(_rclone("lsjson", "--stat", remote))
    if not stat or not stat.get("IsDir"):
        raise ValueError(f"backup target {target} is not a directory")
    name, _, path = remote.partition(":")
    if path.strip("/") and not _rclone("lsf", remote):
        # Bucket backends may return an empty listing and a directory stat for a missing prefix.
        parent, _, leaf = path.rstrip("/").rpartition("/")
        if path.startswith("/") and not parent:
            parent = "/"
        entries = _rclone("lsf", "--dirs-only", name + ":" + parent).splitlines()
        if (leaf + "/").encode() not in entries:
            raise ValueError(f"backup target directory {target} does not exist")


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


def copy_remote_manifest(
    connection: sqlite3.Connection, manifest_dir: Path, target: str, digest: str, *, write_guard=None
) -> None:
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
    if write_guard is None:
        _record_manifest(connection, target, digest)
    else:
        with write_guard(connection):
            _record_manifest(connection, target, digest)


def create_remote_backup(
    store_dir: Path,
    target: str,
    *,
    expected_store_id: str | None = None,
    base_target: str | None = None,
    write_guard=None,
) -> dict:
    """Take a snapshot in scratch and publish it to an rclone target."""
    store_dir = Path(store_dir)
    database = (store_dir / "store.sqlite3").resolve()
    with FileLock(maintenance_lock_path(store_dir), fcntl.LOCK_SH, create_parent=expected_store_id is None):
        if install_marker_path(store_dir).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        if base_target is not None:
            _require_remote_directory(base_target)
        descriptor, name = tempfile.mkstemp(prefix="rrun-backup-", suffix=".sqlite3")
        os.close(descriptor)
        temporary = Path(name)
        try:
            with closing(open_ledger_database(database, expected_store_id, mode="ro")) as source:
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
            with closing(open_ledger_database(database, expected_store_id, timeout=30)) as connection:
                with write_guard(connection) if write_guard is not None else connection:
                    connection.execute(
                        "INSERT INTO backups (target, name, commit_seq, created_at, size, verified_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (target, filename, sequence, created_at, expected[0], created_at),
                    )
                copy_manifests(connection, store_dir / "manifests", target, write_guard=write_guard)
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
