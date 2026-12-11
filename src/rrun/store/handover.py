# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Workstation-local checks and recovery for a ledger in a synced project."""

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
from pathlib import Path
import re
import sqlite3
import threading

from rrun.client._files import atomic_json, ensure_directory, fsync_directory, read_json_object
from rrun.codes import LedgerError
from rrun.store import _sqlite_is_busy
from rrun.store.handlers.replay import latest_window
from rrun.store.locks import FileLock, install_marker_path
from rrun.store.queries import request_record
from rrun.store.schema import format_time


HANDOVER_ERRORS = {"ledger_diverged", "ledger_conflict"}

_STORE_FILES = {"store.sqlite3", "store.sqlite3-wal", "store.sqlite3-shm", "store.sqlite3-journal"}
_DATABASE_NAME = re.compile(r"\.(?:sqlite3?|db)(?:\b|_)", re.IGNORECASE)


def check_conflict(directory: Path) -> None:
    """Refuse database or WAL files outside SQLite's four live filenames."""
    if install_marker_path(directory).is_file() or (directory / ".rrun-restore" / "selection.json").is_file():
        raise LedgerError("maintenance", "store installation needs to be resumed", fix="rerun rrun restore")
    try:
        paths = list(directory.iterdir())
    except FileNotFoundError:
        return
    conflicts = []
    for path in paths:
        if path.name in _STORE_FILES or not path.is_file():
            continue
        # Providers can insert their suffix anywhere in a filename, and WALs need not end in -wal.
        try:
            with path.open("rb") as stream:
                header = stream.read(16)
        except FileNotFoundError:
            continue
        if (
            header == b"SQLite format 3\0"
            or header[:4] in {b"7\x7f\x06\x82", b"7\x7f\x06\x83"}
            or _DATABASE_NAME.search(path.name)
            or re.search(r"-wal(?:\b|_)", path.name, re.IGNORECASE)
        ):
            conflicts.append(path.name)
    if conflicts:
        names = sorted(conflicts)
        raise LedgerError(
            "ledger_conflict",
            f"unexpected database or WAL files beside the ledger: {', '.join(names)}",
            files=names,
        )


def _read(path):
    try:
        return read_json_object(path)
    except FileNotFoundError:
        return None


def _record(row):
    return None if row is None else {"request_id": row["request_id"], "commit_seq": row["commit_seq"]}


class Handover:
    """Serialize diagnostics and acknowledgements among clients on one workstation."""

    def __init__(self, state_dir):
        self.state_dir = Path(state_dir)
        self.last_write = self.state_dir / "last-write.json"
        self.last_check = self.state_dir / "last-quick-check.json"
        self.repair_marker = self.state_dir / "divergence-repair.json"
        self.close_intent = self.state_dir / "replay-close-pending.json"
        self._thread = threading.local()

    @contextmanager
    def locked(self):
        if getattr(self._thread, "held", False):
            yield
            return
        ensure_directory(self.state_dir)
        with FileLock(self.state_dir / ".handover.lock", fcntl.LOCK_EX, create_parent=False):
            self._thread.held = True
            try:
                yield
            finally:
                self._thread.held = False

    def require_repair_complete(self):
        if self.repair_marker.exists():
            raise LedgerError(
                "ledger_diverged",
                "this workstation's divergence repair needs to be resumed",
                fix="rerun rrun repair diverged --accept --reason REASON",
            )

    def check(self, connection: sqlite3.Connection, client_id: str, *, request=None) -> bool:
        """Check the write's own connection inside its transaction."""
        self.require_repair_complete()
        window = latest_window(connection)
        replay = window is not None and window["closed_at"] is None
        if not replay:
            self._recover_close(connection, window, client_id)
            self._require_last_write(connection)
        elif request is not None and request["op"] == "replay.close" and "replay" not in request:
            close_window = request["args"].get("window_opened_at")
            if close_window == window["opened_at"]:
                atomic_json(
                    self.close_intent,
                    {
                        "request_id": request["request_id"],
                        "window_opened_at": close_window,
                        "previous_write": _read(self.last_write),
                    },
                )
        latest = connection.execute(
            "SELECT request_id, commit_seq, client_id FROM requests ORDER BY commit_seq DESC LIMIT 1"
        ).fetchone()
        if latest is not None and latest["client_id"] != client_id:
            stamp = _record(latest)
            if _read(self.last_check) != stamp:
                self.quick_check(connection)
                atomic_json(self.last_check, stamp)
        return replay

    @staticmethod
    def quick_check(connection: sqlite3.Connection) -> None:
        try:
            messages = [row[0] for row in connection.execute("PRAGMA quick_check")]
        except sqlite3.DatabaseError as exc:
            if isinstance(exc, sqlite3.OperationalError) and _sqlite_is_busy(exc):
                raise
            raise LedgerError("ledger_conflict", f"SQLite quick check failed: {exc}") from exc
        if messages != ["ok"]:
            raise LedgerError("ledger_conflict", "SQLite quick check found damage", diagnostics=messages)

    def _recover_close(self, connection, window, client_id):
        # A close can commit and deliberately leave the old watermark missing before its reply is returned.
        intent = _read(self.close_intent)
        if intent is None or window is None or window["opened_at"] != intent["window_opened_at"]:
            return
        saved = request_record(connection, intent["request_id"])
        if (
            saved is not None
            and saved["client_id"] == client_id
            and saved["operation"] == "replay.close"
            and saved["outcome"] == "applied"
            and not saved["replayed"]
        ):
            if _read(self.last_write) == intent["previous_write"]:
                self.acknowledge(_record(saved), reset=True)
            else:
                self._clear_close_intent()

    def _clear_close_intent(self):
        self.close_intent.unlink(missing_ok=True)
        fsync_directory(self.state_dir)

    def _require_last_write(self, connection):
        last = _read(self.last_write)
        if last is not None:
            saved = request_record(connection, last["request_id"])
            if _record(saved) != last:
                raise LedgerError(
                    "ledger_diverged",
                    f"the ledger is missing this workstation's acknowledged write {last['request_id']} "
                    f"at sequence {last['commit_seq']}",
                    **last,
                )

    def acknowledge(self, reply, *, reset=False):
        sequence = reply.get("commit_seq")
        if type(sequence) is not int or sequence < 1:
            return
        previous = _read(self.last_write)
        if reset or previous is None or sequence > previous["commit_seq"]:
            atomic_json(self.last_write, {"commit_seq": sequence, "request_id": reply["request_id"]})
        if reset:
            self._clear_close_intent()

    def accept(self, connection, client_id, reason, actor):
        """Save evidence before moving files, and finish an interrupted move on retry."""
        if connection.execute("SELECT 1 FROM replay_window WHERE closed_at IS NULL").fetchone() is not None:
            raise LedgerError("replay_window_open", "finish the replay window before accepting divergence")
        resume = _read(self.repair_marker)
        if resume is None:
            try:
                self._require_last_write(connection)
            except LedgerError as exc:
                if exc.code != "ledger_diverged":
                    raise
            else:
                raise LedgerError("bad_request", "the ledger still holds this workstation's last acknowledged write")
            self.quick_check(connection)
            latest = connection.execute(
                "SELECT request_id, commit_seq FROM requests WHERE client_id = ? ORDER BY commit_seq DESC LIMIT 1",
                (client_id,),
            ).fetchone()
            now = datetime.now(timezone.utc)
            stamp = now.strftime("%Y%m%dT%H%M%S.%fZ")
            saved_dir = self.state_dir / f"diverged-{stamp}"
            resume = {
                "saved_dir": str(saved_dir.absolute()),
                "reason": reason,
                "actor": actor,
                "accepted_at": format_time(now),
                "previous_write": _read(self.last_write),
                "accepted_write": _record(latest),
            }
            atomic_json(self.repair_marker, resume)
        else:
            saved_dir = Path(resume["saved_dir"])
            accepted = resume["accepted_write"]
            if accepted is not None and _record(request_record(connection, accepted["request_id"])) != accepted:
                raise LedgerError("ledger_diverged", "the selected ledger changed during divergence repair")
        ensure_directory(saved_dir)
        atomic_json(saved_dir / "accept.json", resume)
        for name in ("journal", "spool", "register", self.last_check.name, self.close_intent.name):
            source, destination = self.state_dir / name, saved_dir / name
            if source.exists() and not destination.exists():
                source.rename(destination)
                fsync_directory(saved_dir)
                fsync_directory(self.state_dir)
        ensure_directory(self.state_dir / "journal")
        ensure_directory(self.state_dir / "spool" / "rejected")
        accepted = resume["accepted_write"]
        if accepted is None:
            self.last_write.unlink(missing_ok=True)
        else:
            atomic_json(self.last_write, accepted)
        fsync_directory(self.state_dir)
        self.repair_marker.unlink()
        fsync_directory(self.state_dir)
        return resume
