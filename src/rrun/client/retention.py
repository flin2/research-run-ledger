# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Conservative retention of acknowledged journals and ended waiter logs."""

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import re

from rrun.client._files import fsync_directory
from rrun.client.spool import _NAME_RE
from rrun.commands.wait import _proc_token
from rrun.store.schema import parse_time


_WATCH_RE = re.compile(r"^[0-9a-f]{32}\.log$")


def _read(path):
    try:
        value = json.loads(path.read_text())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def _pending_ids(root):
    pending = set()
    for directory in (root / "spool", root / "register"):
        if directory.is_dir():
            for path in directory.iterdir():
                if _NAME_RE.fullmatch(path.name):
                    pending.add(path.name.split("-", 1)[1][:-5])
    return pending


def _ended(record):
    if record.get("verdict") is None:
        return False
    pid, token = record.get("pid"), record.get("process_token")
    if type(pid) is not int or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (PermissionError, OSError):
        return False
    observed = _proc_token(pid)
    return token is not None and observed is not None and observed != token


def plan(root, journal_days, watch_log_days, replay_open=False, now=None, *, backed_up_through=0, watch_root=None):
    """List old, backed-up journal entries and ended watch logs."""
    root = Path(root)
    now = now or datetime.now(timezone.utc)
    result = {"journal": [], "watch_logs": []}
    journal = root / "journal"
    if journal_days is not None and not replay_open and journal.is_dir():
        cutoff = now - timedelta(days=journal_days)
        pending = _pending_ids(root)
        for path in sorted(journal.iterdir()):
            if not _NAME_RE.fullmatch(path.name) or path.is_symlink():
                continue
            request_id = path.name.split("-", 1)[1][:-5]
            entry = _read(path)
            request, reply = entry.get("request"), entry.get("reply")
            seq = entry.get("commit_seq")
            try:
                acknowledged = parse_time(entry.get("acknowledged_at"))
            except (TypeError, ValueError):
                continue
            if (
                request_id not in pending
                and isinstance(request, dict)
                and request.get("request_id") == request_id
                and isinstance(reply, dict)
                and reply.get("request_id") == request_id
                and type(reply.get("ok")) is bool
                and type(seq) is int
                and 0 < seq <= backed_up_through
                and reply.get("commit_seq") == seq
                and acknowledged < cutoff
            ):
                result["journal"].append(
                    {"name": path.name, "acknowledged_at": entry["acknowledged_at"], "reason": "journal_days"}
                )
    watches = root / "watches" if watch_root is None else Path(watch_root)
    if watch_log_days is not None and watches.is_dir():
        cutoff = (now - timedelta(days=watch_log_days)).timestamp()
        for path in sorted(watches.iterdir()):
            if not _WATCH_RE.fullmatch(path.name) or path.is_symlink():
                continue
            try:
                old = path.stat().st_mtime < cutoff
            except OSError:
                continue
            if old and _ended(_read(path.with_suffix(".json"))):
                result["watch_logs"].append({"name": path.name, "reason": "watch_log_days"})
    return result


def apply(root, journal_days, watch_log_days, replay_open=False, now=None, *, backed_up_through=0, watch_root=None):
    """Lock the spool and watches, recheck, then remove eligible local files."""
    root = Path(root)
    watches = root / "watches" if watch_root is None else Path(watch_root)
    lock_directories = (root / "spool", watches) if watch_log_days is not None else (root / "spool",)
    descriptors = []
    try:
        for directory in lock_directories:
            if directory.is_dir():
                fd = os.open(directory / ".lock", os.O_CREAT | os.O_RDWR, 0o600)
                fcntl.flock(fd, fcntl.LOCK_EX)
                descriptors.append(fd)
        result = plan(
            root,
            journal_days,
            watch_log_days,
            replay_open,
            now,
            backed_up_through=backed_up_through,
            watch_root=watches,
        )
        for category, directory in (("journal", root / "journal"), ("watch_logs", watches)):
            for item in result[category]:
                (directory / item["name"]).unlink()
            if result[category]:
                fsync_directory(directory)
        return result
    finally:
        for fd in reversed(descriptors):
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
