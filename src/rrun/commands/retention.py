# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Plan and apply retention on the local store and client state."""

from contextlib import ExitStack, closing
from datetime import datetime, timezone
import fcntl
import sqlite3

from rrun.client import retention as client_retention
from rrun.codes import LedgerError
from rrun.common.config import state_dir
from rrun.common.output import render_result
from rrun.common.sites import ABSENT
from rrun.sites.config import expanded_store_path, load_ledger_config
from rrun.store import retention as store_retention
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path


def _days(config, name):
    value = config.values["retention"][name]
    return None if value is ABSENT else value


def retention(args):
    config = load_ledger_config()
    home = config.values["store"]["home"]
    if home != "local":
        raise LedgerError(
            "retention_store_not_local",
            "retention requires the store home machine",
            fix=f"run rrun retention {args.retention_command} on {home}",
        )
    root = expanded_store_path(config)
    db = root / "store.sqlite3"
    now = datetime.now(timezone.utc)
    applying = args.retention_command == "apply"
    with ExitStack() as stack:
        connection = None
        if db.is_file():
            if applying:
                try:
                    stack.enter_context(FileLock(maintenance_lock_path(root), fcntl.LOCK_EX, nonblocking=True))
                except BlockingIOError as exc:
                    raise LedgerError("maintenance", "store maintenance is in progress") from exc
            if install_marker_path(root).exists():
                raise LedgerError("maintenance", "store installation needs to be resumed")
            mode = "rw" if applying else "ro"
            connection = stack.enter_context(
                closing(sqlite3.connect(db.resolve().as_uri() + "?mode=" + mode, uri=True, isolation_level=None))
            )
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
        replay_open = connection is None or bool(
            connection.execute("SELECT 1 FROM replay_window WHERE closed_at IS NULL").fetchone()
        )
        store = {"replies": [], "runs": []}
        backed_up_through = 0
        if connection is not None:
            backup = connection.execute(
                "SELECT commit_seq FROM backups WHERE verified_at IS NOT NULL AND pruned_at IS NULL "
                "ORDER BY created_at DESC, commit_seq DESC LIMIT 1"
            ).fetchone()
            if backup is not None:
                backed_up_through = backup["commit_seq"]
            operation = store_retention.apply if applying else store_retention.plan
            store = operation(connection, _days(config, "reply_days"), now)
        operation = client_retention.apply if applying else client_retention.plan
        client = operation(
            state_dir(),
            _days(config, "journal_days"),
            _days(config, "watch_log_days"),
            replay_open,
            now,
            backed_up_through=backed_up_through,
        )
    return {name: {"items": items, "count": len(items)} for name, items in {**store, **client}.items()}


def add_commands(subparsers, options):
    """Register the retention commands."""
    parent = subparsers.add_parser("retention", epilog="rrun retention plan")
    options(parent)
    children = parent.add_subparsers(dest="retention_command")
    for name in ("plan", "apply"):
        child = children.add_parser(name, epilog=f"rrun retention {name}")
        options(child)
        child.set_defaults(handler=retention, renderer=render_result)
