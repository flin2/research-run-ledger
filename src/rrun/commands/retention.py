# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Plan and apply retention on the local store and client state."""

from contextlib import ExitStack, closing
from datetime import datetime, timezone
import fcntl
import sqlite3

from rrun.client import retention as client_retention
from rrun.client.machine import client_identity, host_identity
from rrun.codes import LedgerError
from rrun.commands.home_ops import require_operation_home, run_on_ledgers
from rrun.common.output import render_result
from rrun.common.sites import ABSENT
from rrun.sites.config import load_ledger_config, store_home
from rrun.store import open_ledger_database, require_ledger_database
from rrun.store import retention as store_retention
from rrun.store.handover import Handover, check_conflict
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path


def _days(config, name):
    value = config.values["retention"][name]
    return None if value is ABSENT else value


def retention(args):
    config = load_ledger_config()
    home = store_home(config)
    require_operation_home(
        args,
        config,
        "retention_store_not_local",
        "retention requires the store home machine",
        fix=f"run rrun retention {args.retention_command} on {home}",
    )
    return run_on_ledgers(args, config, lambda ledger: _retention(args, config, ledger))


def _retention(args, config, ledger):
    root = ledger.path
    db = root / "store.sqlite3"
    expected_store_id = ledger.expected_store_id
    if expected_store_id is not None:
        require_ledger_database(db, expected_store_id)
    now = datetime.now(timezone.utc)
    applying = args.retention_command == "apply"
    with ExitStack() as stack:
        before_write = None
        if ledger.in_project:
            check_conflict(root)
            if applying:
                handover = Handover(ledger.state_dir)
                stack.enter_context(handover.locked())
                client_id = client_identity(ledger.state_dir, host_identity())

                def before_write(connection):
                    check_conflict(root)
                    handover.check(connection, client_id)

        connection = None
        if expected_store_id is not None or db.is_file():
            if applying:
                try:
                    stack.enter_context(
                        FileLock(
                            maintenance_lock_path(root),
                            fcntl.LOCK_EX,
                            nonblocking=True,
                            create_parent=expected_store_id is None,
                        )
                    )
                except BlockingIOError as exc:
                    raise LedgerError("maintenance", "store maintenance is in progress") from exc
            if install_marker_path(root).exists():
                raise LedgerError("maintenance", "store installation needs to be resumed")
            mode = "rw" if applying else "ro"
            connection = stack.enter_context(
                closing(open_ledger_database(db, expected_store_id, mode=mode, isolation_level=None))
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
            if applying:
                store = store_retention.apply(connection, _days(config, "reply_days"), now, before_write=before_write)
            else:
                store = store_retention.plan(connection, _days(config, "reply_days"), now)
        operation = client_retention.apply if applying else client_retention.plan
        watch_log_days = _days(config, "watch_log_days")
        if getattr(args, "all_ledgers", False) and expected_store_id is not None:
            watch_log_days = None
        client = operation(
            ledger.state_dir,
            _days(config, "journal_days"),
            watch_log_days,
            replay_open,
            now,
            backed_up_through=backed_up_through,
            watch_root=config.state_dir / "watches",
        )
    return {name: {"items": items, "count": len(items)} for name, items in {**store, **client}.items()}


def add_commands(subparsers, options):
    """Register the retention commands."""
    parent = subparsers.add_parser("retention", epilog="rrun retention plan")
    options(parent)
    children = parent.add_subparsers(dest="retention_command")
    for name in ("plan", "apply"):
        child = children.add_parser(name, epilog=f"rrun retention {name}\nrrun retention {name} --all-ledgers")
        options(child)
        child.add_argument("--all-ledgers", action="store_true")
        child.set_defaults(handler=retention, renderer=render_result)
