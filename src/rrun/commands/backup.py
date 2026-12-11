# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Commands for creating and inspecting home-store backups."""

from contextlib import closing, contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
import fcntl
import sqlite3

from rrun.client.machine import client_identity, host_identity
from rrun.codes import LedgerError
from rrun.commands.home_ops import require_operation_home, run_on_ledgers
from rrun.common.output import render_result
from rrun.sites.config import load_ledger_config, store_home
from rrun.store import Store, open_ledger_database, require_ledger_database
from rrun.store.backup import create_dir_backup, create_remote_backup, prune_dir_backups
from rrun.store.handover import Handover, check_conflict
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.schema import parse_time


def backup(args):
    config = load_ledger_config()
    home = store_home(config)
    require_operation_home(
        args,
        config,
        "backup_store_not_local",
        "backup requires the store home machine",
        fix=f"run rrun backup {args.backup_command} on {home}",
    )
    return run_on_ledgers(args, config, lambda ledger: _backup(args, ledger))


def _backup(args, ledger):
    root = ledger.path
    policy = ledger.backup
    expected_store_id = ledger.expected_store_id
    if ledger.in_project:
        check_conflict(root)
    if args.backup_command == "list":
        return list_backups(root, policy, expected_store_id=expected_store_id)
    handover = Handover(ledger.state_dir) if ledger.in_project else None
    write_guard = _backup_write_guard(ledger, handover) if handover else None
    if write_guard is None:
        with Store(root, expected_store_id=expected_store_id):
            pass
    result = {"targets": [], "rclone_manifests": "copied during backup create"}
    with (
        handover.locked() if handover else nullcontext(),
        FileLock(root / "backup.lock", fcntl.LOCK_EX, create_parent=expected_store_id is None),
        FileLock(maintenance_lock_path(root), fcntl.LOCK_SH, create_parent=expected_store_id is None),
    ):
        if install_marker_path(root).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        if write_guard is not None:
            with closing(open_ledger_database(root / "store.sqlite3", expected_store_id)) as connection:
                with write_guard(connection):
                    pass
        for target in policy["targets"]:
            try:
                create = create_dir_backup if target.startswith("dir:") else create_remote_backup
                row = create(
                    root,
                    target,
                    expected_store_id=expected_store_id,
                    base_target=ledger.store_config.backup_bases.get(target),
                    write_guard=write_guard,
                )
                row["pruned"] = prune_dir_backups(
                    root,
                    target,
                    policy["keep"],
                    expected_store_id=expected_store_id,
                    preserve_missing=ledger.in_project,
                    write_guard=write_guard,
                )
                result["targets"].append(row)
            except (OSError, ValueError, sqlite3.Error) as exc:
                raise LedgerError("backup_failed", f"backup for {target} failed: {exc}", result=result) from exc
    return result


def _backup_write_guard(ledger, handover):
    client_id = client_identity(ledger.state_dir, host_identity())

    @contextmanager
    def guard(connection):
        with connection:
            check_conflict(ledger.path)
            connection.row_factory = sqlite3.Row
            connection.execute("BEGIN IMMEDIATE")
            handover.check(connection, client_id)
            yield

    return guard


def list_backups(root, policy, *, expected_store_id=None):
    database = root / "store.sqlite3"
    items = []
    now = datetime.now(timezone.utc)
    if expected_store_id is not None:
        require_ledger_database(database, expected_store_id)
    with FileLock(maintenance_lock_path(root), fcntl.LOCK_SH, create_parent=expected_store_id is None):
        if install_marker_path(root).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        connection = None
        try:
            if expected_store_id is not None or database.is_file():
                connection = open_ledger_database(database, expected_store_id, mode="ro")
                connection.row_factory = sqlite3.Row
            for target in policy["targets"]:
                backups = []
                pending = []
                if connection:
                    backups = [
                        dict(row)
                        for row in connection.execute(
                            "SELECT name, created_at, commit_seq, size, verified_at FROM backups "
                            "WHERE target = ? AND pruned_at IS NULL ORDER BY created_at DESC, name DESC",
                            (target,),
                        )
                    ]
                    pending = [
                        row[0]
                        for row in connection.execute(
                            "SELECT digest FROM manifests m WHERE NOT EXISTS (SELECT 1 FROM manifest_copies c "
                            "WHERE c.digest = m.digest AND c.location_kind = 'backup_target' AND c.location = ? "
                            "AND c.verified_at IS NOT NULL AND c.released_at IS NULL) ORDER BY digest",
                            (target,),
                        )
                    ]
                for row in backups:
                    row["verified"] = row["verified_at"] is not None
                verified = [row for row in backups if row["verified"]]
                last = max((row["verified_at"] for row in verified), default=None)
                warning = None
                if last is None:
                    warning = "no verified backup"
                elif now - parse_time(last) > timedelta(hours=policy["warn_after_hours"]):
                    warning = "newest verified backup is stale"
                items.append(
                    {
                        "target": target,
                        "backups": backups,
                        "pending_manifests": pending,
                        "warning": warning,
                        "manifest_schedule": "next backup create" if target.startswith("rclone:") else "on arrival",
                    }
                )
        finally:
            if connection is not None:
                connection.close()
    return {"targets": items}


def add_commands(subparsers, options):
    """Register backup creation and listing."""
    parent = subparsers.add_parser("backup", epilog="rrun backup list")
    options(parent)
    children = parent.add_subparsers(dest="backup_command")
    for name in ("create", "list"):
        examples = f"rrun backup {name}"
        if name == "create":
            examples += "\nrrun backup create --all-ledgers"
        child = children.add_parser(name, epilog=examples)
        options(child)
        if name == "create":
            child.add_argument("--all-ledgers", action="store_true")
        child.set_defaults(handler=backup, renderer=render_result)
    from rrun.commands.restore import restore

    child = children.add_parser("verify", epilog="rrun backup verify\nrrun backup verify --all-ledgers")
    options(child)
    child.add_argument("--all-ledgers", action="store_true")
    child.add_argument("backup", nargs="?")
    child.set_defaults(handler=restore, renderer=render_result)
