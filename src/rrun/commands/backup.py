# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Commands for creating and inspecting home-store backups."""

from datetime import datetime, timedelta, timezone
import fcntl
import sqlite3

from rrun.codes import LedgerError
from rrun.common.output import render_result
from rrun.sites.config import expanded_store_path, load_ledger_config
from rrun.store import Store
from rrun.store.backup import create_dir_backup, create_remote_backup, prune_dir_backups
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.schema import parse_time


def backup(args):
    config = load_ledger_config()
    home = config.values["store"]["home"]
    if home != "local":
        raise LedgerError(
            "backup_store_not_local",
            "backup requires the store home machine",
            fix=f"run rrun backup {args.backup_command} on {home}",
        )
    root = expanded_store_path(config)
    policy = config.values["backup"]
    if args.backup_command == "list":
        return list_backups(root, policy)
    with Store(root):
        pass
    result = {"targets": [], "rclone_manifests": "copied during backup create"}
    with FileLock(root / "backup.lock", fcntl.LOCK_EX), FileLock(maintenance_lock_path(root), fcntl.LOCK_SH):
        if install_marker_path(root).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        for target in policy["targets"]:
            try:
                create = create_dir_backup if target.startswith("dir:") else create_remote_backup
                row = create(root, target)
                row["pruned"] = prune_dir_backups(root, target, policy["keep"])
                result["targets"].append(row)
            except (OSError, ValueError, sqlite3.Error) as exc:
                raise LedgerError("backup_failed", f"backup for {target} failed: {exc}", result=result) from exc
    return result


def list_backups(root, policy):
    database = root / "store.sqlite3"
    items = []
    now = datetime.now(timezone.utc)
    with FileLock(maintenance_lock_path(root), fcntl.LOCK_SH):
        if install_marker_path(root).exists():
            raise LedgerError("maintenance", "store installation needs to be resumed")
        connection = None
        try:
            if database.is_file():
                connection = sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)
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
        child = children.add_parser(name, epilog=f"rrun backup {name}")
        options(child)
        child.set_defaults(handler=backup, renderer=render_result)
    from rrun.commands.restore import restore

    child = children.add_parser("verify", epilog="rrun backup verify")
    options(child)
    child.add_argument("backup", nargs="?")
    child.set_defaults(handler=restore, renderer=render_result)
