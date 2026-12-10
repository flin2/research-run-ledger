# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Restore a backup and verify it in isolation."""

from pathlib import Path
import sqlite3
import tempfile

from rrun.codes import LedgerError
from rrun.common.config import state_dir
from rrun.common.output import render_result
from rrun.sites.config import expanded_store_path, load_ledger_config
from rrun.store.restore import restorable_point, restore_live, restore_to, select_backup


def restore(args):
    config = load_ledger_config()
    if config.values["store"]["home"] != "local":
        raise LedgerError("restore_store_not_local", "restore requires the store home machine")
    root = expanded_store_path(config).resolve()
    try:
        if args.command == "restore" and args.to is None:
            result = restore_live(root, config.values["backup"]["targets"], args.backup)
            result.update(
                restorable_point(root, state_dir(), config.values["backup"]["targets"], result["restored_commit_seq"])
            )
            return result
        selected = select_backup(root, config.values["backup"]["targets"], args.backup)
        if args.command == "backup":
            with tempfile.TemporaryDirectory(prefix="rrun-verify-") as directory:
                result = restore_to(selected, Path(directory) / "store")
            result.pop("store_dir")
            result["verified"] = True
            return result
        destination = Path(args.to).expanduser().absolute()
        if (
            destination.resolve() == root
            or root in destination.resolve().parents
            or destination.resolve() in root.parents
        ):
            raise ValueError("restore destination overlaps the live store")
        result = restore_to(selected, destination, config.values["backup"]["targets"])
        result.update(restorable_point(root, state_dir(), config.values["backup"]["targets"], result["commit_seq"]))
        return result
    except (OSError, ValueError, sqlite3.Error) as exc:
        raise LedgerError("restore_failed", "backup restore failed: {}".format(exc)) from exc


def add_commands(subparsers, options):
    parent = subparsers.add_parser("restore", epilog="rrun restore --to /home/alice/restored-ledger")
    options(parent)
    parent.add_argument("backup", nargs="?")
    parent.add_argument("--to")
    parent.set_defaults(handler=restore, renderer=render_result)
