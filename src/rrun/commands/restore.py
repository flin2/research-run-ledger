# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Restore a backup and verify it in isolation."""

from contextlib import closing, contextmanager, nullcontext
import fcntl
import os
from pathlib import Path
import sqlite3
import tempfile

from rrun.codes import LedgerError
from rrun.client._files import ensure_directory
from rrun.commands.home_ops import matches_live_store, require_operation_home, run_on_ledgers
from rrun.common.output import ToolError, render_result
from rrun.model.ids import is_store_id
from rrun.sites.config import load_ledger_config, managed_bindings, managed_directory, resolve_ledger
from rrun.sites.project import LedgerBinding, bound_ledger, current_project, is_ledger_name, remember_binding
from rrun.store import open_ledger_database
from rrun.store.handover import Handover
from rrun.store.locks import FileLock
from rrun.store.restore import restorable_point, restore_live, restore_to, select_backup


def restore(args):
    config = load_ledger_config()
    require_operation_home(args, config, "restore_store_not_local", "restore requires the store home machine")
    if args.command == "backup":
        verify_file = args.backup is not None and Path(args.backup).is_file()
        return run_on_ledgers(args, config, lambda ledger: _verify(args, ledger), allow_missing_database=verify_file)
    project = current_project() if getattr(args, "ledger", None) != "default" else None
    ledger, store_id = _restore_ledger(args, config, project)
    root = ledger.path.resolve()
    targets = ledger.backup["targets"]
    default = ledger.expected_store_id is None
    try:
        if args.to is None:
            result = _restore_live(config, ledger, args.backup, store_id)
            binding = bound_ledger(project, getattr(args, "ledger", None), config.state_dir)
            if binding is not None and binding.name == ledger.name and binding.id == store_id:
                remember_binding(config.state_dir, project, binding)
            result.update(restorable_point(root, ledger.state_dir, targets, result["restored_commit_seq"]))
            return result
        destination = Path(args.to).expanduser().absolute()
        _check_destination(config, root, destination)
        selected = select_backup(root, targets, args.backup, expected_store_id=store_id, default_ledger=default)
        result = restore_to(selected, destination, targets, expected_store_id=store_id)
        result.update(restorable_point(root, ledger.state_dir, targets, result["commit_seq"]))
        return result
    except (OSError, ValueError, sqlite3.Error) as exc:
        raise LedgerError("restore_failed", "backup restore failed: {}".format(exc)) from exc


def _restore_ledger(args, config, project):
    selector = getattr(args, "ledger", None)
    store_id = getattr(args, "store_id", None)
    if store_id is not None and not is_store_id(store_id):
        raise ToolError("usage", "--store-id requires 32 lowercase hexadecimal characters", exit_class="usage")
    binding = bound_ledger(project, selector, config.state_dir)
    if binding is not None:
        if store_id is not None and store_id != binding.id:
            raise LedgerError(
                "ledger_mismatch", f"--store-id differs from the project binding {binding.directory_name}"
            )
        return resolve_ledger(config, project=project, binding=binding), binding.id
    if selector in (None, "default"):
        return resolve_ledger(config, "default"), store_id
    name, _, suffix = selector.rpartition("-")
    explicit = is_store_id(suffix) and is_ledger_name(name)
    if store_id is None:
        if explicit:
            ledger = resolve_ledger(config, selector, use_project=False)
            if selector == ledger.path.name:
                return ledger, ledger.expected_store_id
        raise ToolError(
            "usage", "restoring a project ledger requires --store-id or a pinned ledger", exit_class="usage"
        )
    if explicit and store_id == suffix:
        binding = LedgerBinding(name, suffix)
    elif is_ledger_name(selector):
        binding = LedgerBinding(selector, store_id)
        managed = managed_directory(config)
        if explicit and (managed / selector).is_dir() and not (managed / binding.directory_name).is_dir():
            raise LedgerError("ledger_mismatch", f"--store-id differs from the ledger selector {selector}")
    elif explicit:
        raise LedgerError("ledger_mismatch", f"--store-id differs from the ledger selector {selector}")
    else:
        raise ToolError("usage", "--ledger requires default, NAME or NAME-ID", exit_class="usage")
    return resolve_ledger(config, binding=binding), binding.id


def _verify(args, ledger):
    try:
        selected = select_backup(
            ledger.path.resolve(), ledger.backup["targets"], args.backup, expected_store_id=ledger.expected_store_id
        )
        with tempfile.TemporaryDirectory(prefix="rrun-verify-") as directory:
            result = restore_to(selected, Path(directory) / "store", expected_store_id=ledger.expected_store_id)
        result.pop("store_dir")
        result["verified"] = True
        return result
    except (OSError, ValueError, sqlite3.Error) as exc:
        raise LedgerError("restore_failed", "backup restore failed: {}".format(exc)) from exc


def _check_destination(config, root, destination):
    resolved = destination.resolve()
    default = resolve_ledger(config, "default").path.resolve()
    for live in (root, default):
        if resolved.is_relative_to(live) or live.is_relative_to(resolved):
            raise ValueError("restore destination overlaps the live store")
    managed = managed_directory(config, require_home=False)
    if destination.is_relative_to(managed) or resolved.is_relative_to(managed.resolve()):
        raise ValueError("restore destination is inside the managed ledger directory")
    if ".rrun" in destination.parts or ".rrun" in resolved.parts:
        raise ValueError("restore destination is inside a .rrun directory")


def _existing_lock(path):
    if path.is_file():
        return FileLock(path, fcntl.LOCK_EX, create_parent=False)
    return nullcontext()


def _refuse_duplicate(root, store_id):
    if matches_live_store(root, store_id):
        raise LedgerError("ledger_mismatch", f"store ID {store_id} is already live at {root}")


def _restore_live(config, ledger, name, store_id):
    if ledger.in_project:
        handover = Handover(ledger.state_dir)
        with handover.locked():
            handover.require_repair_complete()
            return _restore_in_project(ledger, name, store_id)
    managed = managed_directory(config)
    create_lock = managed / ".create.lock"
    root = ledger.path
    if ledger.expected_store_id is None:

        @contextmanager
        def guard_default(prepared):
            # A first managed restore appearing after this check must take our default restore lock.
            with _existing_lock(create_lock):
                bindings = managed_bindings(managed)
                if bindings:
                    with closing(open_ledger_database(prepared, None, mode="ro")) as connection:
                        source_id = connection.execute("SELECT store_id FROM meta WHERE singleton = 1").fetchone()[0]
                    for binding in bindings:
                        if binding.id == source_id:
                            _refuse_duplicate(managed / binding.directory_name, source_id)
                yield

        return restore_live(
            root.resolve(),
            ledger.backup["targets"],
            name,
            expected_store_id=store_id,
            default_ledger=True,
            install_guard=guard_default,
        )

    default = resolve_ledger(config, "default").path
    managed.mkdir(parents=True, exist_ok=True)
    # Publish the managed lock before looking for the default lock. Both sides then acquire default before managed.
    if not create_lock.exists():
        create_lock.touch(mode=0o600)
    with _existing_lock(default / "restore.lock"), FileLock(create_lock, fcntl.LOCK_EX, create_parent=False):
        database = root / "store.sqlite3"
        if root.is_symlink() or database.is_symlink():
            raise LedgerError("ledger_mismatch", f"managed ledger {root} uses a symbolic link")
        for binding in managed_bindings(managed):
            other = managed / binding.directory_name
            if other == root:
                continue
            if binding.id == store_id:
                _refuse_duplicate(other, store_id)
            elif binding.name == ledger.name and not database.is_file() and matches_live_store(other, binding.id):
                raise LedgerError(
                    "ledger_mismatch", f"managed ledger name {binding.name!r} now belongs to {binding.id}"
                )
        _refuse_duplicate(default, store_id)
        new_root = not root.exists()
        try:
            return restore_live(root.resolve(), ledger.backup["targets"], name, expected_store_id=store_id)
        except (OSError, ValueError, sqlite3.Error, LedgerError):
            lock = root / "restore.lock"
            if new_root and root.is_dir() and set(root.iterdir()) == {lock}:
                lock.unlink()
                root.rmdir()
            raise


def _restore_in_project(ledger, name, store_id):
    root = ledger.path
    ensure_directory(root.parent)
    descriptor = os.open(root.parent, os.O_RDONLY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        if root.is_symlink() or (root / "store.sqlite3").is_symlink():
            raise LedgerError("ledger_mismatch", f"in-project ledger {root} uses a symbolic link")
        new_root = not root.exists()
        try:
            return restore_live(
                root.resolve(), ledger.backup["targets"], name, expected_store_id=store_id, in_project=True
            )
        except (OSError, ValueError, sqlite3.Error, LedgerError):
            if new_root and root.is_dir():
                entries = set(root.iterdir())
                restore_files = {root / "restore.lock", root / ".gitignore"}
                if entries <= restore_files:
                    for entry in entries:
                        entry.unlink()
                    root.rmdir()
            raise
    finally:
        os.close(descriptor)


def add_commands(subparsers, options):
    parent = subparsers.add_parser(
        "restore",
        epilog="rrun restore --to /home/alice/restored-ledger\n"
        "rrun restore --ledger example-project --store-id 89abcdef0123456789abcdef01234567",
    )
    options(parent)
    parent.add_argument("backup", nargs="?")
    parent.add_argument("--to")
    parent.add_argument("--store-id", metavar="ID", help="require the restored database to have this store ID")
    parent.set_defaults(handler=restore, renderer=render_result)
