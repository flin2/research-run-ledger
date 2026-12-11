# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Create, bind and inspect project ledgers."""

import argparse
from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
import fcntl
import os
from pathlib import Path
import sqlite3
import tempfile

from rrun.client._files import ensure_directory, fsync_directory, read_json_object
from rrun.client.transport import home_ledger_command
from rrun.codes import LedgerError
from rrun.commands.admin import _result, build_client
from rrun.common.checkpoints import checkpoint
from rrun.common.output import ToolError, list_result, render_result
from rrun.model.ids import is_store_id
from rrun.sites.config import (
    load_ledger_config,
    managed_bindings,
    managed_directory,
    remote_ledger_rows,
    remote_store_transport,
    resolve_ledger,
    store_home,
)
from rrun.sites.project import (
    LEGACY_PROJECT_FILENAME,
    PROJECT_FILENAME,
    LedgerBinding,
    current_project,
    find_project,
    forget_binding,
    ignore_ledger_directory,
    is_ledger_name,
    project_file,
    project_ledger_root,
    remember_binding,
    rewrite_project_binding,
)
from rrun.store import Store, open_ledger_database, require_ledger_database
from rrun.store.handover import check_conflict
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.serve import check_recovery_project


_OPTIONAL_HOME_ERRORS = {"store_unreachable", "store_too_old", "site_unknown"}


def _create_local(directory: Path, name: str, *, in_project: bool = False) -> LedgerBinding:
    if not is_ledger_name(name):
        raise ToolError("usage", "a ledger name must be a project key other than 'default'", exit_class="usage")
    if in_project:
        ensure_directory(directory)
    elif any(binding.name == name for binding in managed_bindings(directory)):
        raise ToolError(
            "usage",
            f"managed ledger name {name!r} is already taken",
            exit_class="usage",
            fix=f"rrun ledger ls. To finish an interrupted creation, run rrun ledger init --name {name} --store-id ID",
        )
    with tempfile.TemporaryDirectory(prefix=".creating-", dir=directory) as temporary:
        store_path = Path(temporary) / "store"
        if in_project:
            store_path.mkdir(mode=0o700)
            ignore_ledger_directory(store_path)
        with Store(store_path) as store:
            binding = LedgerBinding(name, store.store_id)
        fsync_directory(store_path)
        destination = directory / binding.directory_name
        if os.path.lexists(destination):
            raise LedgerError("ledger_mismatch", f"the new ledger's directory {destination} already exists")
        store_path.rename(destination)
        fsync_directory(directory)
    return binding


def _identity(binding: LedgerBinding) -> dict:
    return {"name": binding.name, "id": binding.id}


@contextmanager
def _project_for_update():
    root = find_project(Path.cwd()).root
    descriptor = os.open(root, os.O_RDONLY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield find_project(root)
    finally:
        os.close(descriptor)


def _require_no_selector(args):
    if args.ledger is not None:
        raise ToolError("usage", f"ledger {args.ledger_command} takes no --ledger option", exit_class="usage")


def _create(config, home, name, managed):
    if managed is not None:
        return _create_local(managed, name)
    if not is_ledger_name(name):
        raise ToolError("usage", "a ledger name must be a project key other than 'default'", exit_class="usage")
    identity = home_ledger_command(config, home, "create", name, "--home-only").get("ledger")
    if not isinstance(identity, dict) or identity.get("name") != name or not is_store_id(identity.get("id")):
        raise LedgerError("store_unreachable", f"rrun on {home} returned an invalid ledger identity")
    return LedgerBinding(name, identity["id"])


@contextmanager
def _managed_update(config, home, *, creating):
    if home != "local":
        yield None
        return
    managed = managed_directory(config)
    if creating:
        ensure_directory(managed)
    elif not managed.is_dir():
        raise LedgerError("ledger_missing", f"managed ledger directory {managed} does not exist")
    # Local recovery and registration share this lock with home-side SSH registrations.
    with FileLock(managed / ".create.lock", fcntl.LOCK_EX, create_parent=False):
        yield managed


def create(args):
    _require_no_selector(args)
    config = load_ledger_config()
    home = store_home(config)
    if getattr(args, "home_only", False):
        managed_directory(config)
    with _managed_update(config, home, creating=True) as managed:
        return {"ledger": _identity(_create(config, home, args.name, managed))}


def _earlier_runs(config, home, project_id):
    if home != "local":
        result = home_ledger_command(config, home, "ls", "--project-id", project_id)
        count = result.get("earlier_default_runs")
        if type(count) is not int or count < 0:
            raise LedgerError("store_unreachable", f"rrun on {home} returned an invalid earlier run count")
        return count
    default = resolve_ledger(config, "default", require_local=True)
    database = default.path / "store.sqlite3"
    if not database.is_file():
        return 0
    with closing(open_ledger_database(database, None, mode="ro")) as connection:
        return connection.execute("SELECT COUNT(*) FROM runs WHERE project_id = ?", (project_id,)).fetchone()[0]


def _join_project(config, path, project):
    if not path.is_dir():
        raise LedgerError("ledger_missing", f"project directory {path} does not exist")
    other = find_project(path)
    if other.ledger is None:
        raise LedgerError("ledger_missing", f"project at {other.root} has no ledger binding")
    joined = resolve_ledger(config, project=other)
    binding = other.ledger
    if joined.in_project:
        return replace(binding, path=os.path.relpath(joined.path.parent, project_ledger_root(project)))
    return binding


def _project_path(value):
    candidate = Path(value).expanduser()
    if "/" in value or value in (".", "..") or (candidate.is_dir() and project_file(candidate).exists()):
        return candidate
    return None


def _in_project_binding(args, project):
    relative_base = ".rrun/ledgers"
    directory = project_ledger_root(project) / relative_base
    if args.store_id is None:
        name = project.key if args.name is None else args.name
        binding = _create_local(directory, name, in_project=True)
    else:
        matches = [
            binding
            for binding in managed_bindings(directory)
            if binding.id == args.store_id and args.name in (None, binding.name)
        ]
        if len(matches) != 1:
            raise LedgerError("ledger_missing", f"no unique in-project ledger has store ID {args.store_id}")
        binding = matches[0]
    return replace(binding, path=relative_base)


def _binding_to_init(args, config, home, project, managed):
    name = project.key if args.name is None else args.name
    if args.join is not None:
        joined = resolve_ledger(config, args.join, use_project=False)
        return LedgerBinding(joined.name, joined.expected_store_id)
    if args.store_id is not None:
        if args.name is None:
            bindings = (
                managed_bindings(managed)
                if managed is not None
                else [LedgerBinding(row["name"], row["id"]) for row in remote_ledger_rows(config, home)]
            )
            matches = [binding for binding in bindings if binding.id == args.store_id]
            if not matches:
                raise LedgerError("ledger_missing", f"no managed ledger has store ID {args.store_id}")
            if len(matches) > 1:
                raise ToolError("usage", "multiple ledgers have this store ID; specify --name", exit_class="usage")
            return matches[0]
        return LedgerBinding(name, args.store_id)
    return _create(config, home, name, managed)


def _recover(client, config, ledger, project):
    report = client.flush()
    location = f"{ledger.name}-{ledger.expected_store_id}"
    if report.stopped or report.remaining:
        if report.stopped_code == "store_too_old" and report.stopped_error is not None:
            _result({"ok": False, "error": report.stopped_error})
        raise LedgerError(
            report.stopped_code or "dependency_missing",
            report.stopped or "pending writes remain before ledger recovery",
            fix=f"inspect rrun --ledger {location} repair spool and retry",
        )
    values = {"project_id": project.id, "key": project.key}
    try:
        if ledger.home == "local":
            check_recovery_project(ledger.path, ledger.expected_store_id, project.id)
            return _result(client.write("project.register", values))
        client.transport = remote_store_transport(config, ledger, recovery_project_id=project.id)
        # Guarded registrations must be resumed under the same guard after a lost reply.
        for path in sorted((client.state_dir / "register").glob("*.json")):
            request = read_json_object(path)
            if request.get("op") == "project.register" and request.get("args") == values:
                return _result(client.register("project.register", {}, request_id=request["request_id"]))
        return _result(client.register("project.register", values))
    except LedgerError as exc:
        if exc.code == "project_bound":
            join = "PATH" if ledger.in_project else location
            raise ToolError("usage", exc.message, exit_class="usage", fix=f"rrun ledger init --join {join}") from exc
        raise


def init(args):
    _require_no_selector(args)
    if args.join is not None and args.name is not None:
        raise ToolError("usage", "--name cannot be combined with --join", exit_class="usage")
    if args.join is not None and args.store_id is not None:
        raise ToolError("usage", "--store-id cannot be combined with --join", exit_class="usage")
    if args.join == "default":
        raise ToolError("usage", "use ledger unbind to select the default ledger", exit_class="usage")
    if args.name is not None and not is_ledger_name(args.name):
        raise ToolError("usage", "a ledger name must be a project key other than 'default'", exit_class="usage")
    if args.store_id is not None and not is_store_id(args.store_id):
        raise ToolError("usage", "--store-id requires 32 lowercase hexadecimal characters", exit_class="usage")
    config = load_ledger_config()
    home = store_home(config)
    with _project_for_update() as project:
        creating = args.join is None and args.store_id is None
        if creating and project.ledger is not None:
            raise LedgerError("project_bound", f"project already uses ledger {project.ledger.directory_name}")
        legacy = project_file(project.root).name == LEGACY_PROJECT_FILENAME
        joined_path = _project_path(args.join) if args.join is not None else None
        joined = _join_project(config, joined_path, project) if joined_path is not None else None
        in_project = args.in_project or (joined is not None and joined.path is not None)
        try:
            earlier = _earlier_runs(config, home, project.id)
        except (LedgerError, ToolError) as exc:
            if not in_project or home == "local" or exc.code not in _OPTIONAL_HOME_ERRORS:
                raise
            earlier = None
        update = nullcontext() if in_project else _managed_update(config, home, creating=creating)
        with update as managed:
            if args.in_project:
                binding = _in_project_binding(args, project)
            elif joined is not None:
                binding = joined
            else:
                binding = _binding_to_init(args, config, home, project, managed)
            if creating:
                checkpoint("ledger.created")
            if project.ledger is not None and project.ledger != binding:
                raise LedgerError("project_bound", f"project already uses ledger {project.ledger.directory_name}")
            ledger = resolve_ledger(config, project=project, binding=binding)
            client = build_client(args, config, ledger)
            bind_lock = (
                FileLock(ledger.path / ".bind.lock", fcntl.LOCK_EX, create_parent=False)
                if ledger.in_project
                else nullcontext()
            )
            try:
                with bind_lock:
                    registration = (
                        _recover(client, config, ledger, project)
                        if args.store_id is not None
                        else _result(client.write("project.register", {"project_id": project.id, "key": project.key}))
                    )
            except LedgerError as exc:
                if args.join is not None and exc.code == "project_key_taken":
                    exc.fix = f"run rrun ledger init --join LEDGER with a ledger where key {project.key!r} is available"
                raise
            checkpoint("ledger.registered")
        rewrite_project_binding(project, binding)
        remember_binding(config.state_dir, project, binding)
    instructions = []
    if legacy:
        instructions.append(f"Remove {LEGACY_PROJECT_FILENAME} and commit its removal with {PROJECT_FILENAME}.")
    if earlier:
        instructions.append(f"Use --ledger default for the {earlier} earlier runs in the default ledger.")
    elif earlier is None:
        instructions.append(f"The default ledger on {home} was unavailable when checking for earlier runs.")
    if not in_project:
        instructions.append(
            "If this is the first managed ledger on the home machine, run rrun service print --all-ledgers there "
            "and install the updated units or schedule the printed commands."
        )
    instructions.append(
        f"Commit {PROJECT_FILENAME}, update every checkout and workstation, and use a ledger-aware rrun "
        "on every workstation and in every script before submitting again."
    )
    return {
        "ledger": _identity(binding),
        "registration": registration,
        "project_file": str(project.root / PROJECT_FILENAME),
        "earlier_default_runs": earlier,
        "instructions": instructions,
    }


def ls(args):
    _require_no_selector(args)
    config = load_ledger_config()
    home = store_home(config)
    project_id = getattr(args, "project_id", None)
    home_only = getattr(args, "home_only", False)
    if project_id is not None:
        if not is_store_id(project_id):
            raise ToolError("usage", "invalid project ID", exit_class="usage")
        resolve_ledger(config, "default", require_local=True)
        return {"earlier_default_runs": _earlier_runs(config, home, project_id)}
    project = None if home_only else current_project()
    bound = project.ledger if project is not None else None
    project_row = None
    if bound is not None and bound.path is not None:
        project_row = _in_project_row(config, project, bound)
        bound = None
    if home != "local":
        if home_only:
            managed_directory(config)
        try:
            items = remote_ledger_rows(config, home)
        except (LedgerError, ToolError) as exc:
            if project_row is None or exc.code not in _OPTIONAL_HOME_ERRORS:
                raise
            return {**list_result([project_row], None), "warnings": [exc.message]}
        if project_row is not None:
            items.insert(0, project_row)
        if bound is not None and bound.path is None:
            for index, row in enumerate(items):
                if row["name"] == bound.name and row["id"] == bound.id:
                    items.insert(0, items.pop(index))
                    if "error" not in row:
                        remember_binding(config.state_dir, project, bound)
                    break
            else:
                row = {**_identity(bound), "run_count": None, "last_backup": None}
                try:
                    resolve_ledger(config, project=project)
                except LedgerError as exc:
                    if exc.code not in {"ledger_missing", "ledger_mismatch"}:
                        raise
                    row["error"] = exc.message
                items.insert(0, row)
        return list_result(items, None)
    managed = managed_directory(config)
    bindings = managed_bindings(managed)
    if bound is not None and bound.path is None:
        if bound in bindings:
            bindings.remove(bound)
        bindings.insert(0, bound)
    items = [project_row] if project_row is not None else []
    for binding in bindings:
        row = {**_identity(binding), "run_count": None, "last_backup": None}
        try:
            with closing(
                open_ledger_database(managed / binding.directory_name / "store.sqlite3", binding.id, mode="ro")
            ) as connection:
                row["run_count"] = connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
                row["last_backup"] = connection.execute(
                    "SELECT MAX(created_at) FROM backups WHERE pruned_at IS NULL"
                ).fetchone()[0]
                if binding == bound:
                    remember_binding(config.state_dir, project, binding)
        except (LedgerError, sqlite3.Error) as exc:
            row["error"] = str(exc)
        items.append(row)
    return list_result(items, None)


def _in_project_row(config, project, binding):
    from rrun.commands.wait import active_project_waiters

    row = {**_identity(binding), "run_count": None, "last_backup": None}
    waiters = active_project_waiters(binding.id)
    wal = None
    had_wal = False
    try:
        ledger = resolve_ledger(config, project=project, binding=binding)
        check_conflict(ledger.path)
        database = ledger.path / "store.sqlite3"
        require_ledger_database(database, binding.id)
        wal = database.with_name(database.name + "-wal")
        had_wal = wal.exists()
        with FileLock(maintenance_lock_path(ledger.path), fcntl.LOCK_SH, nonblocking=True, create_parent=False):
            if install_marker_path(ledger.path).exists():
                raise LedgerError("maintenance", "store installation needs to be resumed")
            with closing(open_ledger_database(database, binding.id)) as connection:
                row["run_count"] = connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
                row["last_backup"] = connection.execute(
                    "SELECT MAX(created_at) FROM backups WHERE pruned_at IS NULL"
                ).fetchone()[0]
        remember_binding(config.state_dir, project, binding)
    except LedgerError as exc:
        if exc.code == "ledger_conflict":
            raise
        row["error"] = str(exc)
    except (BlockingIOError, sqlite3.Error) as exc:
        row["error"] = str(exc)
    remaining = wal.exists() if wal is not None else None
    row.update(
        settled="error" not in row and not waiters and not remaining,
        active_waiters=waiters,
        wal_remaining=remaining,
        wal_folded=had_wal and not remaining and "error" not in row,
    )
    return row


def unbind(args):
    _require_no_selector(args)
    config = load_ledger_config()
    with _project_for_update() as project:
        path = project_file(project.root)
        rewrite_project_binding(project, None)
        forget_binding(config.state_dir, project)
    return {"project_file": str(path), "ledger": _identity(project.ledger) if project.ledger else None}


def add_commands(commands, options):
    parent = commands.add_parser("ledger", help="Manage project ledgers", epilog="rrun ledger ls")
    options(parent)
    children = parent.add_subparsers(dest="ledger_command")
    for name, handler, examples in (
        ("create", create, "rrun ledger create example-project"),
        (
            "init",
            init,
            "rrun ledger init --name example-project\n"
            "rrun ledger init --in-project\n"
            "rrun ledger init --join example-project\n"
            "rrun ledger init --join ..\n"
            "rrun ledger init --store-id 89abcdef0123456789abcdef01234567",
        ),
        ("ls", ls, "rrun ledger ls\nrrun ledger ls --json"),
        ("unbind", unbind, "rrun ledger unbind"),
    ):
        parser = children.add_parser(name, epilog=examples)
        options(parser)
        parser.set_defaults(handler=handler, renderer=render_result)
        if name == "create":
            parser.add_argument("name", metavar="NAME")
            parser.add_argument("--home-only", action="store_true", help=argparse.SUPPRESS)
        elif name == "init":
            parser.add_argument("--name", metavar="NAME", help="ledger name, defaults to the project key")
            placement = parser.add_mutually_exclusive_group()
            placement.add_argument("--in-project", action="store_true", help="store the ledger in the project tree")
            placement.add_argument("--join", metavar="LEDGER", help="join a managed ledger or another project by path")
            parser.add_argument("--store-id", metavar="ID", help="finish binding after an interrupted creation")
        elif name == "ls":
            parser.add_argument("--home-only", action="store_true", help=argparse.SUPPRESS)
            parser.add_argument("--project-id", help=argparse.SUPPRESS)
