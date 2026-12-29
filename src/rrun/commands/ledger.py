# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Create, bind and inspect project ledgers."""

import argparse
from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
import fcntl
import os
from pathlib import Path
import shlex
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
    choose_binding,
    current_project,
    find_project,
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
from rrun.store.queries import run_headline, saved_runs
from rrun.store.serve import check_recovery_project


_OPTIONAL_HOME_ERRORS = {"store_unreachable", "store_too_old", "site_unknown"}
_FINISHED = {"succeeded", "failed", "cancelled", "abandoned"}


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
def project_for_update(root=None):
    root = find_project(Path.cwd()).root if root is None else root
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
    """Give the binding that joins the project at path, or None where that project chose the central ledger."""
    if not path.is_dir():
        raise LedgerError("ledger_missing", f"project directory {path} does not exist")
    other = find_project(path)
    if other.ledger is None:
        if other.default_ledger:
            return None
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


def _in_project_binding(project, name, store_id):
    relative_base = ".rrun/ledgers"
    directory = project_ledger_root(project) / relative_base
    if store_id is None:
        binding = _create_local(directory, project.key if name is None else name, in_project=True)
    else:
        matches = [
            binding
            for binding in managed_bindings(directory)
            if binding.id == store_id and name in (None, binding.name)
        ]
        if len(matches) != 1:
            raise LedgerError("ledger_missing", f"no unique in-project ledger has store ID {store_id}")
        binding = matches[0]
    return replace(binding, path=relative_base)


def _binding_to_init(config, home, project, managed, name, store_id):
    if store_id is None:
        return _create(config, home, project.key if name is None else name, managed)
    if name is not None:
        return LedgerBinding(name, store_id)
    bindings = (
        managed_bindings(managed)
        if managed is not None
        else [LedgerBinding(row["name"], row["id"]) for row in remote_ledger_rows(config, home)]
    )
    matches = [item for item in bindings if item.id == store_id]
    if not matches:
        raise LedgerError("ledger_missing", f"no managed ledger has store ID {store_id}")
    if len(matches) > 1:
        raise ToolError("usage", "multiple ledgers have this store ID; specify --name", exit_class="usage")
    return matches[0]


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


def require_choice(config, project):
    """Refuse a project without a ledger choice where the workstation wants a ledger for each project."""
    if project.ledger is None and not project.default_ledger and config.values["store"]["new_projects"] == "own":
        raise LedgerError(
            "ledger_missing",
            f"project at {project.root} has not chosen a ledger, and store.new_projects is 'own'",
            fix="rrun ledger init (its own), rrun ledger init --join .. (a parent's) "
            "or rrun ledger init --default (the central one)",
        )


def parent_hint(project):
    """Name the command that joins an enclosing project's choice instead."""
    try:
        parent = find_project(project.root.parent)
    except LedgerError:
        return None
    if parent.ledger is None and not parent.default_ledger:
        return None
    command = f"rrun ledger init --join {shlex.quote(os.path.relpath(parent.root, Path.cwd()))}"
    return f"To join the ledger of the project at {parent.root} instead, run {command}."


def _require_finished(config, project, binding):
    """Keep a project on a ledger inside its own folder while that ledger holds unfinished runs."""
    ledger = resolve_ledger(config, project=project, binding=binding)
    if not ledger.path.is_relative_to(project_ledger_root(project)):
        return
    check_conflict(ledger.path)
    with closing(open_ledger_database(ledger.path / "store.sqlite3", binding.id, mode="ro")) as connection:
        connection.row_factory = sqlite3.Row
        unfinished = [
            row["run_id"]
            for row in saved_runs(connection)
            if row["site_data_state"] in ("present", "cleaning") or run_headline(row)[0] not in _FINISHED
        ]
    if unfinished:
        names = ", ".join(unfinished[:3]) + (f" and {len(unfinished) - 3} more" if len(unfinished) > 3 else "")
        raise LedgerError(
            "project_bound",
            f"ledger {binding.directory_name} inside the project holds unfinished runs ({names}), "
            "which no selector would reach; finish and clean them first",
            fix="rrun ls --all",
            runs=unfinished,
        )


def _way_back(config, project, previous):
    """Give the selector that still reaches an earlier choice's runs, if one does, and the command that goes back."""
    if previous is None:
        return "--ledger default", "rrun ledger init --default"
    if previous.path is None:
        return f"--ledger {previous.directory_name}", f"rrun ledger init --join {previous.directory_name}"
    path = resolve_ledger(config, project=project, binding=previous).path
    if path.is_relative_to(project_ledger_root(project)):
        return None, f"rrun ledger init --in-project --store-id {previous.id}"
    return None, f"rrun ledger init --join {shlex.quote(os.path.relpath(path.parents[2], Path.cwd()))}"


def choose(args, config, project, *, join=None, default=False, name=None, in_project=False, store_id=None, new=False):
    """Make the project's ledger choice, its own ledger unless join or default says otherwise.

    The ledger holds the project before the file changes, so an interruption leaves the earlier choice working.

    new marks a project without earlier runs. Returns the rewritten project and the result.
    """
    home = store_home(config)
    previous = project.ledger
    legacy = project_file(project.root).name == LEGACY_PROJECT_FILENAME
    joined = None
    if join is not None:
        joined_path = _project_path(join)
        if joined_path is not None:
            joined = _join_project(config, joined_path, project)
            default = joined is None
        else:
            named = resolve_ledger(config, join, use_project=False)
            joined = LedgerBinding(named.name, named.expected_store_id)
    creating = not default and joined is None and store_id is None
    if creating and previous is not None:
        # This choice is made already: it would add a second ledger in the folder, or one of the same name on the home.
        wanted = name or project.key
        if previous.path is not None if in_project else (previous.path, previous.name) == (None, wanted):
            raise LedgerError("project_bound", f"project already uses ledger {previous.directory_name}")
    if previous is not None and previous.path is not None:
        if previous.id != (joined.id if joined is not None else store_id):
            _require_finished(config, project, previous)
    in_project = in_project or (joined is not None and joined.path is not None)
    earlier = None
    if not default:
        try:
            earlier = _earlier_runs(config, home, project.id)
        except (LedgerError, ToolError) as exc:
            if not in_project or home == "local" or exc.code not in _OPTIONAL_HOME_ERRORS:
                raise
    update = nullcontext() if in_project or default else _managed_update(config, home, creating=creating)
    with update as managed:
        if default:
            binding = None
        elif joined is not None:
            binding = joined
        elif in_project:
            binding = _in_project_binding(project, name, store_id)
        else:
            binding = _binding_to_init(config, home, project, managed, name, store_id)
        if creating:
            checkpoint("ledger.created")
        ledger = (
            resolve_ledger(config, "default")
            if binding is None
            else resolve_ledger(config, project=project, binding=binding)
        )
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
                    if store_id is not None
                    else _result(client.write("project.register", {"project_id": project.id, "key": project.key}))
                )
        except LedgerError as exc:
            if join is not None and exc.code == "project_key_taken":
                exc.fix = f"run rrun ledger init --join LEDGER with a ledger where key {project.key!r} is available"
            raise
        checkpoint("ledger.registered")
    updated = rewrite_project_binding(project, binding, default_ledger=binding is None)
    choose_binding(config.state_dir, project, binding)
    instructions = []
    if legacy:
        instructions.append(f"Remove {LEGACY_PROJECT_FILENAME} and commit its removal with {PROJECT_FILENAME}.")
    if earlier:
        instructions.append(f"Use --ledger default for the {earlier} earlier runs in the default ledger.")
    elif earlier is None and not default:
        instructions.append(f"The default ledger on {home} was unavailable when checking for earlier runs.")
    if not in_project and not default:
        instructions.append(
            "If this is the first managed ledger on the home machine, run rrun service print --all-ledgers there "
            "and install the updated units or schedule the printed commands."
        )
    selector = command = None
    if not new and getattr(previous, "id", None) != getattr(binding, "id", None):
        selector, command = _way_back(config, project, previous)
        reach = f"{selector} reaches the earlier runs" if selector else "only going back reaches the earlier runs"
        instructions.extend([f"Keep: {reach}.", f"Keep: {command} goes back."])
    instructions.append(
        f"Commit {PROJECT_FILENAME}, update every checkout and workstation, and use a ledger-aware rrun "
        "on every workstation and in every script before submitting again."
    )
    return updated, {
        "ledger": {"name": "default", "id": None} if binding is None else _identity(binding),
        "registration": registration,
        "project_file": str(project.root / PROJECT_FILENAME),
        "earlier_default_runs": earlier,
        "earlier_runs_selector": selector,
        "return_command": command,
        "instructions": instructions,
    }


def init(args):
    _require_no_selector(args)
    if args.join is not None or args.default_ledger:
        flag = "--join" if args.join is not None else "--default"
        for option, value in (("--name", args.name), ("--store-id", args.store_id)):
            if value is not None:
                raise ToolError("usage", f"{option} cannot be combined with {flag}", exit_class="usage")
    if args.join == "default":
        raise ToolError("usage", "use ledger init --default to select the default ledger", exit_class="usage")
    if args.name is not None and not is_ledger_name(args.name):
        raise ToolError("usage", "a ledger name must be a project key other than 'default'", exit_class="usage")
    if args.store_id is not None and not is_store_id(args.store_id):
        raise ToolError("usage", "--store-id requires 32 lowercase hexadecimal characters", exit_class="usage")
    config = load_ledger_config()
    with project_for_update() as project:
        _, result = choose(
            args,
            config,
            project,
            join=args.join,
            default=args.default_ledger,
            name=args.name,
            in_project=args.in_project,
            store_id=args.store_id,
        )
    return result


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
    with project_for_update() as project:
        path = project_file(project.root)
        rewrite_project_binding(project, None)
        choose_binding(config.state_dir, project, None)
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
            "rrun ledger init --default\n"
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
            placement.add_argument(
                "--default", dest="default_ledger", action="store_true", help="choose the central default ledger"
            )
            parser.add_argument("--store-id", metavar="ID", help="finish binding after an interrupted creation")
        elif name == "ls":
            parser.add_argument("--home-only", action="store_true", help=argparse.SUPPRESS)
            parser.add_argument("--project-id", help=argparse.SUPPRESS)
