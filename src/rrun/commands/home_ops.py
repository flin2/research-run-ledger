# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run a home operation on the selected ledger or every local ledger."""

from contextlib import closing
import sqlite3

from rrun.codes import LedgerError, to_tool_error
from rrun.common.output import PRECEDENCE, ToolError, error_object
from rrun.model.ids import is_store_id
from rrun.sites.config import managed_directory, resolve_ledger, store_home
from rrun.sites.project import LedgerBinding, bound_ledger, current_project, is_ledger_name, is_project_ledger_database
from rrun.store import _sqlite_is_busy, open_ledger_database


def matches_live_store(root, store_id):
    """Check an existing database, propagating access and busy errors."""
    try:
        with closing(open_ledger_database(root / "store.sqlite3", store_id, mode="ro")):
            return True
    except LedgerError as exc:
        if exc.code in ("ledger_missing", "ledger_mismatch"):
            return False
        raise


def require_operation_home(args, config, code, message, *, fix=None):
    """Allow an in-project ledger locally and refuse remote home operations before SSH."""
    if store_home(config) == "local" or getattr(args, "all_ledgers", False):
        return
    selector = getattr(args, "ledger", None)
    binding = bound_ledger(current_project(), selector, config.state_dir) if selector != "default" else None
    if binding is None or binding.path is None:
        raise LedgerError(code, message, fix=fix)


def _skip_reason(ledger, entries, default):
    directory = ledger.path
    store_id = ledger.expected_store_id
    try:
        if is_project_ledger_database(directory / "store.sqlite3"):
            return "managed path points inside a project .rrun directory"
        if directory.is_symlink():
            suffix = "-" + store_id
            siblings = [
                path
                for path in entries
                if path.name.endswith(suffix) and is_ledger_name(path.name.removesuffix(suffix))
            ]
            if any(matches_live_store(other, store_id) for other in (default.path, *siblings) if other != directory):
                return f"store ID {store_id} is already live elsewhere"
        if (directory / "store.sqlite3").is_symlink():
            return "managed database is a symbolic link"
        if not matches_live_store(directory, store_id):
            return f"missing ledger database or mismatched store ID (expected {store_id})"
    except (OSError, sqlite3.Error) as exc:
        busy = isinstance(exc, sqlite3.OperationalError) and _sqlite_is_busy(exc)
        raise LedgerError("store_busy" if busy else "store_unreachable", f"{directory}: {exc}") from exc
    return None


def run_on_ledgers(args, config, operation, *, allow_missing_database=False):
    selector = getattr(args, "ledger", None)
    if not getattr(args, "all_ledgers", False):
        ledger = resolve_ledger(config, selector, allow_missing_database=allow_missing_database)
        return operation(ledger)
    if selector is not None:
        raise ToolError("usage", "--all-ledgers cannot be combined with --ledger", exit_class="usage")
    home = config.values["store"]["home"]
    if home != "local":
        raise LedgerError("store_not_local", "--all-ledgers requires the store home machine", fix=f"run on {home}")
    managed = managed_directory(config)
    result = {"ledgers": [], "warnings": []}
    errors = []

    default = resolve_ledger(config, "default")

    def run(ledger, entries=()):
        error = None
        try:
            if ledger.expected_store_id is not None:
                reason = _skip_reason(ledger, entries, default)
                if reason:
                    result["warnings"].append(f"skipping {ledger.path}: {reason}")
                    return
            value = operation(ledger)
        except LedgerError as exc:
            error = to_tool_error(exc)
        except ToolError as exc:
            error = exc
        except Exception as exc:
            error = ToolError("internal", f"{type(exc).__name__}: {exc}", exit_class="internal")
        if error is not None:
            errors.append(error)
            value = error.result
        result["ledgers"].append(
            {
                "ledger": {"name": ledger.name, "id": ledger.expected_store_id},
                "result": value,
                "error": error_object(error) if error is not None else None,
                "exit_class": error.exit_class if error is not None else "done",
            }
        )

    # A plain rclone backup can create its base. Managed backups must see the base as configured at invocation.
    default_last = getattr(args, "backup_command", None) == "create"
    if not default_last:
        run(default)
    try:
        entries = sorted(managed.iterdir())
    except FileNotFoundError:
        entries = []
    except OSError as exc:
        entries = []
        errors.append(ToolError("internal", f"cannot list {managed}: {exc}", exit_class="internal"))
        result["warnings"].append(str(errors[-1]))
    for directory in entries:
        name, _, store_id = directory.name.rpartition("-")
        if not (is_ledger_name(name) and is_store_id(store_id)):
            if directory.is_symlink() or directory.is_dir():
                result["warnings"].append(f"skipping {directory}: not a managed ledger directory")
            continue
        run(resolve_ledger(config, binding=LedgerBinding(name, store_id)), entries)
    if default_last:
        run(default)
        result["ledgers"].insert(0, result["ledgers"].pop())
    if errors:
        # Keep the shared operational precedence after command and internal errors.
        order = ("internal", "usage", "refused", *PRECEDENCE)
        worst = min(errors, key=lambda error: order.index(error.exit_class))
        raise ToolError(
            worst.code, worst.message, exit_class=worst.exit_class, retry=worst.retry, fix=worst.fix, result=result
        )
    return result
