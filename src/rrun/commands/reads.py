# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Saved-state inspection commands."""

from dataclasses import replace
from functools import partial
from typing import Any, Callable
import uuid

from rrun.commands.admin import _result, actor, build_transport
from rrun.client.transport import Unreachable
from rrun.codes import LedgerError
from rrun.common.output import ToolError, decode_cursor, encode_cursor, list_result, render_result
from rrun.model.ids import is_store_id
from rrun.sites.config import load_ledger_config, resolve_ledger
from rrun.sites.project import current_project, expand_run_handle
from rrun.store.schema import format_time


def read_query(args: Any, config: Any = None) -> Callable[[str, dict], dict]:
    """Resolve one transport for all saved-state reads in this command."""
    config = load_ledger_config() if config is None else config
    ledger = resolve_ledger(config, getattr(args, "ledger", None))
    return _ledger_query(config, ledger, actor(args.actor))


def _ledger_query(config, ledger, identity, *, existing_only=False):
    transport = (
        build_transport(config, ledger, existing_only=True) if existing_only else build_transport(config, ledger)
    )
    return partial(_send_read, ledger, transport, identity, existing_only)


def _send_read(ledger, transport, identity, existing_only, operation, values):
    if (
        not existing_only
        and ledger.home == "local"
        and ledger.expected_store_id is None
        and not (ledger.path / "store.sqlite3").is_file()
    ):
        raise LedgerError("store_unreachable", "the local store has not been initialized")
    request = {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": operation,
        "client": {"client_id": "read-only", "host_id": None},
        "actor": identity,
        "observed_at": format_time(),
        "args": values,
    }
    try:
        return _result(transport.send(request))
    except Unreachable as exc:
        raise LedgerError(
            "store_unreachable",
            "could not reach the store for operation {!r} ({})".format(operation, exc.message),
            operation=operation,
        ) from exc


def _query(args: Any, operation: str, values: dict, config: Any = None) -> dict:
    return read_query(args, config)(operation, values)


def _bound_project(args):
    try:
        project = current_project()
    except LedgerError as exc:
        if getattr(args, "ledger", None) is not None and exc.code == "project_file_invalid":
            return None
        raise
    return project if project is not None and project.ledger is not None else None


def _pinned_query(config, ledger, identity):
    if ledger.expected_store_id is None:
        hello = _ledger_query(config, ledger, identity, existing_only=True)("store.hello", {})
        store_id = hello.get("store_id")
        if not is_store_id(store_id):
            raise LedgerError("store_unreachable", f"ledger {ledger.name!r} returned an invalid store ID")
        ledger = replace(ledger, expected_store_id=store_id)
    return ledger, _ledger_query(config, ledger, identity, existing_only=True)


def _selector(ledger):
    return "default" if ledger.name == "default" else f"{ledger.name}-{ledger.expected_store_id}"


def _skipped_default(exc, result):
    if exc.code == "ledger_missing":
        return result
    if exc.code not in {
        "store_unreachable",
        "store_too_old",
        "store_busy",
        "maintenance",
        "sqlite_too_old",
        "store_schema_newer",
        "store_schema_older",
    }:
        raise exc
    return {
        **result,
        "skipped": [{"ledger": "default", "code": exc.code, "message": exc.message, "fix": exc.fix or None}],
    }


_LIST_CURSOR = "ledgers.runs.list"


def _list_position(cursor):
    if cursor is None:
        return None
    position = decode_cursor(cursor)
    if (
        set(position) != {"tag", "ledger", "store_id", "cursor"}
        or position["tag"] != _LIST_CURSOR
        or not isinstance(position["ledger"], str)
        or not is_store_id(position["store_id"])
        or (position["cursor"] is not None and not isinstance(position["cursor"], str))
    ):
        raise ToolError("usage", "invalid ledger list cursor", exit_class="usage")
    return position


def _list_cursor(ledger, cursor):
    return encode_cursor(
        {"tag": _LIST_CURSOR, "ledger": ledger.name, "store_id": ledger.expected_store_id, "cursor": cursor}
    )


def _list_on(config, ledger, identity, filters, position=None):
    if position is not None:
        if position["ledger"] != ledger.name:
            raise ToolError("usage", "list cursor belongs to a different ledger", exit_class="usage")
        store_id = position["store_id"]
        if ledger.expected_store_id not in (None, store_id):
            raise LedgerError("ledger_mismatch", f"list cursor belongs to a different store for ledger {ledger.name!r}")
        ledger = replace(ledger, expected_store_id=store_id)
    ledger, query = _pinned_query(config, ledger, identity)
    page = query("runs.list", {**filters, "cursor": position["cursor"] if position is not None else None})
    rows = [{**row, "ledger": ledger.name} for row in page["items"]]
    cursor = _list_cursor(ledger, page["cursor"]) if page["cursor"] is not None else None
    return ledger, list_result(rows, cursor)


def ls(args: Any) -> dict:
    config = load_ledger_config()
    filters = {
        key: getattr(args, key)
        for key in ("project", "site", "state", "kind", "label", "since", "stuck", "all", "limit", "cursor")
    }
    identity = actor(args.actor)
    filters["mine"] = identity.get("user") if args.mine else None
    if args.mine and not filters["mine"]:
        raise ToolError("usage", "caller has no user identity", exit_class="usage")
    filters["unknown_poll_days"] = config.values["observe"]["unknown_poll_days"]
    project = _bound_project(args)
    if project is None:
        return _query(args, "runs.list", filters, config)
    if not 1 <= args.limit <= 1000:
        raise LedgerError("bad_request", "limit must be between 1 and 1000")
    filters["now"] = format_time()
    position = _list_position(filters["cursor"])
    selector = getattr(args, "ledger", None)
    if selector is not None or position is None or position["ledger"] != "default":
        ledger = resolve_ledger(config, selector, project=project)
        _, page = _list_on(config, ledger, identity, filters, position)
        if selector is not None or page["cursor"] is not None:
            return page
        position = None
    else:
        page = list_result([], None)
    remaining = args.limit - len(page["items"])
    default = resolve_ledger(config, "default")
    try:
        ledger, tail = _list_on(config, default, identity, {**filters, "limit": max(1, remaining)}, position)
    except LedgerError as exc:
        return _skipped_default(exc, page)
    if not remaining:
        return {**page, "cursor": _list_cursor(ledger, None) if tail["items"] else None}
    return list_result(page["items"] + tail["items"], tail["cursor"])


def render_list(result: dict) -> str:
    """Mark a replaced run with one short line, and say nothing about the others."""
    rows = [dict(row) for row in result["items"]]
    for row in rows:
        if row.pop("replaced_by", None):
            row["replaced"] = "yes"
    return render_result({**result, "items": rows})


def _run_match(query, handle):
    try:
        return query("run.show", {"handle": handle})
    except LedgerError as exc:
        if exc.code == "run_not_found":
            return None
        if exc.code == "ambiguous_handle":
            return exc
        raise


def _bound_run(config, args, project, handle, project_only):
    identity = actor(args.actor)
    selector = getattr(args, "ledger", None)
    ledger, query = _pinned_query(config, resolve_ledger(config, selector, project=project), identity)
    match = _run_match(query, handle)
    status = {}
    if selector is None and not project_only:
        try:
            default, alternate = _pinned_query(config, resolve_ledger(config, "default"), identity)
            other_match = _run_match(alternate, handle)
        except LedgerError as exc:
            status = _skipped_default(exc, {})
            if match is None and status:
                raise
        else:
            if match is not None and other_match is not None:
                raise LedgerError(
                    "ambiguous_handle",
                    f"handle {handle!r} matches in ledgers {ledger.name!r} and {default.name!r}",
                    fix=f"choose --ledger {_selector(ledger)} or --ledger default",
                )
            if other_match is not None:
                ledger, query, match = default, alternate, other_match
    if match is None:
        raise LedgerError("run_not_found", f"no run matches handle {handle!r}", handle=handle)
    if isinstance(match, LedgerError):
        raise LedgerError(
            match.code,
            f"{match.message} in ledger {ledger.name!r}",
            fix=f"rrun --ledger {_selector(ledger)} ls",
            **match.details,
        ) from match
    if match.get("next"):
        _, _, command = match["next"].partition(" ")
        if command.startswith("reconcile "):
            command = f"job {match['run']['run_id']}"
        match["next"] = f"rrun --ledger {_selector(ledger)} {command}"
    return query, match, {"ledger": ledger.name, **status}


def report_run(args):
    """Resolve the run before reading its evidence from one pinned ledger."""
    project_only = args.run.startswith("./")
    handle = expand_run_handle(args.run)
    project = _bound_project(args)
    if project is not None:
        return _bound_run(load_ledger_config(), args, project, handle, project_only)
    query = read_query(args)
    return query, query("run.show", {"handle": handle}), {}


def _other_run(client, values, config):
    selected = getattr(client, "ledger", None)
    if selected is None:
        return None
    if selected.source == "project":
        selector = "default"
    else:
        project = current_project()
        if project is None or project.ledger is None:
            return None
        if selected.name == "default":
            selector = project.ledger.directory_name
        elif selected.expected_store_id == project.ledger.id:
            selector = "default"
        else:
            return None
    config = load_ledger_config() if config is None else config
    other = resolve_ledger(config, selector)
    query = _ledger_query(config, other, client.actor, existing_only=True)
    return other, query("run.resolve", values)["run"]["run_id"]


def action_run(client, handle, *, operation="run.resolve", project_id=None, query=None, config=None):
    """Resolve only in the action's ledger, probing the other ledger for a missing-run hint."""
    values = {"handle": expand_run_handle(handle), "project_id": project_id}
    try:
        return _result(client.query(operation, values)) if query is None else query(client, operation, values)
    except LedgerError as exc:
        if exc.code != "run_not_found":
            raise
        try:
            match = _other_run(client, values, config)
        except (LedgerError, ToolError):
            match = None
        if match is None:
            raise
        other, run_id = match
        selector = _selector(other)
        raise LedgerError(
            exc.code,
            f"{exc.message} in ledger {client.ledger.name!r}. Run {run_id!r} is in ledger {other.name!r}. "
            f"Select it with --ledger {selector}",
            fix=f"rrun --ledger {selector} show {run_id}",
            **exc.details,
        ) from exc


def show(args: Any) -> dict:
    if getattr(args, "card", None) is not None:
        if args.run is not None or args.cursor is not None:
            raise ToolError("usage", "--card cannot be combined with a run or cursor", exit_class="usage")
        from rrun.model.card import read_card

        return read_card(args.card)
    if args.run is None:
        raise ToolError("usage", "show requires a run or --card FILE", exit_class="usage")
    project_only = args.run.startswith("./")
    handle = expand_run_handle(args.run)
    operation = next((name for name in ("jobs", "events", "manifest") if getattr(args, name)), None)
    if operation is None and args.cursor is not None:
        raise ToolError("usage", "--cursor requires a paged view", exit_class="usage")
    project = _bound_project(args)
    if project is not None:
        query, result, status = _bound_run(load_ledger_config(), args, project, handle, project_only)
        if operation is not None:
            result = query(
                "run." + operation, {"handle": result["run"]["run_id"], "cursor": args.cursor, "limit": args.limit}
            )
            result["items"] = [{**row, "ledger": status["ledger"]} for row in result["items"]]
        return {**result, **status}
    if operation is None:
        return _query(args, "run.show", {"handle": handle})
    return _query(args, "run." + operation, {"handle": handle, "cursor": args.cursor, "limit": args.limit})


def summary(args: Any) -> dict:
    config = load_ledger_config()
    values = {"unknown_poll_days": config.values["observe"]["unknown_poll_days"]}
    project = _bound_project(args)
    if project is None:
        return _query(args, "runs.summary", values, config)
    selector = getattr(args, "ledger", None)
    identity = actor(args.actor)
    ledger, query = _pinned_query(config, resolve_ledger(config, selector, project=project), identity)
    result = {"items": [{"ledger": ledger.name, **query("runs.summary", values)}]}
    if selector is None:
        try:
            ledger, query = _pinned_query(config, resolve_ledger(config, "default"), identity)
            result["items"].append({"ledger": ledger.name, **query("runs.summary", values)})
        except LedgerError as exc:
            return _skipped_default(exc, result)
    return result


def add_commands(subparsers: Any, options: Callable[[Any], None]) -> None:
    """Register the saved-state commands."""
    parser = subparsers.add_parser("ls", help="List saved runs", epilog="rrun ls --project example-project --all")
    options(parser)
    for name in ("project", "site", "state", "kind", "label", "since", "cursor"):
        parser.add_argument("--" + name)
    for name in ("mine", "stuck", "all"):
        parser.add_argument("--" + name, action="store_true")
    parser.add_argument("-n", "--limit", type=int, default=50)
    parser.set_defaults(handler=ls, renderer=render_list)
    parser = subparsers.add_parser(
        "show", help="Show a saved run", epilog="rrun show ./hello\nrrun show ./hello --jobs"
    )
    options(parser)
    parser.add_argument("run", nargs="?", help="@last, full ID, RUNNAME, label, 4+ fragment; KEY/ or ./")
    group = parser.add_mutually_exclusive_group()
    for name in ("jobs", "events", "manifest"):
        group.add_argument("--" + name, action="store_true")
    group.add_argument("--card", metavar="FILE")
    parser.add_argument("--cursor")
    parser.add_argument("-n", "--limit", type=int, default=50)
    parser.set_defaults(handler=show, renderer=render_result)
    parser = subparsers.add_parser("summary", help="Summarize saved runs", epilog="rrun summary")
    options(parser)
    parser.set_defaults(handler=summary, renderer=render_result)
