# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Saved-state inspection commands."""

from typing import Any, Callable
import uuid

from rrun.commands.admin import _result, actor
from rrun.client.transport import InProcessTransport, SSHStoreTransport, Unreachable
from rrun.codes import LedgerError
from rrun.common.config import effective_alias
from rrun.common.output import ToolError, render_result
from rrun.sites.config import expanded_store_path, load_ledger_config, store_config
from rrun.sites.project import expand_run_handle
from rrun.sites.tables import load_site_file
from rrun.store.schema import format_time


def _query(args: Any, operation: str, values: dict, config: Any = None) -> dict:
    """Issue a read without constructing a durable client or flushing its spool."""
    config = load_ledger_config() if config is None else config
    home = config.values["store"]["home"]
    if home == "local":
        path = expanded_store_path(config)
        if not (path / "store.sqlite3").is_file():
            raise LedgerError("store_unreachable", "the local store has not been initialized")
        transport = InProcessTransport(path, config=store_config(config))
    else:
        site = load_site_file(home, config=config)
        transport = SSHStoreTransport(
            effective_alias(site, config).value, login_shell=site.ssh["login_shell"], python=site.ssh["python"]
        )
    request = {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": operation,
        "client": {"client_id": "read-only", "host_id": None},
        "actor": actor(args.actor),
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


def ls(args: Any) -> dict:
    config = load_ledger_config()
    filters = {
        key: getattr(args, key)
        for key in ("project", "site", "state", "kind", "label", "since", "stuck", "all", "limit", "cursor")
    }
    filters["mine"] = actor(args.actor).get("user") if args.mine else None
    if args.mine and not filters["mine"]:
        raise ToolError("usage", "caller has no user identity", exit_class="usage")
    filters["unknown_poll_days"] = config.values["observe"]["unknown_poll_days"]
    return _query(args, "runs.list", filters, config)


def show(args: Any) -> dict:
    if getattr(args, "card", None) is not None:
        if args.run is not None or args.cursor is not None:
            raise ToolError("usage", "--card cannot be combined with a run or cursor", exit_class="usage")
        from rrun.model.card import read_card

        return read_card(args.card)
    if args.run is None:
        raise ToolError("usage", "show requires a run or --card FILE", exit_class="usage")
    handle = expand_run_handle(args.run)
    operation = next((name for name in ("jobs", "events", "manifest") if getattr(args, name)), None)
    if operation is None:
        if args.cursor is not None:
            raise ToolError("usage", "--cursor requires a paged view", exit_class="usage")
        return _query(args, "run.show", {"handle": handle})
    return _query(args, "run." + operation, {"handle": handle, "cursor": args.cursor, "limit": args.limit})


def summary(args: Any) -> dict:
    config = load_ledger_config()
    return _query(args, "runs.summary", {"unknown_poll_days": config.values["observe"]["unknown_poll_days"]}, config)


def add_commands(subparsers: Any, options: Callable[[Any], None]) -> None:
    """Register the saved-state commands."""
    parser = subparsers.add_parser("ls", help="List saved runs", epilog="rrun ls --project example-project --all")
    options(parser)
    for name in ("project", "site", "state", "kind", "label", "since", "cursor"):
        parser.add_argument("--" + name)
    for name in ("mine", "stuck", "all"):
        parser.add_argument("--" + name, action="store_true")
    parser.add_argument("-n", "--limit", type=int, default=50)
    parser.set_defaults(handler=ls, renderer=render_result)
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
