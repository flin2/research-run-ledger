# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Command-line entry point for ResearchRunLedger."""

import argparse
import sys
from collections.abc import Sequence

from rrun import __version__
from rrun.codes import LedgerError, to_tool_error
from rrun.commands import actions, admin, clean, fetch, inspect, reads, reconcile, resubmit, retention, submit, wait
from rrun.commands import backup, restore
from rrun.commands import events, ledger, service
from rrun.commands import guard
from rrun.commands import report
from rrun.common.output import ToolError, render_result
from rrun.common.runner import ToolArgumentParser, run


def _options(parser: ToolArgumentParser) -> None:
    parser.formatter_class = argparse.RawDescriptionHelpFormatter
    parser.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="print one JSON envelope")
    parser.add_argument("--actor", default=argparse.SUPPRESS, help="who is calling, as tool=NAME,session=ID")
    parser.add_argument("--ledger", metavar="NAME", default=argparse.SUPPRESS, help="select default, NAME or NAME-ID")


def _parser() -> ToolArgumentParser:
    parser = ToolArgumentParser(
        prog="rrun",
        description="Record and inspect research runs.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="rrun site ls\nrrun --ledger default ls --all",
    )
    parser.add_argument("--version", action="version", version=f"rrun {__version__}")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--actor")
    parser.add_argument("--ledger", metavar="NAME", help="select default, NAME or NAME-ID")
    commands = parser.add_subparsers(dest="command")
    serve = commands.add_parser(
        "serve",
        epilog="rrun serve\nrrun serve --ledger example-project --store-id 89abcdef0123456789abcdef01234567"
        " --existing-only",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    serve.add_argument("--ledger", metavar="NAME", default=argparse.SUPPRESS, help="serve default or a managed ledger")
    serve.add_argument("--store-id", metavar="ID", help="require this exact store ID")
    serve.add_argument("--existing-only", action="store_true", help="require an existing database")
    serve.add_argument("--recover-project", metavar="PROJECT_ID", help=argparse.SUPPRESS)
    serve.set_defaults(handler=admin.serve, renderer=render_result)
    for group, entries in {
        "project": (
            (
                "init",
                admin.project_init,
                "rrun project init --key example-project --site example-cluster\nrrun project init --join ..",
            ),
            ("show", admin.project_show, "rrun project show"),
        ),
        "site": (
            ("ls", admin.site_ls, "rrun site ls"),
            ("show", admin.site_show, "rrun site show example-cluster"),
            ("check", inspect.site_check, "rrun site check example-cluster"),
        ),
        "config": (
            ("show", admin.config_show, "rrun config show --site example-cluster\nrrun config show --ledger default"),
        ),
        "store": (("stats", admin.store_stats, "rrun store stats"),),
        "repair": (
            ("spool", admin.repair_spool, "rrun repair spool"),
            ("replay", admin.repair_replay, "rrun repair replay"),
            ("diverged", admin.repair_diverged, "rrun repair diverged --accept --reason 'Selected synced copy'"),
            ("not-needed", actions.action, "rrun repair not-needed ./hello --reason 'Results already reviewed'"),
        ),
    }.items():
        parent = commands.add_parser(group, epilog=entries[0][2])
        _options(parent)
        children = parent.add_subparsers(dest=group + "_command")
        for name, handler, example in entries:
            child = children.add_parser(name, epilog=example)
            _options(child)
            child.set_defaults(handler=handler, renderer=render_result)
            if group == "project" and name == "init":
                child.add_argument("--key")
                child.add_argument("--site")
                choice = child.add_mutually_exclusive_group()
                choice.add_argument("--own-ledger", action="store_true", help="give the project its own ledger")
                choice.add_argument("--join", metavar="LEDGER", help="join a managed ledger or another project by path")
                choice.add_argument("--default-ledger", action="store_true", help="choose the central default ledger")
            elif group == "site" and name in {"show", "check"}:
                child.add_argument("site", help="key of the site file")
                if name == "check":
                    child.add_argument("--job", action="store_true", help="also check from a short job on a node")
                    child.add_argument("--account", help="check one of the site's accounts instead of all of them")
            elif group == "config":
                child.add_argument("--site")
            elif group == "repair" and name == "not-needed":
                child.add_argument("run")
                child.add_argument("--reason", required=True)
                child.set_defaults(action="not_needed")
            elif group == "repair" and name == "spool":
                child.add_argument("--resolve")
                child.add_argument("--reason")
            elif group == "repair" and name == "diverged":
                child.add_argument("--accept", action="store_true", help="set aside local writes and accept the ledger")
                child.add_argument("--reason", help="record why the current ledger was selected")
            elif group == "repair" and name == "replay":
                child.add_argument("--close", action="store_true")
                child.add_argument("--reason")
    # Each command module registers its own top-level commands (inspect/observe-commands, inspect/wait, inspect/reads).
    for module in (inspect, wait, reads, submit, reconcile, fetch, actions, resubmit, clean, retention):
        module.add_commands(commands, _options)
    events.add_commands(commands, _options)
    guard.add_commands(commands, _options)
    report.add_commands(commands, _options)
    service.add_commands(commands, _options)
    ledger.add_commands(commands, _options)
    backup.add_commands(commands, _options)
    restore.add_commands(commands, _options)
    commands.add_parser("mcp", help="Serve MCP over standard input and output", epilog="rrun mcp")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Parse a command and run it under the common output contract."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    separator = arguments.index("--") if "--" in arguments else len(arguments)
    json_output = "--json" in arguments[:separator]
    parser = _parser()
    try:
        if separator < len(arguments):
            # The exec argument vector begins after -- and stays outside argparse.
            try:
                prefix, extra = parser.parse_known_args(arguments[:separator])
            except ToolError:
                prefix, extra = None, []
            if prefix is not None and prefix.command == "exec" and not extra:
                args = prefix
                args.argv = arguments[separator + 1 :]
            else:
                args = parser.parse_args(arguments)
        else:
            args = parser.parse_args(arguments)
    except ToolError as exc:
        return run(lambda error=exc: _raise(error), json_output=json_output)
    except SystemExit as exc:
        return int(exc.code or 0)

    if args.command == "mcp":
        from rrun.mcp.server import serve

        return serve(args.ledger)
    if args.command == "events" and args.follow:
        return events.follow(args)

    def dispatch():
        try:
            if args.command == "serve" and json_output:
                raise ToolError("usage", "serve does not accept --json", exit_class="usage")
            if not hasattr(args, "handler"):
                raise ToolError("usage", parser.format_help().rstrip(), exit_class="usage", fix="rrun --help")
            if args.command == "exec" and not hasattr(args, "argv"):
                raise ToolError("usage", "exec requires -- before the command", exit_class="usage")
            return args.handler(args)
        except LedgerError as exc:
            raise to_tool_error(exc) from exc

    return run(dispatch, json_output=json_output, render=getattr(args, "renderer", None))


def _raise(exc: ToolError) -> None:
    raise exc
