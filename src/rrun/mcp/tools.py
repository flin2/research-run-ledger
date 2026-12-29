# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Typed adapters for the commands exposed through MCP."""

import argparse
from contextlib import contextmanager, redirect_stdout
from decimal import Decimal
import io
import json
import math
import os

from rrun.codes import LedgerError, to_tool_error
from rrun.common.output import ToolError, error_object

# Command, fixed flags, and exposed argument destinations.
TOOLS = {
    "list_runs": ("ls", (), "project site state kind label since cursor mine stuck all limit"),
    "get_run": ("show", (), "run"),
    "list_jobs": ("show", ("--jobs",), "run cursor limit"),
    "get_watch": ("watch show", (), "id"),
}
READ_ONLY = frozenset(TOOLS)
TOOLS.update(
    {
        "submit": (
            "submit",
            (),
            "spec dry_run resume site account kind label entrypoint scratch cache min_free resume_from memory walltime "
            "cpus with_paths expect resource waive pins replaces",
        ),
        "wait": ("wait", (), "items poll timeout"),
        "reconcile": ("reconcile", (), "site"),
        "fetch": ("fetch", (), "run only rest"),
        "resubmit": ("resubmit", (), "run failed cpus memory walltime resource takeover"),
        "cancel": ("cancel", (), "run reason takeover"),
        "alter": ("alter", (), "run takeover throttle hold release after no_after"),
        "clean": ("clean", (), "runs plan attest_stopped discard_unsealed takeover"),
        "abandon": ("abandon", (), "run reason takeover"),
        "note": ("note", (), "run text"),
        "pin": ("pin", (), "run reason"),
        "unpin": ("unpin", (), "run"),
    }
)


def _parser_for(command):
    from rrun.cli import _parser

    parser = _parser()
    for part in command.split():
        subcommands = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
        parser = subcommands.choices[part]
    return parser


def definitions():
    result = []
    for name, (command, _, fields) in TOOLS.items():
        parser = _parser_for(command)
        actions = {action.dest: action for action in parser._actions}
        properties = {}
        required = []
        for field in ["ledger", *fields.split()]:
            if field == "timeout":
                properties[field] = {"type": "number", "exclusiveMinimum": 0}
                required.append(field)
                continue
            action = actions[field]
            if isinstance(action, (argparse._StoreTrueAction, argparse._StoreConstAction)):
                schema = {"type": "boolean"}
            elif action.nargs in ("+", "*") or isinstance(action, (argparse._AppendAction, argparse._ExtendAction)):
                schema = {"type": "array", "items": {"type": "string"}}
                if action.nargs == "+":
                    schema["minItems"] = 1
            else:
                schema = {"type": "integer" if action.type is int else "number" if action.type is float else "string"}
                if action.choices is not None:
                    schema["enum"] = list(action.choices)
            properties[field] = schema
            if action.required or (not action.option_strings and action.nargs not in ("?", "*")):
                required.append(field)
        schema = {"type": "object", "properties": properties, "additionalProperties": False}
        if required:
            schema["required"] = required
        tool = {"name": name, "inputSchema": schema}
        if name in READ_ONLY:
            tool["annotations"] = {"readOnlyHint": True}
        result.append(tool)
    return result


def _valid(value, schema):
    kind = schema["type"]
    if kind == "array":
        return (
            isinstance(value, list)
            and len(value) >= schema.get("minItems", 0)
            and all(_valid(v, schema["items"]) for v in value)
        )
    if kind == "boolean":
        return isinstance(value, bool)
    if kind == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if kind == "number":
        try:
            return (
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(value)
                and value > schema.get("exclusiveMinimum", -math.inf)
            )
        except OverflowError:
            return False
    return isinstance(value, str) and ("enum" not in schema or value in schema["enum"])


@contextmanager
def _silence_stdout():
    # Child programs such as rsync inherit file descriptor 1 independently of sys.stdout.
    saved = os.dup(1)
    try:
        with open(os.devnull, "w") as sink:
            os.dup2(sink.fileno(), 1)
            try:
                with redirect_stdout(io.StringIO()):
                    yield
            finally:
                os.dup2(saved, 1)
    finally:
        os.close(saved)


def call(name, arguments, client, ledger=None):
    from rrun.cli import _parser
    from rrun.commands.admin import detected_actor

    if not isinstance(name, str) or name not in TOOLS or not isinstance(arguments, dict):
        raise ValueError("Unknown tool or invalid arguments")
    definition = next(item for item in definitions() if item["name"] == name)["inputSchema"]
    properties = definition["properties"]
    if (
        set(arguments) - set(properties)
        or set(definition.get("required", [])) - set(arguments)
        or any(not _valid(value, properties[key]) for key, value in arguments.items())
    ):
        raise ValueError("Invalid tool arguments")
    if ledger is not None:
        arguments = {"ledger": ledger, **arguments}
    command, fixed, fields = TOOLS[name]
    subparser = _parser_for(command)
    actions = {action.dest: action for action in subparser._actions}
    argv = command.split() + list(fixed)
    for field in ["ledger", *fields.split()]:
        if field not in arguments:
            continue
        if field == "timeout":
            argv.append("--deadline=" + format(Decimal(str(arguments[field])), "f") + "s")
            continue
        action, value = actions[field], arguments[field]
        values = value if isinstance(value, list) else [value]
        if action.option_strings:
            flag = next(flag for flag in action.option_strings if flag.startswith("--"))
            if isinstance(value, bool):
                if value:
                    argv.append(flag)
            elif isinstance(value, list):
                for element in value:
                    argv.extend([flag, str(element)])
            else:
                argv.append(flag + "=" + str(value))
        else:
            argv.extend(str(element) for element in values)
    try:
        with _silence_stdout():
            args = _parser().parse_args(argv)
            # Commands run inside the server's process; a waiter must never signal it.
            args._embedded = True
            # The client's name is a fallback; a variable that identifies the session is the better source.
            if "RRUN_ACTOR" not in os.environ and client and detected_actor() is None:
                name, _version = client
                if isinstance(name, str):
                    value = name.replace(",", "_").replace("=", "_").strip()
                    if value:
                        args.actor = "tool=" + value
            result = args.handler(args)
        return _result(result)
    except LedgerError as exc:
        return _error(to_tool_error(exc))
    except ToolError as exc:
        return _error(exc)
    except Exception:
        return _error(ToolError("internal", "Command failed internally", exit_class="internal"))


def _result(value):
    return {"content": [{"type": "text", "text": json.dumps(value, ensure_ascii=False)}], "structuredContent": value}


def _error(exc):
    error = {**error_object(exc), "exit_class": exc.exit_class}
    value = {"error": error, "result": exc.result}
    return {**_result(value), "isError": True}
