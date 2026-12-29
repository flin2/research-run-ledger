# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Guard proposed commands and provide agent guidance."""

import argparse
import shlex
import sys
from importlib.resources import files

from rrun.codes import LedgerError
from rrun.common.config import effective_alias
from rrun.common.output import ToolError
from rrun.model.guard import classify
from rrun.sites.config import load_ledger_config
from rrun.sites.tables import load_site_file


def add_commands(commands, options):
    parser = commands.add_parser("guard", help="Classify a proposed shell command", epilog="rrun guard --guide")
    options(parser)
    parser.add_argument("--guide", action="store_true")
    parser.add_argument("command_words", nargs=argparse.REMAINDER)
    parser.set_defaults(handler=guard, renderer=render)


def render(result):
    if isinstance(result, str):
        return result
    lines = [result["verdict"] + ": " + result["reason"]]
    lines.extend(f"{m['class']}: {m['fragment']} (use {m['suggested_command']})" for m in result["classes"])
    return "\n".join(lines)


def _account_aliases(config):
    """Every account's alias of the protected sites that list several accounts."""
    aliases = []
    for key in config.values["guard"]["sites"]:
        try:
            site = load_site_file(key, config=config)
            views = [load_site_file(key, config=config, account=name) for name in site.accounts]
        except ToolError:
            # Without a readable site file a site is known by its key and the workstation's alias alone.
            continue
        aliases.extend(effective_alias(view, config).value for view in views)
    return aliases


def guard(args):
    if args.guide:
        if args.command_words:
            raise ToolError("usage", "--guide does not accept a command", exit_class="usage")
        return files("rrun").joinpath("data", "agents.md").read_text(encoding="utf-8")
    words = args.command_words
    if words and words[0] != "--":
        raise ToolError("usage", "put -- before the command", exit_class="usage")
    words = words[1:] if words else []
    text = (
        (
            words[0]
            if len(words) == 1
            else " ".join(word if word in {";", "&&", "||", "|", "\n"} else shlex.quote(word) for word in words)
        )
        if words
        else sys.stdin.read()
    )
    if not text.strip():
        raise ToolError("usage", "provide a command after -- or on stdin", exit_class="usage")
    config = load_ledger_config()
    try:
        protected = [*config.values["guard"]["sites"], *_account_aliases(config)]
        result = classify(text, protected, config.aliases)
    except ValueError as exc:
        raise ToolError("usage", f"cannot parse command: {exc}", exit_class="usage") from exc
    if result["verdict"] == "block":
        raise LedgerError("guard_blocked", result["reason"], result=result)
    return result
