# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Print user service and timer units for the installed command."""

import os
import sys


def service_print(args):
    command = os.path.join(os.path.dirname(os.path.abspath(sys.executable)), "rrun")
    # systemd's unit parser expands percent specifiers and its command parser expands dollars.
    command = command.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%").replace("$", "$$")
    units = {}
    for name, arguments, calendar in (
        ("reconcile", "reconcile", "*:0/15"),
        ("backup", "backup create", "daily"),
    ):
        base = "rrun-" + name
        units[base + ".service"] = (
            f"[Unit]\nDescription=ResearchRunLedger {name}\n\n[Service]\nType=oneshot\n"
            f'ExecStart="{command}" {arguments}\n'
        )
        units[base + ".timer"] = (
            f"[Unit]\nDescription=ResearchRunLedger {name} timer\n\n[Timer]\n"
            f"OnCalendar={calendar}\nPersistent=true\n\n[Install]\nWantedBy=timers.target\n"
        )
    return {
        "units": units,
        "note": "Without systemd, schedule rrun reconcile and rrun backup create with the system scheduler.",
    }


def _render(result):
    return "\n".join(f"# {name}\n{text}" for name, text in result["units"].items()) + "\n" + result["note"]


def add_commands(commands, options):
    parent = commands.add_parser("service", epilog="rrun service print")
    options(parent)
    children = parent.add_subparsers(dest="service_command")
    child = children.add_parser("print", epilog="rrun service print")
    options(child)
    child.set_defaults(handler=service_print, renderer=_render)
