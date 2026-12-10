# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Observation driver for the invented toysched command."""

from dataclasses import replace
from datetime import datetime, timezone
from pathlib import PurePath
import re

from rrun.common.output import ToolError
from rrun.drivers.base import Accounting, Driver, Execution, Observation
from rrun.model.evidence import JobEvidence


def parse_snapshot(stdout, receipts, observed_at):
    states = {"QUEUED": "pending", "ACTIVE": "running", "DONE": "succeeded", "ERROR": "failed"}
    executions = {}
    for line in stdout.splitlines():
        job, native = line.split()
        key = (job, None, 0)
        if key in executions:
            raise ValueError(f"duplicate toysched job {job}")
        evidence = JobEvidence(scheduler_state=native, restart=0, observed_at=observed_at)
        executions[key] = Execution(evidence, states.get(native, "unknown"))
    for result in receipts:
        if result["present"] is None:
            raise ValueError(f"receipt {result['path']}: {result['error']}")
        if not result["present"]:
            continue
        match = re.fullmatch(r"exit_status\.([0-9]+)\.r([0-9]+)", PurePath(result["path"]).name)
        if not match or match[1] != result["job_id"]:
            continue
        job, restart = match[1], int(match[2])
        key = (job, None, restart)
        status = int(result["content"])
        current = executions.get(key)
        receipt_state = "succeeded" if status == 0 else "failed"
        if current is None:
            evidence = JobEvidence(exit_receipt=status, restart=restart, observed_at=observed_at)
            executions[key] = Execution(evidence, receipt_state)
        else:
            state = receipt_state if current.state == "succeeded" else current.state
            executions[key] = replace(current, evidence=replace(current.evidence, exit_receipt=status), state=state)
    return executions


class ToyDriver(Driver):
    name = "toysched"
    capabilities = frozenset({"observe"})

    def observe(self, session, *, user, since, receipts, timeout=30):
        observed_at = datetime.now(timezone.utc)
        argv = [self.commands.get("toysched", "toysched"), "--user", user]
        executions = {}
        try:
            reply = self.request(
                session, "run_commands", {"commands": [{"argv": argv}], "receipts": list(receipts)}, timeout=timeout
            )
            (command,) = reply["commands"]
            if command["status"] != 0:
                error = f"toysched query: {command['stderr'] or command['status']}"
            else:
                executions = parse_snapshot(command["stdout"], reply["receipts"], observed_at)
                error = None
        except (ToolError, OSError, EOFError) as exc:
            error = f"transport: {exc}"
        except (KeyError, TypeError, ValueError) as exc:
            error = f"parse: {exc}"
        return Observation(
            self.site, self.name, observed_at, error is None, executions, Accounting("not_supported"), error
        )
