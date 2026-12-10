# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Observe transient systemd user units and their execution receipts."""

from collections import defaultdict
from datetime import datetime, timezone
import re

from rrun.codes import LedgerError
from rrun.common.output import ToolError
from rrun.model.evidence import JobEvidence
from rrun.model.parsers.direct import SYSTEMCTL_ARGS, parse_direct, parse_direct_receipts
from .base import Accounting, Driver, Execution, Observation

_JOB = re.compile(r"(direct-[0-9a-f]{12})(?:_([0-9]+))?\Z")


class DirectDriver(Driver):
    name = "direct"
    term_wait_seconds = 80
    endpoint_modules = ("observe", "direct", "submit")
    capabilities = frozenset({"observe", "submit", "cancel"})

    def submit(self, session, *, request):
        """Execute or resume the frozen intent in a single endpoint request."""
        return session.request("submit_run", {**request, "commands": self.commands})

    def cancel(self, session, *, jobs):
        identifiers = list(dict.fromkeys(job["scheduler_job_id"] for job in jobs))
        if any(not _JOB.fullmatch(identifier) for identifier in identifiers):
            raise LedgerError("scheduler_job_id_invalid", "invalid direct unit ID")
        command = self.commands.get("systemctl", "systemctl")
        if identifiers:
            self._action_commands(
                session,
                commands=[[command, "--user", "stop", *(f"rrun-{identifier}.service" for identifier in identifiers)]],
                action="cancel",
            )

    def observe(self, session, *, user, since, receipts, timeout=30):
        observed_at = datetime.now(timezone.utc)
        accounting = Accounting("not_supported")
        try:
            sources = list(receipts)
            if any(not _JOB.fullmatch(source["job_id"]) for source in sources):
                raise ValueError("invalid direct job ID")
            properties = SYSTEMCTL_ARGS[2].removeprefix("--property=") + ",LoadState"
            data = self.request(
                session,
                "observe_direct",
                {
                    "systemctl": self.commands.get("systemctl", "systemctl"),
                    "properties": properties,
                    "receipts": sources,
                },
                timeout=timeout,
            )
            rows = {row.unit: row for row in parse_direct(data["rows"])}
            files = defaultdict(dict)
            for job, name, value in data["files"]:
                files[job][name] = value
            jobs = {source["job_id"] for source in sources}
            jobs.update(unit[5:-8] for unit in rows if unit.startswith("rrun-") and unit.endswith(".service"))
            executions = {}
            for job in jobs:
                match = _JOB.fullmatch(job)
                if not match:
                    raise ValueError("invalid direct unit name")
                base, index = match[1], int(match[2]) if match[2] is not None else None
                row = rows.get("rrun-" + job + ".service")
                attempts = parse_direct_receipts(job, files[job])
                if not attempts:
                    attempts = (None,)
                latest = max((attempt.restart for attempt in attempts if attempt is not None), default=0)
                for attempt in attempts:
                    restart = attempt.restart if attempt else 0
                    receipt = attempt.code if attempt else None
                    current = row if restart == latest else None
                    state = "unknown"
                    status = signal = None
                    if current and current.active_state in {"activating", "reloading"}:
                        state = "pending"
                    elif current and current.active_state == "active" and current.sub_state == "running":
                        state = "running"
                    elif (
                        current
                        and current.result in {"success", "exit-code", "signal", "core-dump"}
                        and current.ended_at
                    ):
                        if current.exec_main_code in {"killed", "dumped", "2", "3"}:
                            signal = current.exec_main_status
                        else:
                            status = current.exec_main_status
                        if current.result != "success" or signal or status not in (None, 0) or receipt not in (None, 0):
                            state = "failed"
                        elif status == 0:
                            state = "succeeded"
                    elif receipt is not None:
                        state = "succeeded" if receipt == 0 else "failed"
                    evidence = JobEvidence(
                        scheduler_state=current.active_state if current else None,
                        exit_status=status,
                        exit_signal=signal,
                        exit_receipt=receipt,
                        restart=restart,
                        started_at=(attempt.started_at if attempt else None)
                        or (current.started_at if current else None),
                        ended_at=current.ended_at if current else None,
                        observed_at=observed_at,
                        notes=(
                            (
                                f"SubState={current.sub_state}",
                                f"Result={current.result}",
                                f"ExecMainCode={current.exec_main_code}",
                            )
                            if current
                            else ()
                        ),
                    )
                    executions[(base, index, restart)] = Execution(evidence, state)
            return Observation(self.site, self.name, observed_at, True, executions, accounting)
        except (ToolError, OSError, EOFError, ValueError, KeyError, TypeError, AttributeError, RuntimeError) as exc:
            return Observation(self.site, self.name, observed_at, False, {}, accounting, str(exc))


def render_submit(job, *, run_id, run_dir, script):
    """Render a systemd-run argv; arrays and scheduler dependencies need orchestration."""
    from rrun.codes import LedgerError
    from ._scheduler import submission_resources

    resources = submission_resources("direct", job, {"cpus", "memory", "walltime"})
    if job.get("array") or job["after"]:
        raise LedgerError("resource_unsupported", "driver direct cannot express arrays or job dependencies")
    name = job["name"]
    argv = [
        "systemd-run",
        "--user",
        "--unit",
        "rrun-{direct_job_id}",
        "--setenv=RRUN_DIRECT_JOB_ID={direct_job_id}",
        "--property",
        f"StandardOutput=append:{run_dir}/state/scheduler.{name}.out",
        "--property",
        f"StandardError=append:{run_dir}/state/scheduler.{name}.err",
        "--property",
        f"Description=rrun {run_id}:{name}",
    ]
    for key, prop, multiplier in (
        ("cpus", "CPUQuota", 100),
        ("memory", "MemoryMax", 1048576),
        ("walltime", "RuntimeMaxSec", 1),
    ):
        if key in resources:
            value = str(resources[key] * multiplier) + ("%" if key == "cpus" else "")
            argv.extend(["--property", f"{prop}={value}"])
    argv.append(script)
    return {"directives": [], "argv": argv}
