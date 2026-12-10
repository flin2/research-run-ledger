# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Slurm snapshots and capacity."""

from collections import defaultdict
from dataclasses import replace
import re

from rrun.codes import LedgerError
from rrun.common.output import ToolError

from rrun.model.outcome import classify
from rrun.model.parsers import SchedulerOutputError
from rrun.model.parsers import capacity
from rrun.model.parsers.slurm import Accounting as ParsedAccounting
from rrun.model.parsers.slurm import parse_sacct, parse_squeue, slurm_job_attempts, split_job_id
from ._scheduler import SchedulerDriver, command_error, now, parse_receipts
from .base import Accounting, Execution, Observation


def _action_id(job):
    identifier = job["scheduler_job_id"]
    if not re.fullmatch(r"[0-9]+(?:_[0-9]+)?", identifier):
        raise LedgerError("scheduler_job_id_invalid", f"invalid Slurm job ID {identifier!r}")
    index = job.get("task_index")
    if index is not None and "_" not in identifier:
        return f"{identifier}_{index}"
    return identifier


class SlurmDriver(SchedulerDriver):
    name = "slurm"
    term_wait_seconds = 25
    endpoint_modules = (*SchedulerDriver.endpoint_modules, "actions")
    capabilities = SchedulerDriver.capabilities | {"cancel", "alter", "exec_in_job"}
    capacity_parsers = {
        "sinfo": capacity.slurm_sinfo,
        "scontrol": capacity.slurm_partitions,
        "sacctmgr": capacity.slurm_associations,
    }

    def observe_bare(self, session, *, user, jobs, timeout):
        """Read accounting for named scheduler jobs and tasks."""
        observed_at = now()
        try:
            identifiers = [split_job_id(job) for job in jobs]
            job_ids = list(
                dict.fromkeys(job.base if job.index is None else f"{job.base}_{job.index}" for job in identifiers)
            )
            reply = self.request(
                session,
                "observe_scheduler",
                {
                    "scheduler": self.name,
                    "user": user,
                    "job_ids": job_ids,
                    "commands": self.commands,
                    "accounting": self.accounting_enabled,
                },
                timeout=timeout,
            )
            return self._observation(reply, observed_at, user)
        except (ToolError, OSError, EOFError) as exc:
            return self._incomplete(observed_at, "transport", exc)
        except (SchedulerOutputError, KeyError, TypeError, ValueError, AttributeError) as exc:
            return self._incomplete(observed_at, "parse", exc)

    def cancel(self, session, *, jobs):
        identifiers = list(dict.fromkeys(_action_id(job) for job in jobs))
        if identifiers:
            self._action_commands(
                session,
                commands=[[self.commands.get("scancel", "scancel"), *identifiers]],
                action="cancel",
            )

    def alter(self, session, *, jobs, changes):
        change, value = next(iter(changes.items()))
        command = self.commands.get("scontrol", "scontrol")
        ids = [_action_id(job) for job in jobs]
        if change in ("hold", "release"):
            commands = [[command, change, identifier] for identifier in ids]
        else:
            if change == "throttle":
                update = f"ArrayTaskThrottle={value}"
            else:
                after = ":".join(_action_id(job) for job in value) if change == "after" else ""
                update = "Dependency=" + (f"afterany:{after}" if after else "")
            commands = [[command, "update", f"JobId={identifier}", update] for identifier in ids]
        self._action_commands(session, commands=commands, action=f"alter --{change}")

    def exec_in_job(self, session, *, job, argv):
        identifier = _action_id(job)
        options = {"srun": self.commands.get("srun", "srun"), "id": identifier}
        if "_" in identifier:
            options["query"] = [
                self.commands.get("squeue", "squeue"),
                "--noheader",
                f"--jobs={identifier}",
                "--states=RUNNING",
                "--format=%A",
            ]
        return session.request(
            "exec_argv",
            {
                "argv": argv,
                "run_directory": job["run_directory"],
                "channel_token": job["channel_token"],
                "slurm": options,
            },
        )

    def _observation(self, reply, observed_at, user):
        commands = reply["commands"]
        queue_result = commands["squeue"]
        errors = []
        if queue_result["status"] == 0:
            queue = parse_squeue(queue_result["stdout"])
        else:
            queue = ()
            errors.append(f"scheduler command squeue: {command_error(queue_result)}")
        parsed = ParsedAccounting(False)
        acct = Accounting("not_supported")
        if self.accounting_enabled:
            result = commands["sacct"]
            parsed = (
                parse_sacct(result["stdout"])
                if result["status"] == 0
                else ParsedAccounting(False, reason=command_error(result))
            )
            if not parsed.available:
                errors.append(f"scheduler command sacct: {parsed.reason}")
            acct = Accounting(
                "available" if parsed.available else "unavailable", parsed.reason, parsed.jobs, parsed.steps
            )

        queue_by_job, accounting_by_job, receipts_by_job = defaultdict(list), defaultdict(list), defaultdict(list)
        for row in queue:
            queue_by_job[row.job_id.parent].append(row)
        for row in parsed.jobs:
            accounting_by_job[row.job_id.parent].append(row)
        for job, receipts in parse_receipts(reply["receipts"]).items():
            target = split_job_id(job)
            for receipt in receipts:
                if receipt.job_id != target.base or (target.index is not None and receipt.index != target.index):
                    continue
                receipts_by_job[target.parent].append(replace(receipt, job_id=target.parent))

        executions = {}
        for job in queue_by_job.keys() | accounting_by_job.keys() | receipts_by_job.keys():
            attempts = slurm_job_attempts(
                job, tuple(queue_by_job[job]), tuple(accounting_by_job[job]), tuple(receipts_by_job[job]), observed_at
            )
            for index, restart, evidence, reason, nodes in attempts:
                state = classify(self.name, evidence).outcome
                executions[(job, index, restart)] = Execution(evidence, state, reason, nodes)
        return Observation(self.site, self.name, observed_at, not errors, executions, acct, "\n".join(errors) or None)


def render_submit(job, *, run_id, run_dir, script):
    """Render a Slurm header and argv without contacting a scheduler."""
    from ._scheduler import dependencies, duration, submission_resources

    resources = submission_resources(
        "slurm", job, {"cpus", "memory", "walltime", "nodes", "tasks", "gpus", "partition", "account", "qos"}
    )
    flags = {
        "cpus": "cpus-per-task",
        "memory": "mem",
        "walltime": "time",
        "nodes": "nodes",
        "tasks": "ntasks",
        "gpus": "gpus",
        "partition": "partition",
        "account": "account",
        "qos": "qos",
    }
    directives = []
    for key in sorted(resources):
        value = resources[key]
        if key == "memory":
            value = f"{value}M"
        elif key == "walltime":
            value = duration(value)
        directives.append(f"#SBATCH --{flags[key]}={value}")
    name = job["name"]
    argv = [
        "sbatch",
        "--parsable",
        f"--job-name=rrun-{name}",
        f"--comment={run_id}:{name}",
        f"--output={run_dir}/state/scheduler.{name}.%j.out",
        f"--error={run_dir}/state/scheduler.{name}.%j.err",
    ]
    if "array" in job:
        argv.append(f"--array={job['array']}")
    if job["after"]:
        argv.extend([f"--dependency={dependencies(job)}", "--kill-on-invalid-dep=yes"])
    argv.append(script)
    return {"directives": directives, "argv": argv}
