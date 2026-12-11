# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Torque snapshots and capacity."""

from collections import defaultdict
import re

from rrun.codes import LedgerError
from rrun.model.outcome import classify
from rrun.model.parsers import capacity
from rrun.model.parsers.torque import parent_job_id, parse_qstat, split_job_id, torque_job_attempts
from ._scheduler import SchedulerDriver, command_error, parse_receipts
from .base import Accounting, Execution, Observation


def _action_id(job):
    identifier = job["scheduler_job_id"]
    match = re.fullmatch(r"([0-9]+)(\[[0-9]*\])?(\.[A-Za-z0-9][A-Za-z0-9_.-]*)?", identifier)
    if match is None:
        raise LedgerError("scheduler_job_id_invalid", f"invalid Torque job ID {identifier!r}")
    index = job.get("task_index")
    if index is not None and match[2] in (None, "[]"):
        return f"{match[1]}[{index}]{match[3] or ''}"
    if job.get("array_spec") and match[2] is None:
        return f"{match[1]}[]{match[3] or ''}"
    return identifier


class TorqueDriver(SchedulerDriver):
    name = "torque"
    term_wait_seconds = 1
    capabilities = SchedulerDriver.capabilities | {"cancel", "alter"}
    capacity_parsers = {"pbsnodes": capacity.torque_nodes, "qstat": capacity.torque_queues}

    def cancel(self, session, *, jobs):
        identifiers = list(dict.fromkeys(_action_id(job) for job in jobs))
        if identifiers:
            self._action_commands(
                session,
                commands=[[self.commands.get("qdel", "qdel"), *identifiers]],
                action="cancel",
            )

    def alter(self, session, *, jobs, changes):
        change, value = next(iter(changes.items()))
        program = {"hold": "qhold", "release": "qrls", "after": "qalter", "throttle": "qalter"}.get(change)
        if program is None:
            raise LedgerError("alter_unsupported", f"driver torque cannot apply --{change}")
        command = [self.commands.get(program, program)]
        if change == "throttle":
            command.extend(["-t", f"%{value}"])
        if change == "after":
            groups = defaultdict(list)
            for job in value:
                kind = "afteranyarray" if job["array_spec"] else "afterany"
                groups[kind].append(_action_id(job))
            dependency = ",".join(f"{kind}:{':'.join(ids)}" for kind, ids in groups.items())
            command.extend(["-W", "depend=" + dependency])
        self._action_commands(
            session, commands=[[*command, _action_id(job)] for job in jobs], action=f"alter --{change}"
        )

    def _observation(self, reply, observed_at, user):
        result = reply["commands"]["qstat"]
        if result["status"] != 0:
            return self._incomplete(observed_at, "scheduler command qstat", command_error(result))
        rows = tuple(
            row for row in parse_qstat(result["stdout"]) if (row.owner or row.euser or "").split("@", 1)[0] == user
        )
        rows_by_job, receipts_by_job = defaultdict(list), defaultdict(list)
        for row in rows:
            rows_by_job[parent_job_id(row.job_id, row.base)].append(row)
        for job, receipts in parse_receipts(reply["receipts"]).items():
            base, index, _ = split_job_id(job)
            for receipt in receipts:
                if receipt.job_id == base and (index is None or receipt.index == index):
                    receipts_by_job[parent_job_id(job, base)].append(receipt)

        executions = {}
        for job in rows_by_job.keys() | receipts_by_job.keys():
            for index, restart, evidence, nodes in torque_job_attempts(
                job, tuple(rows_by_job[job]), tuple(receipts_by_job[job]), observed_at
            ):
                state = classify(self.name, evidence).outcome
                executions[(job, index, restart)] = Execution(evidence, state, node_list=nodes)
        accounting = Accounting("available", jobs=rows) if self.accounting_enabled else Accounting("not_supported")
        return Observation(self.site, self.name, observed_at, True, executions, accounting)


def render_submit(job, *, run_id, run_dir, script):
    """Render a Torque header and argv without contacting a scheduler."""
    from ._scheduler import duration, submission_resources

    from rrun.codes import LedgerError

    resources = submission_resources(
        "torque", job, {"cpus", "memory", "walltime", "nodes", "tasks", "gpus", "queue", "account"}
    )
    nodes = resources.get("nodes", 1)
    tasks = resources.get("tasks")
    if tasks is not None and (tasks < nodes or tasks % nodes):
        raise LedgerError("resource_unsupported", "Torque needs tasks divisible by nodes for an exact allocation")
    directives = []
    if any(key in resources for key in ("nodes", "tasks", "cpus", "gpus")):
        value = str(resources.get("nodes", 1))
        if "cpus" in resources or tasks is not None:
            ppn = resources.get("cpus", 1) * (tasks // nodes if tasks is not None else 1)
            value += f":ppn={ppn}"
        if "gpus" in resources:
            value += f":gpus={resources['gpus']}"
        directives.append(f"#PBS -l nodes={value}")
    if "memory" in resources:
        directives.append(f"#PBS -l mem={resources['memory']}mb")
    if "walltime" in resources:
        directives.append(f"#PBS -l walltime={duration(resources['walltime'])}")
    if "queue" in resources:
        directives.append(f"#PBS -q {resources['queue']}")
    if "account" in resources:
        directives.append(f"#PBS -A {resources['account']}")
    name = job["name"]
    if run_id == "{run_id}":
        suffix = "RRUNID"
    else:
        pattern = r"[0-9]{8}T[0-9]{4}Z-([0-9a-f]{6})(?:[0-9a-f]{6})?"
        match = re.fullmatch(pattern, run_id.rsplit("/", 1)[-1])
        if match is None:
            raise ValueError("run ID must end in a canonical run name")
        suffix = match.group(1)
    ident = "r" + suffix + "-" + name[:7]
    argv = [
        "qsub",
        "-N",
        ident,
        "-o",
        f"{run_dir}/state/",
        "-e",
        f"{run_dir}/state/",
        "-v",
        f"RRUN_RUN_ID={run_id},RRUN_JOB={name}",
    ]
    if "array" in job:
        argv.extend(["-t", job["array"]])
    if job["after"]:
        arrays = job.get("dependency_arrays")
        if not isinstance(arrays, dict) or any(type(arrays.get(key)) is not bool for key in job["after"]):
            raise ValueError("Torque requires array status for each predecessor")
        deps = []
        for predecessor, mode in job["after"].items():
            dep_type = "afterok" if mode == "ok" else "afterany"
            if arrays[predecessor]:
                dep_type += "array"
            deps.append(f"{dep_type}:{{{predecessor}}}")
        argv.extend(["-W", "depend=" + ",".join(deps)])
    argv.append(script)
    return {"directives": directives, "argv": argv}
