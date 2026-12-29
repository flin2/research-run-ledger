# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Submission token, durable per-job markers, and scheduler recovery."""

import json
import os
from pathlib import Path
import pwd
import sys

import pytest

from rrun.drivers import slurm, torque
from rrun.endpoint.server import Dispatcher
from rrun.endpoint.submit import resolve_storage, submit_run

RUN = "alpha/20261205T1200Z-abcdef"
TOKEN = "c" * 32


class Cut(Exception):
    pass


class Context:
    def __init__(self, checkpoint=None):
        self.cut = checkpoint

    def checkpoint(self, name):
        if name == self.cut:
            raise Cut(name)


def test_resolve_storage_uses_endpoint_identity_without_client_home_or_user(monkeypatch):
    monkeypatch.setenv("HOME", "/endpoint/home")
    monkeypatch.setenv("USER", "not-the-endpoint-account")
    dispatcher = Dispatcher({"resolve_storage": resolve_storage}, {"protocol": 1})
    reply = dispatcher.handle(
        {
            "id": 1,
            "op": "resolve_storage",
            "args": {
                "root": "~/runs",
                "scratch": {"default": "$HOME/scratch/$USER", "other": "${HOME}/${USER}"},
                "resolver": None,
            },
        }
    )
    user = pwd.getpwuid(os.geteuid()).pw_name
    assert reply["result"] == {
        "root": "/endpoint/home/runs",
        "scratch": {"default": f"/endpoint/home/scratch/{user}", "other": f"/endpoint/home/{user}"},
    }
    # A resolver may name caches too, and scratch inside the run directory, which stays as written.
    printed = {"root": "/runs", "scratch": {"default": "${DIR_RUN}/scratch/tmp"}, "cache": {"big": "~/cache"}}
    command = [sys.executable, "-c", f"print({json.dumps(json.dumps(printed))})"]
    resolved = resolve_storage({"root": None, "scratch": {}, "resolver": command}, None)
    assert resolved == {
        "root": "/runs",
        "scratch": {"default": "$DIR_RUN/scratch/tmp"},
        "cache": {"big": "/endpoint/home/cache"},
    }


def prepare(tmp_path, scheduler):
    root = tmp_path / "run"
    root.mkdir()
    state = root / "state"
    state.mkdir()
    for name in ("first", "second"):
        path = root / ("job." + name + ".sh")
        path.write_text("#!/bin/sh\nexit 0\n")
        path.chmod(0o755)
    module = slurm if scheduler == "slurm" else torque
    jobs = []
    for job in (
        {"name": "first", "array": "0-1", "after": {}, "resources": {}, "dependency_arrays": {}},
        {"name": "second", "after": {"first": "any"}, "resources": {}, "dependency_arrays": {"first": True}},
    ):
        script = root / ("job." + job["name"] + ".sh")
        rendered = module.render_submit(job, run_id=RUN, run_dir=str(root), script=str(script))
        jobs.append(
            {
                "name": job["name"],
                "argv": rendered["argv"],
                "after": job["after"],
                "array": "array" in job,
                "user": "alice",
                "since": "2020-01-01T00:00:00",
                "direct_job_id": None,
                "allocation": {},
            }
        )
    (state / "submit-intent.json").write_text(
        json.dumps({"run_id": RUN, "token": TOKEN, "driver": scheduler, "jobs": jobs})
    )
    return {"run_dir": str(root), "token": TOKEN, "commands": {}, "resume": False}


def job_ids(scheduler, name):
    return {row["id"] for row in scheduler.rows(name)}


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_claim_cut_resumes_each_job_once(tmp_path, scheduler, driver):
    args = prepare(tmp_path, driver)
    with pytest.raises(Cut):
        submit_run(args, Context("ep.token_claimed"))
    assert job_ids(scheduler, driver) == set()
    result = submit_run({**args, "resume": True}, Context())
    assert result["status"] == "submitted"
    assert len(job_ids(scheduler, driver)) == 2
    again = submit_run({**args, "resume": True}, Context())
    assert again == result
    assert len(job_ids(scheduler, driver)) == 2


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_scheduler_return_cut_is_found_without_second_submit(tmp_path, scheduler, driver):
    args = prepare(tmp_path, driver)
    with pytest.raises(Cut):
        submit_run(args, Context("ep.scheduler_returned"))
    assert len(job_ids(scheduler, driver)) == 1
    result = submit_run({**args, "resume": True}, Context())
    assert result["status"] == "submitted", result
    assert len(job_ids(scheduler, driver)) == 2
    assert (Path(args["run_dir"]) / "state" / "submit.first.id").exists()


@pytest.mark.parametrize("driver,accounting", [("slurm", True), ("slurm", False), ("torque", True)])
def test_started_without_scheduler_match_is_unknown(tmp_path, scheduler, driver, accounting):
    args = prepare(tmp_path, driver)
    if not accounting:
        scheduler.accounting(False)
        args["accounting"] = False
    with pytest.raises(Cut):
        submit_run(args, Context("ep.token_claimed"))
    (Path(args["run_dir"]) / "state" / "submit.first.started").write_text("started\n")
    result = submit_run({**args, "resume": True}, Context())
    assert result["status"] == "unknown"
    assert result["job"] == "first"
    assert job_ids(scheduler, driver) == set()


def test_direct_unit_is_recovered_without_starting_it_twice(tmp_path, monkeypatch):
    from rrun.drivers import direct
    from rrun.endpoint import submit

    root = tmp_path / "run"
    root.mkdir()
    (root / "state").mkdir()
    script = root / "job.main.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    job = {"name": "main", "resources": {}, "after": {}}
    rendered = direct.render_submit(job, run_id=RUN, run_dir=str(root), script=str(script))
    intent = {
        "run_id": RUN,
        "token": TOKEN,
        "driver": "direct",
        "jobs": [
            {
                "name": "main",
                "argv": rendered["argv"],
                "after": {},
                "array": False,
                "user": "alice",
                "since": "2020-01-01T00:00:00",
                "direct_job_id": "direct-0123456789ab",
                "allocation": {},
            }
        ],
    }
    (root / "state" / "submit-intent.json").write_text(json.dumps(intent))
    calls = []

    def fake_command(argv, **_):
        calls.append(argv)
        if argv[0] == "systemd-run":
            return 0, "", ""
        return 0, "LoadState=loaded\n", ""

    monkeypatch.setattr(submit, "_run", fake_command)
    args = {"run_dir": str(root), "token": TOKEN, "commands": {}, "resume": False}
    with pytest.raises(Cut):
        submit_run(args, Context("ep.scheduler_returned"))
    result = submit_run({**args, "resume": True}, Context())
    assert result == {"status": "submitted", "ids": {"main": "direct-0123456789ab"}, "allocations": {"main": {}}}
    assert len([argv for argv in calls if argv[0] == "systemd-run"]) == 1
    assert calls[-1][-1] == "rrun-direct-0123456789ab.service"


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_recovery_ignores_matching_job_owned_by_another_account(tmp_path, scheduler, driver, monkeypatch):
    args = prepare(tmp_path, driver)
    state = Path(args["run_dir"]) / "state"
    intent = json.loads((state / "submit-intent.json").read_text())
    monkeypatch.setenv("RRUN_STANDIN_USER", "bob")
    scheduler.command(*intent["jobs"][0]["argv"])
    monkeypatch.setenv("RRUN_STANDIN_USER", "alice")
    with pytest.raises(Cut):
        submit_run(args, Context("ep.token_claimed"))
    (state / "submit.first.started").write_text("started\n")
    result = submit_run({**args, "resume": True}, Context())
    assert result["status"] == "unknown"
    assert result["job"] == "first"
    assert len(job_ids(scheduler, driver)) == 1


def test_torque_recovery_unfolds_wrapped_variable_list(monkeypatch):
    from rrun.endpoint import submit

    output = (
        "Job Id: 17.server\n    Job_Owner = alice@node\n    Variable_List = PBS_O_HOME=/home/alice,\n\tRRUN_RUN_ID="
        + RUN
        + ",\n\tRRUN_JOB=main\n"
    )
    monkeypatch.setattr(submit, "_run", lambda argv: (0, output, ""))
    job_id, error = submit._find("torque", {}, RUN, {"name": "main", "user": "alice"})
    assert (job_id, error) == ("17.server", None)


def test_slurm_reads_adjusted_values_and_marks_missing_fields(monkeypatch):
    from rrun.endpoint import submit

    output = (
        "JobId=42 NumCPUs=12 NumTasks=3 NumNodes=2 CPUs/Task=4 MinMemoryNode=6G "
        "TimeLimit=1-02:03:04 Partition=batch Account=group QOS=normal"
    )
    calls = []
    monkeypatch.setattr(submit, "_run", lambda argv: calls.append(argv) or (0, output, ""))
    requested = {
        "cpus": 2,
        "tasks": 2,
        "nodes": 1,
        "memory": 1024,
        "walltime": 60,
        "partition": "old",
        "account": "old",
        "qos": "old",
        "gpus": 1,
    }
    values = submit._allocation("slurm", {}, "42;cluster", requested)
    assert calls == [["scontrol", "show", "job", "-o", "42"]]
    assert values == {
        "cpus": 4,
        "tasks": 3,
        "nodes": 2,
        "memory": 6144,
        "walltime": 93784,
        "partition": "batch",
        "account": "group",
        "qos": "normal",
        "gpus": None,
    }


def test_torque_reads_resources_without_guessing_cpu_task_split(monkeypatch):
    from rrun.endpoint import submit

    output = (
        "Job Id: 42.server\n    Resource_List.nodes = 2:ppn=8:gpus=3\n"
        "    Resource_List.mem = 6gb\n    Resource_List.walltime = 02:15:00\n"
        "    queue = batch\n    Account_Name = group\n"
    )
    calls = []
    monkeypatch.setattr(submit, "_run", lambda argv: calls.append(argv) or (0, output, ""))
    requested = {
        "cpus": 2,
        "tasks": 4,
        "nodes": 1,
        "gpus": 1,
        "memory": 1024,
        "walltime": 60,
        "queue": "old",
        "account": "old",
    }
    values = submit._allocation("torque", {}, "42.server", requested)
    assert calls == [["qstat", "-f", "42.server"]]
    assert values == {
        "cpus": None,
        "tasks": None,
        "nodes": 2,
        "gpus": 3,
        "memory": 6144,
        "walltime": 8100,
        "queue": "batch",
        "account": "group",
    }


def test_direct_reads_unit_properties_and_handles_unlimited(monkeypatch):
    from rrun.endpoint import submit

    output = "CPUQuotaPerSecUSec=2s\nMemoryMax=3221225472\nRuntimeMaxUSec=1h 30min\n"
    calls = []
    monkeypatch.setattr(submit, "_run", lambda argv: calls.append(argv) or (0, output, ""))
    requested = {"cpus": 1, "memory": 1024, "walltime": 60}
    assert submit._allocation("direct", {}, "direct-0123456789ab", requested) == {
        "cpus": 2,
        "memory": 3072,
        "walltime": 5400,
    }
    assert calls[0][-1] == "rrun-direct-0123456789ab.service"
    monkeypatch.setattr(
        submit,
        "_run",
        lambda argv: (0, "CPUQuotaPerSecUSec=infinity\nMemoryMax=18446744073709551615\nRuntimeMaxUSec=infinity\n", ""),
    )
    assert submit._allocation("direct", {}, "direct-0123456789ab", requested) == {
        "cpus": None,
        "memory": None,
        "walltime": None,
    }


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_failed_allocation_read_never_resubmits_or_blocks_following_jobs(tmp_path, scheduler, driver, monkeypatch):
    from rrun.endpoint import submit

    args = prepare(tmp_path, driver)
    path = Path(args["run_dir"]) / "state" / "submit-intent.json"
    intent = json.loads(path.read_text())
    for job in intent["jobs"]:
        job["allocation"] = {"cpus": 8, "memory": 2048}
    path.write_text(json.dumps(intent))
    original = submit._run

    def failed_reads(argv, **lock):
        if argv[0] in ("scontrol", "qstat"):
            return 1, "", "read failed"
        return original(argv, **lock)

    monkeypatch.setattr(submit, "_run", failed_reads)
    result = submit_run(args, Context())
    assert result["status"] == "submitted"
    assert result["allocations"] == {"first": {"cpus": None, "memory": None}, "second": {"cpus": None, "memory": None}}
    assert len(job_ids(scheduler, driver)) == 2
    again = submit_run({**args, "resume": True}, Context())
    assert again == result
    assert len(job_ids(scheduler, driver)) == 2


def test_slurm_multinode_memory_and_conflicting_cpu_reports_are_unknown(monkeypatch):
    from rrun.endpoint import submit

    output = "JobId=9 NumCPUs=8 NumTasks=2 NumNodes=2 MinMemoryCPU=2G CPUs/Task=4 TimeLimit=00:30:00"
    monkeypatch.setattr(submit, "_run", lambda argv: (0, output, ""))
    assert submit._allocation("slurm", {}, "9", {"cpus": 1, "memory": 1, "nodes": 1}) == {
        "cpus": 4,
        "memory": None,
        "nodes": 2,
    }
    output += "\nJobId=9_1 NumCPUs=4 NumTasks=2 NumNodes=2 MinMemoryCPU=2G CPUs/Task=2 TimeLimit=00:30:00"
    assert submit._allocation("slurm", {}, "9", {"cpus": 1, "memory": 1, "nodes": 1}) == {
        "cpus": None,
        "memory": None,
        "nodes": 2,
    }


@pytest.mark.parametrize(
    "driver,output",
    [("slurm", "JobId=99 CPUs/Task=16"), ("torque", "Job Id: 99.server\n    Resource_List.nodes = 1:ppn=16\n")],
)
def test_allocation_ignores_different_job_id(monkeypatch, driver, output):
    from rrun.endpoint import submit

    monkeypatch.setattr(submit, "_run", lambda argv: (0, output, ""))
    job_id = "42" if driver == "slurm" else "42.server"
    assert submit._allocation(driver, {}, job_id, {"cpus": 2}) == {"cpus": None}


def test_fractional_memory_is_preserved_exactly(monkeypatch):
    from rrun.endpoint import submit

    monkeypatch.setattr(submit, "_run", lambda argv: (0, "JobId=9 NumCPUs=2 NumNodes=1 MinMemoryCPU=512K", ""))
    assert submit._allocation("slurm", {}, "9", {"memory": 3}) == {"memory": 1}
    monkeypatch.setattr(submit, "_run", lambda argv: (0, "MemoryMax=1572864\n", ""))
    assert submit._allocation("direct", {}, "direct-0123456789ab", {"memory": 3}) == {"memory": "1.5"}


def test_fractional_direct_cpu_and_walltime_remain_exact(monkeypatch):
    from rrun.endpoint import submit

    output = "CPUQuotaPerSecUSec=1500000\nRuntimeMaxUSec=2500000\n"
    monkeypatch.setattr(submit, "_run", lambda argv: (0, output, ""))
    assert submit._allocation("direct", {}, "direct-0123456789ab", {"cpus": 2, "walltime": 3}) == {
        "cpus": "1.5",
        "walltime": "2.5",
    }


def test_slurm_does_not_infer_per_task_or_per_node_from_totals(monkeypatch):
    from rrun.endpoint import submit

    output = "JobId=9 NumCPUs=8 NumNodes=2 MinMemoryCPU=2G"
    monkeypatch.setattr(submit, "_run", lambda argv: (0, output, ""))
    assert submit._allocation("slurm", {}, "9", {"cpus": 1, "memory": 1}) == {"cpus": None, "memory": None}
    output = "JobId=9 NumCPUs=8 NumTasks=1 NumNodes=1 MinMemoryCPU=2G"
    assert submit._allocation("slurm", {}, "9", {"cpus": 1, "memory": 1}) == {"cpus": 8, "memory": 16384}
