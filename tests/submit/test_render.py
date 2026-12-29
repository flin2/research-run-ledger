# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import re

import pytest

from rrun.codes import LedgerError
from rrun.drivers import direct, slurm, torque


@pytest.fixture
def job():
    return {
        "name": "join",
        "resources": {"cpus": 16, "memory": 65536, "walltime": 14400},
        "after": {"compose": "ok"},
        "array": "0-63%60",
    }


def test_slurm_render(job):
    result = slurm.render_submit(
        job, run_id="pr/20261206T0000Z-abcdef", run_dir="/runs/pr/run", script="/runs/pr/run/join.sh"
    )
    assert result["directives"] == ["#SBATCH --cpus-per-task=16", "#SBATCH --mem=65536M", "#SBATCH --time=04:00:00"]
    assert "--array=0-63%60" in result["argv"]
    assert "--dependency=afterok:{compose}" in result["argv"]
    assert "--comment=pr/20261206T0000Z-abcdef:join" in result["argv"]
    assert any("/state/" in s for s in result["argv"])


def test_torque_render(job):
    job["dependency_arrays"] = {"compose": True}
    result = torque.render_submit(
        job, run_id="pr/20261206T0000Z-1a2b3c", run_dir="/runs/pr/run", script="/runs/pr/run/join.sh"
    )
    assert result["directives"] == ["#PBS -l nodes=1:ppn=16", "#PBS -l mem=65536mb", "#PBS -l walltime=04:00:00"]
    assert result["argv"][result["argv"].index("-W") + 1] == "depend=afterokarray:{compose}"
    assert result["argv"][result["argv"].index("-t") + 1] == "0-63%60"


def test_direct_render(job):
    job.pop("array")
    job["after"] = {}
    result = direct.render_submit(job, run_id="pr/run", run_dir="/runs/pr/run", script="/runs/pr/run/join.sh")
    assert result["directives"] == []
    assert "CPUQuota=1600%" in result["argv"]
    assert "MemoryMax=68719476736" in result["argv"]
    assert "RuntimeMaxSec=14400" in result["argv"]
    assert "--setenv=RRUN_DIRECT_JOB_ID={direct_job_id}" in result["argv"]


@pytest.mark.parametrize(
    "module,key",
    [(slurm, "queue"), (torque, "partition"), (direct, "nodes"), (torque, "exclude_nodes"), (direct, "only_nodes")],
)
def test_unexpressible_resource_refused(module, key):
    job = {"name": "main", "resources": {key: "x"}, "after": {}}
    with pytest.raises(LedgerError, match=key) as exc:
        module.render_submit(job, run_id="p/r", run_dir="/runs/p/r", script="/runs/p/r/job")
    assert exc.value.code == "resource_unsupported"


def test_direct_refuses_dependencies(job):
    with pytest.raises(LedgerError, match="dependencies"):
        direct.render_submit(job, run_id="p/r", run_dir="/runs/p/r", script="/runs/p/r/job")


def test_torque_tasks_are_encoded_or_refused():
    job = {"name": "main", "after": {}, "resources": {"nodes": 2, "tasks": 4, "cpus": 3}}
    result = torque.render_submit(job, run_id="p/20261206T0000Z-abcdef", run_dir="/run", script="/run/job")
    assert result["directives"] == ["#PBS -l nodes=2:ppn=6"]
    job["resources"]["tasks"] = 3
    with pytest.raises(LedgerError, match="tasks"):
        torque.render_submit(job, run_id="p/20261206T0000Z-abcdef", run_dir="/run", script="/run/job")


@pytest.mark.parametrize(
    "mode,array,expected",
    [
        ("ok", True, "afterokarray"),
        ("any", True, "afteranyarray"),
        ("ok", False, "afterok"),
        ("any", False, "afterany"),
    ],
)
def test_torque_predecessor_kind(mode, array, expected):
    job = {"name": "join", "after": {"compose": mode}, "dependency_arrays": {"compose": array}, "resources": {}}
    argv = torque.render_submit(job, run_id="p/20261206T0000Z-1a2b3c", run_dir="/runs/x", script="/runs/x/job")["argv"]
    assert argv[argv.index("-W") + 1] == f"depend={expected}:{{compose}}"
    del job["dependency_arrays"]
    with pytest.raises(ValueError, match="array status"):
        torque.render_submit(job, run_id="p/20261206T0000Z-1a2b3c", run_dir="/runs/x", script="/runs/x/job")


@pytest.mark.parametrize(
    "name,expected", [("compose", "r1a2b3c-compose"), ("a_very-long-name", "r1a2b3c-a_very-"), ("x", "r1a2b3c-x")]
)
@pytest.mark.parametrize("suffix", ["1a2b3c", "1a2b3c4d5e6f"])
def test_torque_name_variables_and_streams(name, expected, suffix):
    job = {"name": name, "after": {}, "resources": {}}
    run_id = "proj/20261206T0000Z-" + suffix
    argv = torque.render_submit(job, run_id=run_id, run_dir="/runs/x", script="/runs/x/job")["argv"]
    ident = argv[argv.index("-N") + 1]
    assert ident == expected
    assert len(ident) <= 15 and re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", ident)
    assert argv[argv.index("-v") + 1] == f"RRUN_RUN_ID={run_id},RRUN_JOB={name}"
    assert argv[argv.index("-o") + 1] == argv[argv.index("-e") + 1] == "/runs/x/state/"
    dry = torque.render_submit(job, run_id="{run_id}", run_dir="{run_dir}", script="job")["argv"]
    dry_name = dry[dry.index("-N") + 1]
    assert re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,14}", dry_name)
    assert dry_name.replace("RRUNID", "1a2b3c") == expected


def test_afteranyarray_runs_after_failed_array(scheduler, tmp_path):
    run_dir = tmp_path / "run"
    (run_dir / "state").mkdir(parents=True)
    run_id = "p/20261206T0000Z-1a2b3c"
    parent = run_dir / "parent.sh"
    parent.write_text("#!/bin/sh\nexit 1\n")
    parent.chmod(0o755)
    child = run_dir / "child.sh"
    child.write_text("#!/bin/sh\nexit 0\n")
    child.chmod(0o755)
    parent_job = {"name": "first", "resources": {}, "after": {}, "array": "0-1"}
    child_job = {"name": "next", "resources": {}, "after": {"first": "any"}, "dependency_arrays": {"first": True}}
    first = torque.render_submit(parent_job, run_id=run_id, run_dir=str(run_dir), script=str(parent))
    second = torque.render_submit(child_job, run_id=run_id, run_dir=str(run_dir), script=str(child))
    parent_id = scheduler.command(*first["argv"]).stdout.strip()
    child_argv = [arg.replace("{first}", parent_id) for arg in second["argv"]]
    child_id = scheduler.command(*child_argv).stdout.strip()
    scheduler.wait("torque", parent_id, "FAILED")
    scheduler.wait("torque", child_id, "COMPLETED")
    assert parent_id.endswith("[].server")
