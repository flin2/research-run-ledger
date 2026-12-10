# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise real scripts through the local scheduler stand-in."""

import subprocess
import time

import pytest

from rrun.model.parsers.slurm import SACCT_ARGS, SQUEUE_ARGS, parse_sacct, parse_squeue
from rrun.model.parsers.torque import QSTAT_ARGS, parse_qstat


def script(path, body):
    path.write_text("#!/bin/sh\n" + body + "\n")
    return str(path)


def queue(s):
    return parse_squeue(s.command("squeue", *(x.format(user="alice") for x in SQUEUE_ARGS)).stdout)


def accounting(s):
    return parse_sacct(s.command("sacct", *(x.format(start="1970-01-01T00:00:00") for x in SACCT_ARGS)).stdout)


def torque(s):
    return parse_qstat(s.command("qstat", *QSTAT_ARGS).stdout)


def test_slurm_execution_and_accounting(scheduler, tmp_path):
    job = scheduler.command("sbatch", "--parsable", script(tmp_path / "job", "exit 7")).stdout.strip()
    scheduler.wait("slurm", job, "FAILED")
    row = accounting(scheduler).jobs[0]
    assert row.exit_status == 7 and row.exit_signal == 0
    assert queue(scheduler) == ()
    assert "node[001-002]" in scheduler.command("sinfo").stdout
    assert "JobState=FAILED" in scheduler.command("scontrol", "show", "job", job).stdout
    scheduler.accounting(False)
    failed = subprocess.run(
        ["sacct", *(x.format(start="1970-01-01T00:00:00") for x in SACCT_ARGS)], capture_output=True, text=True
    )
    assert failed.returncode != 0 and not parse_sacct(failed.stderr).available


def test_torque_execution_and_purge(scheduler, tmp_path):
    job = scheduler.command("qsub", script(tmp_path / "job", "exit 9")).stdout.strip()
    scheduler.wait("torque", job, "FAILED")
    assert torque(scheduler)[0].exit_status == 9
    assert "node001" in scheduler.command("pbsnodes", "-x").stdout
    scheduler.purge_after("torque", 0.3)
    scheduler.wait_until(lambda: not torque(scheduler))
    assert torque(scheduler) == ()


def test_array_and_dependency(scheduler, tmp_path):
    gate = tmp_path / "gate"
    parent_script = script(tmp_path / "parent", f'while [ ! -e "{gate}" ]; do sleep 0.05; done')
    parent = scheduler.command("sbatch", "--parsable", parent_script).stdout.strip()
    task = script(tmp_path / "array", 'test "$SLURM_ARRAY_TASK_ID" != 1')
    child = scheduler.command(
        "sbatch", "--parsable", "--array=0-2%1", f"--dependency=afterok:{parent}", task
    ).stdout.strip()
    assert any(r.job_id.base == child and r.state == "PENDING" for r in queue(scheduler))
    gate.touch()
    scheduler.wait("slurm", parent, "COMPLETED")
    scheduler.wait("slurm", child, "COMPLETED", index=0)
    scheduler.wait("slurm", child, "FAILED", index=1)
    scheduler.wait("slurm", child, "COMPLETED", index=2)
    assert {r.job_id.index: r.exit_status for r in accounting(scheduler).jobs if r.job_id.base == child} == {
        0: 0,
        1: 1,
        2: 0,
    }


def test_requeue(scheduler, tmp_path):
    job = scheduler.command("sbatch", "--parsable", script(tmp_path / "job", "exit 0")).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    started = scheduler.rows("slurm")[0]["start"]
    scheduler.wait_until(lambda: int(time.time()) > int(started))
    scheduler.command("scontrol", "requeue", job)
    scheduler.wait("slurm", job, "COMPLETED", restart=1)
    rows = accounting(scheduler).jobs
    assert [r.restart for r in rows] == [0, 1]
    assert rows[0].started_at < rows[1].started_at


@pytest.mark.parametrize("submit,cancel,kind", [("sbatch", "scancel", "slurm"), ("qsub", "qdel", "torque")])
def test_cancel(scheduler, tmp_path, submit, cancel, kind):
    job = scheduler.command(submit, script(tmp_path / "job", "sleep 30 & wait")).stdout.strip().split()[-1]
    scheduler.wait(kind, job, "RUNNING")
    assert queue(scheduler) if kind == "slurm" else torque(scheduler)
    scheduler.command(cancel, job)
    scheduler.wait(kind, job, "CANCELLED")


def test_invalid_option(scheduler, tmp_path):
    bad = subprocess.run(["sbatch", "--nonsense", script(tmp_path / "job", "exit 0")], capture_output=True, text=True)
    assert bad.returncode != 0 and "error" in bad.stderr


@pytest.mark.parametrize("submit,kind", [("sbatch", "slurm"), ("qsub", "torque")])
def test_script_signal(scheduler, tmp_path, submit, kind):
    job = scheduler.command(submit, script(tmp_path / "job", "kill -TERM $$")).stdout.strip().split()[-1]
    scheduler.wait(kind, job, "FAILED")
    row = accounting(scheduler).jobs[0] if kind == "slurm" else torque(scheduler)[0]
    assert row.exit_signal == 15


def test_hold_release_and_throttle(scheduler, tmp_path):
    gate = tmp_path / "gate"
    parent_script = script(tmp_path / "parent", f'while [ ! -e "{gate}" ]; do sleep 0.05; done')
    parent = scheduler.command("sbatch", "--parsable", parent_script).stdout.strip()
    child = scheduler.command(
        "sbatch", "--parsable", "--array=0-1%1", f"--dependency=afterok:{parent}", script(tmp_path / "child", "exit 0")
    ).stdout.strip()
    scheduler.command("scontrol", "hold", child)
    scheduler.command("scontrol", "update", f"JobId={child}", "ArrayTaskThrottle=2")
    gate.touch()
    scheduler.wait("slurm", parent, "COMPLETED")
    scheduler.wait("slurm", child, "PENDING")
    assert all(r["hold"] and r["throttle"] == 2 for r in scheduler.rows("slurm") if r["id"] == int(child))
    scheduler.command("scontrol", "release", child)
    scheduler.wait("slurm", child, "COMPLETED")


def test_capacity_formats(scheduler):
    from rrun.model.parsers.capacity import slurm_partitions, slurm_sinfo, torque_nodes, torque_queues

    assert slurm_sinfo(scheduler.command("sinfo", "-h", "-o", "%P|%t|%D").stdout)[0]["nodes"] == 2
    assert (
        slurm_partitions(scheduler.command("scontrol", "show", "partition", "-o").stdout)[0]["PartitionName"]
        == "general"
    )
    assert len(torque_nodes(scheduler.command("pbsnodes", "-x").stdout)) == 2
    assert torque_queues(scheduler.command("qstat", "-Q", "-f").stdout)[0]["name"] == "general"
    assert "alice" in scheduler.command("sacctmgr", "-n", "-P", "show", "assoc", "where", "user=alice").stdout


def test_job_environment_and_output_paths(scheduler, tmp_path):
    out = tmp_path / "out-%A-%a"
    err = tmp_path / "err-%A-%a"
    job = scheduler.command(
        "sbatch",
        "--parsable",
        "--array=0-0",
        f"--output={out}",
        f"--error={err}",
        script(
            tmp_path / "job",
            'printf "%s:%s:%s" "$SLURM_JOB_ID" "$SLURM_ARRAY_TASK_ID" "$SLURM_RESTART_COUNT"; echo error >&2',
        ),
    ).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    assert (tmp_path / f"out-{job}-0").read_text() == f"{job}:0:0"
    assert (tmp_path / f"err-{job}-0").read_text() == "error\n"


def test_slurm_queue_purge(scheduler, tmp_path):
    scheduler.purge_after("slurm", 0.5)
    job = scheduler.command("sbatch", "--parsable", script(tmp_path / "job", "exit 0")).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    assert queue(scheduler)[0].state == "COMPLETED"
    scheduler.wait_until(lambda: not queue(scheduler))


def test_cancel_reaches_children(scheduler, tmp_path):
    import shlex

    ready = tmp_path / "ready"
    stopped = tmp_path / "stopped"
    body = (
        f"trap 'echo stopped > {shlex.quote(str(stopped))}; exit' TERM; "
        f"touch {shlex.quote(str(ready))}; while :; do sleep 0.1; done"
    )
    child = script(tmp_path / "child", body)
    parent = script(tmp_path / "parent", f"/bin/sh {shlex.quote(child)} & wait")
    job = scheduler.command("sbatch", "--parsable", parent).stdout.strip()
    scheduler.wait_until(ready.exists)
    scheduler.command("scancel", job)
    scheduler.wait_until(stopped.exists)


def test_torque_array_environment(scheduler, tmp_path):
    output = tmp_path / "out-%a"
    job = scheduler.command(
        "qsub", "-t", "0-1", "-o", str(output), script(tmp_path / "job", 'echo "$PBS_JOBID:$PBS_ARRAYID"')
    ).stdout.strip()
    assert job.endswith("[].server")
    scheduler.wait("torque", job, "COMPLETED")
    assert {row.index for row in torque(scheduler)} == {0, 1}
    assert (tmp_path / "out-1").read_text().strip() == job.replace("[]", "[1]") + ":1"


def test_torque_array_dependency(scheduler, tmp_path):
    gate = tmp_path / "gate"
    parent_script = script(tmp_path / "parent", f'while [ ! -e "{gate}" ]; do sleep 0.05; done')
    parent = scheduler.command("qsub", "-t", "0-1", parent_script).stdout.strip()
    child = scheduler.command(
        "qsub", "-W", f"depend=afterok:{parent}", script(tmp_path / "child", "exit 0")
    ).stdout.strip()
    scheduler.wait("torque", child, "PENDING")
    gate.touch()
    scheduler.wait("torque", parent, "COMPLETED")
    scheduler.wait("torque", child, "COMPLETED")


def test_requeue_running_job(scheduler, tmp_path):
    task = script(tmp_path / "job", 'if [ "$SLURM_RESTART_COUNT" = 0 ]; then sleep 30; fi')
    job = scheduler.command("sbatch", "--parsable", task).stdout.strip()
    scheduler.wait("slurm", job, "RUNNING")
    scheduler.command("scontrol", "requeue", job)
    scheduler.wait("slurm", job, "COMPLETED", restart=1)
    assert [row.state for row in accounting(scheduler).jobs] == ["CANCELLED", "COMPLETED"]


def test_cancel_escalates_if_signal_ignored(scheduler, tmp_path):
    import os

    ready = tmp_path / "ready"
    job = scheduler.command(
        "sbatch", "--parsable", script(tmp_path / "job", f"trap '' TERM; touch '{ready}'; sleep 30")
    ).stdout.strip()
    scheduler.wait_until(ready.exists)
    pid = scheduler.rows("slurm")[0]["pid"]
    scheduler.command("scancel", job)

    def exited():
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False

    scheduler.wait_until(exited)


def test_torque_captured_fields_and_resources(scheduler, tmp_path):
    """Compare the running array record with torque/capture-3-unknown-version.txt."""
    import re
    import xml.etree.ElementTree as ET
    from pathlib import Path

    fixture = Path(__file__).parents[1] / "fixtures/scheduler/torque/capture-3-unknown-version.txt"
    capture = fixture.read_text()
    reference = ET.fromstring(capture[: capture.index("</Data>") + len("</Data>")]).find("Job")
    gate = tmp_path / "gate"
    task = script(tmp_path / "job", f'while [ ! -e "{gate}" ]; do sleep 0.05; done')
    output, error = tmp_path / "output", tmp_path / "error"
    submitted = scheduler.command(
        "qsub",
        "-t",
        "0-0",
        "-N",
        "example",
        "-l",
        "nodes=2:ppn=8,walltime=01:02:03,mem=4gb",
        "-o",
        str(output),
        "-e",
        str(error),
        task,
    ).stdout.strip()
    scheduler.wait("torque", submitted, "RUNNING")

    def current():
        return ET.fromstring(scheduler.command("qstat", "-x", "-t").stdout).find("Job")

    running = current()
    assert [el.tag for el in running] == [el.tag for el in reference]
    for nested in ("resources_used", "Resource_List", "Walltime", "req_information"):
        assert [el.tag for el in running.find(nested).iter()] == [el.tag for el in reference.find(nested).iter()]
    assert running.findtext("Job_Owner") == "alice@server"
    assert running.findtext("server") == "server"
    assert running.findtext("euser") == "alice" and running.findtext("egroup") == "lab1"
    assert running.findtext("Job_Name") == "example"
    assert running.findtext("Output_Path") == str(output)
    assert running.findtext("Error_Path") == str(error)
    assert running.findtext("Resource_List/nodes") == "2:ppn=8"
    assert running.findtext("Resource_List/nodect") == "2"
    assert running.findtext("Resource_List/walltime") == "01:02:03"
    assert running.findtext("Resource_List/mem") == "4gb"
    assert "nodes=2:ppn=8" in running.findtext("submit_args")
    assert running.findtext("Variable_List")
    assert re.fullmatch(r"\d+:\d{2}:\d{2}", running.findtext("resources_used/walltime"))
    for tag in ("ctime", "qtime", "mtime", "etime", "start_time", "start_count"):
        assert running.findtext(tag).isdigit()
    scheduler.wait_until(lambda: int(time.time()) > int(scheduler.rows("torque")[0]["start"]) + 1)
    gate.touch()
    scheduler.wait("torque", submitted, "COMPLETED")
    finished = current()
    # No finished Torque job exists in the recorded fixtures: extend the running reference only with terminal fields.
    assert [el.tag for el in finished] == [el.tag for el in reference] + ["comp_time", "exit_status"]
    assert finished.findtext("exit_status") == "0" and finished.findtext("comp_time").isdigit()
    assert finished.findtext("resources_used/walltime") != "00:00:00"
    assert parse_qstat(scheduler.command("qstat", "-x", "-t").stdout)[0].exit_status == 0


def test_torque_default_resources(scheduler, tmp_path):
    import xml.etree.ElementTree as ET

    job = scheduler.command("qsub", script(tmp_path / "job", "exit 0")).stdout.strip()
    scheduler.wait("torque", job, "COMPLETED")
    fields = ET.fromstring(scheduler.command("qstat", "-x", "-t").stdout).find("Job/Resource_List")
    assert [(element.tag, element.text) for element in fields] == [
        ("nodes", "1:ppn=4"),
        ("mem", "8gb"),
        ("walltime", "40:00:00"),
        ("nodect", "1"),
    ]


def test_slurm_captured_queue_and_accounting_fields(scheduler, tmp_path):
    """Compare queue/array rows with slurm/queue-unknown-version.txt and slurm/array-unknown-version.txt."""
    import re
    from pathlib import Path

    fixtures = Path(__file__).parents[1] / "fixtures/scheduler/slurm"
    queue_reference = [line.split("|") for line in (fixtures / "queue-unknown-version.txt").read_text().splitlines()]
    accounting_reference = (fixtures / "array-unknown-version.txt").read_text().splitlines()[0].split("|")
    gate = tmp_path / "gate"
    task = script(tmp_path / "job", f'while [ ! -e "{gate}" ]; do sleep 0.05; done')
    parent = scheduler.command("sbatch", "--parsable", "--array=0-1%1", task).stdout.strip()
    scheduler.wait_until(lambda: any(row["state"] == "RUNNING" for row in scheduler.rows("slurm")))
    scheduler.wait_until(lambda: len(scheduler.rows("slurm")) == 2)
    raw_queue = scheduler.command("squeue", *(x.format(user="alice") for x in SQUEUE_ARGS)).stdout.splitlines()
    rows = [line.split("|") for line in raw_queue]
    running = next(row for row in rows if row[1] == "RUNNING")
    pending = next(row for row in rows if row[1] == "PENDING")
    assert len(running) == len(queue_reference[0]) == 3 and running[1:] == queue_reference[0][1:]
    assert len(pending) == len(queue_reference[1]) == 3 and pending[1:] == queue_reference[1][1:]
    assert re.fullmatch(r"\d+_\d+", running[0]) and re.fullmatch(r"\d+_\d+", pending[0])
    gate.touch()
    scheduler.wait("slurm", parent, "COMPLETED")
    raw = scheduler.command("sacct", *(x.format(start="1970-01-01T00:00:00") for x in SACCT_ARGS)).stdout.splitlines()
    job = next(line.split("|") for line in raw if line.startswith(running[0] + "|"))
    batch = next(line.split("|") for line in raw if line.startswith(running[0] + ".batch|"))
    assert len(job) == len(batch) == len(accounting_reference) == 11
    assert job[0] == job[1] == running[0]
    assert batch[0] == batch[1] == running[0] + ".batch" and batch[2:] == job[2:]
    assert job[2] == accounting_reference[2] == "COMPLETED"
    assert re.fullmatch(r"\d+:\d+", job[3]) and all(value.isdigit() for value in job[4:7])
    assert re.fullmatch(r"node\d+", job[7]) and job[8].isdigit()
    assert re.fullmatch(r"\d+:\d{2}:\d{2}", job[9]) and job[10].isdigit()
    parsed = parse_sacct("\n".join(raw))
    assert any(row.job_id.step == "batch" for row in parsed.steps)


@pytest.mark.parametrize(
    "argv,parser",
    [
        (("sinfo", "-h", "-o", "%P|%t|%D"), "slurm_sinfo"),
        (("scontrol", "show", "partition", "-o"), "slurm_partitions"),
        (
            (
                "sacctmgr",
                "-n",
                "-P",
                "show",
                "assoc",
                "where",
                "user=alice",
                "format=Cluster,Account,User,Partition,QOS,GrpJobs,MaxJobs,MaxSubmitJobs,MaxWall",
            ),
            "slurm_associations",
        ),
        (("pbsnodes", "-x"), "torque_nodes"),
        (("qstat", "-Q", "-f"), "torque_queues"),
    ],
)
def test_exact_driver_capacity_form(scheduler, argv, parser):
    from rrun.model.parsers import capacity

    assert getattr(capacity, parser)(scheduler.command(*argv).stdout)


@pytest.mark.parametrize("with_restarts", [True, False])
def test_rich_slurm_accounting_form(scheduler, tmp_path, with_restarts):
    from rrun.endpoint.reconcile import SACCT_USAGE_FIELDS, SACCT_USAGE_FIELDS_NO_RESTARTS

    job = scheduler.command("sbatch", "--parsable", script(tmp_path / "usage", "sleep 10")).stdout.strip()
    scheduler.wait("slurm", job, "RUNNING")
    argv = ["sacct", "-n", "-P", "--duplicates", "-S", "1970-01-01T00:00:00", "-o"]
    fields = SACCT_USAGE_FIELDS
    if not with_restarts:
        scheduler.slurm_without_restarts()
        rejected = subprocess.run([*argv, fields], capture_output=True, text=True, env=scheduler.env, check=False)
        assert rejected.returncode == 1
        assert rejected.stderr == 'sacct: error: Invalid field requested: "Restarts"\n'
        fields = SACCT_USAGE_FIELDS_NO_RESTARTS
    result = scheduler.command(*argv, fields).stdout.splitlines()
    rows = [row.split("|") for row in result]
    assert [row[1] for row in rows] == [job, job + ".batch"]
    assert all(len(row) == 8 + with_restarts and row[3] == "00:00:00" and row[4] == "0K" for row in rows)


def test_torque_rerun_preserves_attempt_and_shows_latest(scheduler, tmp_path):
    import xml.etree.ElementTree as ET

    marker = tmp_path / "first"
    task = script(tmp_path / "job", f'if [ ! -f "{marker}" ]; then touch "{marker}"; exit 1; fi')
    job = scheduler.command("qsub", "-t", "0-0", task).stdout.strip()
    scheduler.wait("torque", job, "FAILED", index=0, restart=0)
    scheduler.command("qrerun", job)
    scheduler.wait("torque", job, "COMPLETED", index=0, restart=1)
    rows = scheduler.rows("torque")
    assert [(row["restart"], row["state"]) for row in rows] == [(0, "FAILED"), (1, "COMPLETED")]
    document = ET.fromstring(scheduler.command("qstat", "-x", "-t").stdout)
    jobs = document.findall("Job")
    assert len(jobs) == 1
    assert jobs[0].findtext("Job_Id") == job.replace("[]", "[0]")
    assert jobs[0].findtext("start_count") == "2" and jobs[0].findtext("exit_status") == "0"
    parsed = torque(scheduler)
    assert len(parsed) == 1 and parsed[0].exit_status == 0


def test_sacct_strict_start_and_end_bound(scheduler, tmp_path):
    job = scheduler.command("sbatch", "--parsable", script(tmp_path / "job", "exit 0")).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    args = [x.format(start="2026-01-01") for x in SACCT_ARGS]
    bad = subprocess.run(["sacct", *args], capture_output=True, text=True)
    assert bad.returncode != 0 and "error" in bad.stderr
    future = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() + 60))
    assert not scheduler.command("sacct", *(x.format(start=future) for x in SACCT_ARGS)).stdout
