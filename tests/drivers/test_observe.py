# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Driver evidence across framed local sessions and failed polls."""

import time
import os
from pathlib import Path
import pwd
import sys

import pytest

import rrun.endpoint as endpoint
from rrun.common.output import ToolError
from rrun.common.session import Session, endpoint_modules
from rrun.common.transport import LocalProcessTransport
from rrun.drivers.slurm import SlurmDriver
from rrun.drivers.torque import TorqueDriver

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "scheduler"


def stub(tmp_path, name, contents, status=0):
    fixture = tmp_path / (name + ".txt")
    fixture.write_text(contents)
    program = tmp_path / name
    program.write_text(
        f"#!{sys.executable}\nimport sys\nsys.stdout.write(open({str(fixture)!r}).read())\nsys.exit({status})\n"
    )
    program.chmod(0o700)
    return str(program)


def open_session(tmp_path):
    return Session.open(
        LocalProcessTransport(sys.executable, cwd=tmp_path),
        user=pwd.getpwuid(os.getuid()).pw_name,
        hostnames=["*"],
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=["observe"],
    )


@pytest.mark.parametrize("scheduler", ["slurm", "torque"])
def test_observe_recorded_output_over_local_transport(tmp_path, scheduler):
    if scheduler == "slurm":
        commands = {
            "squeue": stub(tmp_path, "squeue", (FIXTURES / "slurm/queue-unknown-version.txt").read_text()),
            "sacct": stub(tmp_path, "sacct", (FIXTURES / "slurm/requeue-unknown-version.txt").read_text()),
        }
        driver = SlurmDriver("site", commands=commands)
    else:
        commands = {"qstat": stub(tmp_path, "qstat", (FIXTURES / "torque/capture-3-unknown-version.txt").read_text())}
        driver = TorqueDriver("site", commands=commands)
    with open_session(tmp_path) as session:
        observation = driver.observe(session, user="alice", since=1767225600, receipts=[])
    assert observation.complete, observation.error
    assert observation.executions
    assert driver.accounting(observation).status == "available"
    if scheduler == "slurm":
        assert observation.executions[("30", 1, 0)].reason == "Resources"
        completed = observation.executions[("10", None, 1)]
        assert completed.evidence.scheduler_state == "COMPLETED" and completed.state == "succeeded"
    else:
        assert all(
            value.evidence.scheduler_state and value.state == "running" for value in observation.executions.values()
        )


def test_accounting_unavailable(tmp_path):
    driver = SlurmDriver(
        "site",
        commands={
            "squeue": stub(tmp_path, "squeue", "30|RUNNING|None\n"),
            "sacct": stub(tmp_path, "sacct", "accounting storage is disabled", status=1),
        },
    )
    with open_session(tmp_path) as session:
        observation = driver.observe(session, user="alice", since=1767225600, receipts=[])
    assert not observation.complete and observation.accounting.status == "unavailable"
    assert "accounting storage" in observation.accounting.message
    assert observation.executions[("30", None, 0)].evidence.scheduler_state == "RUNNING"
    assert not any(entry.evidence.deleted for entry in observation.executions.values())


def test_slurm_falls_back_once_per_endpoint_process(tmp_path, scheduler):
    import json

    from rrun.endpoint.reconcile import SACCT_FIELDS, SACCT_FIELDS_NO_RESTARTS

    scheduler.slurm_without_restarts()
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    args_path = tmp_path / "arguments.jsonl"
    wrapped = tmp_path / "sacct"
    original = str(scheduler.bin / "sacct")
    wrapped.write_text(
        f"#!{sys.executable}\nimport json, os, sys\n"
        f"with open({str(args_path)!r}, 'a') as f: f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        f"os.execv({original!r}, [{original!r}, *sys.argv[1:]])\n"
    )
    wrapped.chmod(0o700)
    driver = SlurmDriver("site", commands={"sacct": str(wrapped)})
    for _ in range(2):
        with open_session(tmp_path) as session:
            for _ in range(2):
                observation = driver.observe(session, user="alice", since=1767225600, receipts=[])
                assert observation.complete, observation.error
                assert observation.executions[(job, None, 0)].state == "succeeded"
                assert observation.accounting.jobs[0].restart is None

    calls = [json.loads(line) for line in args_path.read_text().splitlines()]
    assert [call[-1] for call in calls] == [SACCT_FIELDS, SACCT_FIELDS_NO_RESTARTS, SACCT_FIELDS_NO_RESTARTS] * 2
    assert all(call[:-1] == calls[0][:-1] for call in calls)


def test_incomplete_torque_document(tmp_path):
    driver = TorqueDriver("site", commands={"qstat": stub(tmp_path, "qstat", "<Data><Job><Job_Id>1</Job_Id>")})
    with open_session(tmp_path) as session:
        observation = driver.observe(session, user="alice", since=1767225600, receipts=[])
    assert not observation.complete and "parse" in observation.error and not observation.executions


class CutSession:
    def request(self, op, args, *, timeout):
        raise ToolError("unreachable", "cut reply", exit_class="unreachable")


@pytest.mark.parametrize("driver", [SlurmDriver, TorqueDriver])
def test_cut_reply_is_incomplete(driver):
    observation = driver("site").observe(CutSession(), user="alice", since=1767225600, receipts=[])
    assert not observation.complete and observation.executions == {} and "transport" in observation.error


def test_capacity_fixtures(tmp_path):
    commands = {
        "sinfo": stub(tmp_path, "sinfo", (FIXTURES / "slurm/sinfo-capacity-unknown-version.txt").read_text()),
        "scontrol": stub(
            tmp_path, "scontrol", (FIXTURES / "slurm/partitions-capacity-unknown-version.txt").read_text()
        ),
        "sacctmgr": stub(
            tmp_path, "sacctmgr", (FIXTURES / "slurm/associations-capacity-unknown-version.txt").read_text()
        ),
        "pbsnodes": stub(tmp_path, "pbsnodes", (FIXTURES / "torque/nodes-capacity-unknown-version.txt").read_text()),
        "qstat": stub(tmp_path, "qstat", (FIXTURES / "torque/queues-capacity-unknown-version.txt").read_text()),
    }
    with open_session(tmp_path) as session:
        slurm = SlurmDriver("site", commands=commands).capacity(session, user="alice")
        torque = TorqueDriver("site", commands=commands).capacity(session, user="alice")
    assert slurm.complete and slurm.summaries["sinfo"][0]["nodes"] == 4
    assert slurm.summaries["scontrol"][0]["MaxNodes"] == "4"
    assert slurm.summaries["sacctmgr"][0]["max_jobs"] == "20"
    assert torque.complete and torque.summaries["pbsnodes"][0]["state"] == "free"
    assert torque.summaries["qstat"][0]["max_running"] == "50"


def test_cut_framed_reply_is_not_applied():
    from support.scripted import ScriptedTransport

    with Session.open(
        ScriptedTransport(cut_reply=True, replies={"observe_scheduler": {"commands": {}}}),
        user="alice",
        hostnames=["node*.example"],
        package="rrun.endpoint",
        modules={},
        ops=["observe"],
    ) as session:
        observation = TorqueDriver("site").observe(session, user="alice", since=1767225600, receipts=[])
    assert not observation.complete and not observation.executions and "transport" in observation.error


def test_receipt_only_execution(tmp_path):
    receipt = tmp_path / "exit_status.37.2.r1"
    receipt.write_text("0\n")
    driver = SlurmDriver(
        "site", commands={"squeue": stub(tmp_path, "squeue", ""), "sacct": stub(tmp_path, "sacct", "")}
    )
    with open_session(tmp_path) as session:
        observation = driver.observe(
            session, user="alice", since=1767225600, receipts=[{"job_id": "37", "path": str(receipt)}]
        )
    assert observation.complete
    assert observation.executions[("37", 2, 1)].evidence.exit_receipt == 0


def test_exact_broad_queries(tmp_path):
    import json

    args_path = tmp_path / "arguments.jsonl"
    script = tmp_path / "command"
    script.write_text(
        f"#!{sys.executable}\nimport json, sys\n"
        f"with open({str(args_path)!r}, 'a') as f: f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "print('<Data/>' if '-x' in sys.argv else '')\n"
    )
    script.chmod(0o700)
    with open_session(tmp_path) as session:
        assert (
            SlurmDriver("site", commands={"squeue": str(script), "sacct": str(script)})
            .observe(session, user="alice", since=1767225600, receipts=[])
            .complete
        )
        assert (
            TorqueDriver("site", commands={"qstat": str(script)})
            .observe(session, user="alice", since=1767225600, receipts=[])
            .complete
        )
    queue, accounting, torque = [json.loads(line) for line in args_path.read_text().splitlines()]
    assert queue == ["-h", "-r", "-u", "alice", "-o", "%i|%T|%r"]
    assert "--duplicates" in accounting and accounting[accounting.index("-S") + 1] == time.strftime(
        "%Y-%m-%dT%H:%M:%S", time.localtime(1767225600)
    )
    assert "-j" not in accounting and torque == ["-x", "-t"]


def test_torque_purge_keeps_identity_and_discovers_a_restart(tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    (state / "exit_status.42.r4").write_text("1\n")

    def snapshot(native_state, count=""):
        return (
            "<Data><Job><Job_Id>37.server</Job_Id><Job_Owner>alice@host</Job_Owner>"
            f"<job_state>{native_state}</job_state>{count}</Job></Data>"
        )

    driver = TorqueDriver("site", commands={"qstat": stub(tmp_path, "qstat", snapshot("Q"))})
    poll = {"user": "alice", "since": 1767225600, "receipts": [{"job_id": "37.server", "path": str(state)}]}
    first_start = "<start_count>1</start_count>"
    with open_session(tmp_path) as session:
        queued = driver.observe(session, **poll)
        stub(tmp_path, "qstat", snapshot("R", first_start))
        running = driver.observe(session, **poll)
        (state / "exit_status.37.r0").write_text("0\n")
        stub(tmp_path, "qstat", snapshot("C", first_start))
        terminal = driver.observe(session, **poll)
        stub(tmp_path, "qstat", "<Data/>")
        purged = driver.observe(session, **poll)
        (state / "exit_status.37.r1").write_text("2\n")
        restarted = driver.observe(session, **poll)
    key = ("37.server", None, 0)
    for observation, canonical in [
        (queued, "pending"),
        (running, "running"),
        (terminal, "succeeded"),
        (purged, "succeeded"),
    ]:
        assert observation.complete, observation.error
        assert set(observation.executions) == {key}
        assert observation.executions[key].state == canonical
    assert terminal.executions[key].evidence.exit_receipt == 0
    assert restarted.complete, restarted.error
    assert set(restarted.executions) == {key, ("37.server", None, 1)}
    assert restarted.executions[("37.server", None, 1)].state == "failed"


def test_torque_filters_snapshot_and_accounting_by_user(tmp_path):
    command = stub(
        tmp_path,
        "qstat",
        "<Data>"
        "<Job><Job_Id>7.server</Job_Id><job_state>R</job_state><Job_Owner>alice@host</Job_Owner></Job>"
        "<Job><Job_Id>8.server</Job_Id><job_state>C</job_state><Job_Owner>bob@host</Job_Owner>"
        "<euser>bob</euser></Job>"
        "<Job><Job_Id>9.server</Job_Id><job_state>Q</job_state><euser>alice</euser></Job>"
        "</Data>",
    )
    with open_session(tmp_path) as session:
        observation = TorqueDriver("site", commands={"qstat": command}).observe(
            session, user="alice", since=1767225600, receipts=[]
        )
    assert observation.complete
    assert set(observation.executions) == {("7.server", None, 0), ("9.server", None, 0)}
    assert [(r.job_id, r.owner, r.euser) for r in observation.accounting.jobs] == [
        ("7.server", "alice@host", None),
        ("9.server", None, "alice"),
    ]


def test_torque_rerun_has_distinct_execution_keys(tmp_path):
    def snapshot(restart):
        return (
            "<Data><Job><Job_Id>37.server</Job_Id><Job_Owner>alice@host</Job_Owner><job_state>R</job_state>"
            f"<start_count>{restart}</start_count></Job></Data>"
        )

    driver = TorqueDriver("site", commands={"qstat": stub(tmp_path, "qstat", snapshot(1))})
    poll = {"user": "alice", "since": 1767225600, "receipts": []}
    with open_session(tmp_path) as session:
        first = driver.observe(session, **poll)
        stub(tmp_path, "qstat", snapshot(2))
        second = driver.observe(session, **poll)
    for observation, restart in [(first, 0), (second, 1)]:
        assert observation.complete
        assert set(observation.executions) == {("37.server", None, restart)}
        assert observation.executions[("37.server", None, restart)].evidence.restart == restart


@pytest.mark.parametrize("scheduler", ["slurm", "torque"])
def test_rejected_accounting_cannot_supply_node(tmp_path, scheduler):
    state = tmp_path / "state"
    state.mkdir()
    (state / "attempt_started.37.r1").write_text("110\n")
    (state / "exit_status.37.r1").write_text("1\n")
    (state / "exit_status.37.r0").write_text("0\n")
    if scheduler == "slurm":
        job_id = "37"
        driver = SlurmDriver(
            "site",
            commands={
                "squeue": stub(tmp_path, "squeue", ""),
                "sacct": stub(
                    tmp_path,
                    "sacct",
                    "37|37|COMPLETED|0:0|90|95|99|node002|1|4|0\n37|37|COMPLETED|0:0|100|101|105|node001|1|4|1\n",
                ),
            },
        )
    else:
        job_id = "37.server"
        command = stub(
            tmp_path,
            "qstat",
            "<Data><Job><Job_Id>37.server</Job_Id><Job_Owner>alice@host</Job_Owner><job_state>C</job_state>"
            "<exit_status>0</exit_status><comp_time>105</comp_time><exec_host>node001</exec_host>"
            "<start_count>2</start_count></Job></Data>",
        )
        driver = TorqueDriver("site", commands={"qstat": command})
    with open_session(tmp_path) as session:
        observation = driver.observe(
            session, user="alice", since=1767225600, receipts=[{"job_id": job_id, "path": str(state)}]
        )
    assert observation.complete, observation.error
    rejected = observation.executions[(job_id, None, 1)]
    assert rejected.evidence.scheduler_state is None and rejected.node_list is None
    assert rejected.state == "failed"
    assert observation.executions[(job_id, None, 0)].node_list == ("node002" if scheduler == "slurm" else None)


def test_configured_off_accounting_is_not_run(tmp_path):
    marker = tmp_path / "ran-sacct"
    sacct = tmp_path / "sacct"
    sacct.write_text(f"#!{sys.executable}\nfrom pathlib import Path\nPath({str(marker)!r}).touch()\n")
    sacct.chmod(0o700)
    driver = SlurmDriver(
        "site",
        commands={"squeue": stub(tmp_path, "squeue", "37|RUNNING|None\n"), "sacct": str(sacct)},
        capabilities={"accounting": False},
    )
    with open_session(tmp_path) as session:
        observation = driver.observe(session, user="alice", since=1767225600, receipts=[])
    assert observation.complete and observation.accounting.status == "not_supported"
    assert observation.executions[("37", None, 0)].state == "running"
    assert not marker.exists()


@pytest.mark.parametrize(("method", "op"), [("observe", "observe_scheduler"), ("capacity", "observe_capacity")])
def test_withheld_reply_stops_within_budget(method, op):
    from time import monotonic

    from support.scripted import ScriptedTransport

    transport = ScriptedTransport(never_reply=True)
    kwargs = {"since": 1767225600, "receipts": []} if method == "observe" else {}
    with Session.open(
        transport, user="alice", hostnames=["node*.example"], package="rrun.endpoint", modules={}, ops=["observe"]
    ) as session:
        started = monotonic()
        result = getattr(SlurmDriver("site"), method)(session, user="alice", timeout=0.2, **kwargs)
        elapsed = monotonic() - started
        process = transport.processes[0]
        assert process.poll() is None
        requests = [frame for kind, frame in process.frames if kind == "request" and frame["op"] == op]
        assert len(requests) == 1
        assert requests[0]["deadline_seconds"] == requests[0]["args"]["timeout"] == 0.2
    assert elapsed < 1.5
    assert not result.complete and "timed out" in result.error
