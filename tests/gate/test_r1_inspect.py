# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R1 inspection gate through the CLI and framed local sessions.

Slurm job and tasks requeue: tests/inspect/test_commands.py::test_array_restarts_and_receipts.

Slurm wait transport loss: tests/wait/test_wait.py::test_deadline_and_transport_loss.

The driver-level systemd test is tests/drivers/test_direct.py::test_real_systemd_unit.
"""

import importlib.util
import json
import os
from pathlib import Path
import pwd
import sys

import pytest

from rrun.cli import main
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands import inspect, observe, wait
from rrun.common.session import open_site_session
from rrun.common.transport import LocalProcessTransport
from rrun.sites.config import load_ledger_config
from rrun.store import Store


FIXTURES = Path("tests/fixtures/scheduler")


@pytest.fixture
def gate(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("gate_seed", "tests/observe/support_runs.py")
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    user = pwd.getpwuid(os.getuid()).pw_name
    sites = tmp_path / "config" / "rrun" / "sites"
    sites.mkdir(parents=True)
    site = sites / "cluster1.toml"
    source = Path("tests/fixtures/sites/cluster1.toml").read_text()
    source = source.replace('user = "alice"', f'user = "{user}"')
    source = source.replace('hostnames = ["login*.cluster1.example.edu"]', 'hostnames = ["*"]')
    source = source.replace("poll_min_seconds = 60", "poll_min_seconds = 0")
    site.write_text(source)
    config = load_ledger_config({"XDG_CONFIG_HOME": str(tmp_path / "config"), "HOME": str(tmp_path)})
    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=os.environ.copy())

    def session(site, config, **kwargs):
        return open_site_session(site, config, transport=local, **kwargs)

    for module in (inspect, wait):
        monkeypatch.setattr(module, "load_ledger_config", lambda: config)
        monkeypatch.setattr(module, "build_client", lambda *args: client)
    monkeypatch.setattr(inspect, "open_site_session", session)
    monkeypatch.setattr(observe, "open_site_session", session)

    def seed(job):
        with Store(store_path) as store:
            return helper.seed(store, tmp_path / "runs", job_id=job)

    def driver(name, accounting=True):
        text = source.replace('driver = "slurm"', f'driver = "{name}"')
        if not accounting:
            text = text.replace("accounting = true", "accounting = false")
        site.write_text(text)

    return {"seed": seed, "driver": driver, "store": store_path, "local": local, "user": user}


def call(capsys, *args):
    code = main(["--json", *args])
    output = capsys.readouterr()
    return code, json.loads(output.out)


def command_stub(directory, name, text):
    program = directory / name
    program.write_text(f"#!{sys.executable}\nimport sys\nsys.stdout.write({text!r})\n")
    program.chmod(0o755)


@pytest.mark.parametrize("scheduler", ["slurm", "torque"])
def test_recorded_running_and_loss(gate, tmp_path, monkeypatch, capsys, scheduler):
    gate["driver"](scheduler)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    if scheduler == "slurm":
        command_stub(bindir, "squeue", (FIXTURES / "slurm/queue-unknown-version.txt").read_text())
        command_stub(bindir, "sacct", "")
        job = "30"
    else:
        recorded = (FIXTURES / "torque/capture-3-unknown-version.txt").read_text()
        recorded = recorded.replace("alice", gate["user"])
        command_stub(bindir, "qstat", recorded)
        job = "7804058.login1.cluster1.example.edu"
    gate["local"].env["PATH"] = str(bindir) + os.pathsep + os.environ["PATH"]
    run, _ = gate["seed"](job)
    code, body = call(capsys, "job", run)
    assert code == 0, body
    assert any(row["state"] == "running" for row in body["result"]["jobs"][0]["executions"])
    code, body = call(capsys, "tasks", run)
    assert code == 0 and body["result"]["counts"]["running"] >= 1, body
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "2s")
    assert code == 7 and body["result"]["verdict"] == "deadline", body
    with Store(gate["store"]) as store:
        before = store.connection.execute("SELECT count(*) FROM requests").fetchone()[0]

    def offline(*args, **kwargs):
        raise OSError("offline")

    monkeypatch.setattr(observe, "open_site_session", offline)
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.1", "--deadline", "0.5s")
    assert code == 4 and body["result"]["verdict"] == "unreachable", body
    with Store(gate["store"]) as store:
        assert store.connection.execute("SELECT count(*) FROM requests").fetchone()[0] == before


@pytest.mark.parametrize(
    ("case", "expected", "exit_code"),
    [("running", "running", 7), ("succeeded", "succeeded", 0), ("failed", "failed", 1), ("unknown", "unknown", 5)],
)
def test_direct_recorded(gate, tmp_path, capsys, case, expected, exit_code):
    gate["driver"]("direct")
    jid = "direct-012345abcdef"
    unit = "rrun-" + jid + ".service"
    records = (FIXTURES / "direct/units-unknown-version.txt").read_text().split("\n\n")
    if case == "running":
        record = records[0].replace("job-a.service", unit)
    elif case in ("succeeded", "failed"):
        record = records[1].replace("job-b.service", unit)
        if case == "succeeded":
            record = record.replace("Result=exit-code", "Result=success").replace(
                "ExecMainStatus=2", "ExecMainStatus=0"
            )
    else:
        record = "LoadState=not-found\n"
    bindir = tmp_path / "bin"
    bindir.mkdir()
    systemctl = bindir / "systemctl"
    systemctl.write_text(
        f"#!{sys.executable}\nimport sys\n"
        f"print({(unit + ' loaded active running')!r} if 'list-units' in sys.argv else {record!r})\n"
    )
    systemctl.chmod(0o755)
    gate["local"].env["PATH"] = str(bindir) + os.pathsep + os.environ["PATH"]
    code, body = call(capsys, "job", "cluster1:" + jid)
    assert code == 0, body
    assert body["result"]["jobs"][0]["executions"][0]["state"] == expected
    code, body = call(capsys, "wait", "cluster1:" + jid, "--poll", "0.5", "--deadline", "2s")
    assert code == exit_code, body
    assert (
        body["result"]["verdict"]
        == {"running": "deadline", "succeeded": "done", "failed": "failed", "unknown": "unknown"}[case]
    )


@pytest.mark.parametrize(
    ("case", "job", "fixture", "expected", "exit_code"),
    [
        ("failed_array", "20", "array-unknown-version.txt", "failed", 1),
        ("requeue", "10", "requeue-unknown-version.txt", "succeeded", 0),
    ],
)
def test_recorded_slurm_terminal(gate, tmp_path, capsys, case, job, fixture, expected, exit_code):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    command_stub(bindir, "squeue", "")
    command_stub(bindir, "sacct", (FIXTURES / "slurm" / fixture).read_text())
    gate["local"].env["PATH"] = str(bindir) + os.pathsep + os.environ["PATH"]
    run, _ = gate["seed"](job)
    code, body = call(capsys, "job", run)
    assert code == 0, body
    executions = body["result"]["jobs"][0]["executions"]
    if case == "requeue":
        assert {(x["restart"], x["state"]) for x in executions} == {(0, "failed"), (1, "succeeded")}
    else:
        code, body = call(capsys, "tasks", run, "--failed")
        assert code == 0 and body["result"]["indices"] == [1], body
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "3s")
    assert code == exit_code and body["result"]["verdict"] == ("done" if expected == "succeeded" else "failed"), body


@pytest.mark.parametrize("scheduler_name", ["slurm", "torque"])
def test_standin_failed_array(gate, scheduler, scheduler_name, tmp_path, capsys):
    gate["driver"](scheduler_name)
    gate["local"].env.update(scheduler.env)
    gate["local"].env["RRUN_STANDIN_USER"] = gate["user"]
    script = tmp_path / "array.sh"
    script.write_text('#!/bin/sh\nindex=${SLURM_ARRAY_TASK_ID:-$PBS_ARRAYID}\n[ "$index" != 1 ]\n')
    script.chmod(0o755)
    command = ["sbatch", "--parsable", "--array=0-1"] if scheduler_name == "slurm" else ["qsub", "-t", "0-1"]
    job = scheduler.command(*command, str(script)).stdout.strip()
    scheduler.wait(scheduler_name, job, "COMPLETED", index=0)
    scheduler.wait(scheduler_name, job, "FAILED", index=1)
    run, _ = gate["seed"](job)
    code, body = call(capsys, "job", run)
    assert code == 0, body
    assert any(x["index"] == 1 and x["state"] == "failed" for x in body["result"]["jobs"][0]["executions"]), body
    code, body = call(capsys, "tasks", run, "--failed")
    assert code == 0 and body["result"]["indices"] == [1], body
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "4s")
    assert code == 1 and body["result"]["verdict"] == "failed", body


def seal(store_path, run):
    with Store(store_path) as store:
        db = store.connection
        at, digest = "2026-12-06T12:00:00.000000Z", "b" * 64
        db.execute("BEGIN")
        db.execute("INSERT INTO manifests VALUES (?, 0, 0, 20, ?)", (digest, at))
        db.execute("INSERT INTO manifest_roles VALUES (?, 'seal')", (digest,))
        db.execute(
            "INSERT INTO seals (run_id, seal_number, manifest_digest, sealed_at, file_count, "
            "byte_total, expectations_result) VALUES (?, 1, ?, ?, 0, 0, 'none')",
            (run, digest, at),
        )
        db.execute(
            "UPDATE runs SET outputs_state='sealed', current_seal_number=1, current_seal_digest=?, "
            "expectations_state='none', retrieval_seal_number=1, retrieval_seal_digest=? WHERE run_id=?",
            (digest, digest, run),
        )
        db.execute("COMMIT")


@pytest.mark.parametrize("scheduler_name", ["slurm", "torque"])
@pytest.mark.parametrize("source", ["recorded", "standin"])
def test_purged_receipt(gate, scheduler, scheduler_name, source, tmp_path, capsys):
    gate["driver"](scheduler_name)
    if source == "standin":
        scheduler.purge_after(scheduler_name, 0)
        if scheduler_name == "slurm":
            scheduler.accounting(False)
            gate["driver"]("slurm", accounting=False)
        gate["local"].env.update(scheduler.env)
        gate["local"].env["RRUN_STANDIN_USER"] = gate["user"]
        script = tmp_path / "job.sh"
        script.write_text("#!/bin/sh\nexit 0\n")
        script.chmod(0o755)
        command = ["sbatch", "--parsable"] if scheduler_name == "slurm" else ["qsub"]
        job = scheduler.command(*command, str(script)).stdout.strip()
        scheduler.wait(scheduler_name, job, "COMPLETED")
    else:
        bindir = tmp_path / "bin"
        bindir.mkdir()
        job = "37" if scheduler_name == "slurm" else "37.server"
        if scheduler_name == "slurm":
            command_stub(bindir, "squeue", "")
            command_stub(bindir, "sacct", "")
        else:
            command_stub(bindir, "qstat", (FIXTURES / "torque/purged-unknown-version.txt").read_text())
        gate["local"].env["PATH"] = str(bindir) + os.pathsep + os.environ["PATH"]
    run, directory = gate["seed"](job)
    (directory / "state" / ("exit_status." + job.split(".")[0] + ".r0")).write_text("0\n")
    seal(gate["store"], run)
    code, body = call(capsys, "job", run)
    assert code == 0, body
    executions = body["result"]["jobs"][0]["executions"]
    assert any(row["state"] == "succeeded" and row["exit_evidence"]["exit_receipt"] for row in executions), body
    if source == "standin" and scheduler_name == "slurm":
        assert executions[0]["exit_evidence"] == {
            "scheduler_state": False,
            "accounting_row": False,
            "exit_receipt": True,
        }, body
        assert not scheduler.command("squeue", "-h", "-r", "-u", gate["user"], "-o", "%i|%T|%r").stdout
        import subprocess

        probe = subprocess.run(
            [
                "sacct",
                "-n",
                "-P",
                "--duplicates",
                "-S",
                "1970-01-01T00:00:00",
                "-o",
                "JobIDRaw,JobID,State,ExitCode,Submit,Start,End,NodeList,NNodes,Elapsed,Restarts",
            ],
            env=scheduler.env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert probe.returncode != 0 and "disabled" in probe.stderr
    code, body = call(capsys, "tasks", run)
    assert code == 0 and body["result"]["counts"] == {}, body
    code, body = call(capsys, "wait", run, "--poll", "0.5", "--deadline", "5s")
    assert code == 0 and body["result"]["verdict"] == "done", body


@pytest.mark.parametrize("case", ["failed", "requeue"])
def test_recorded_torque_terminal(gate, tmp_path, capsys, case):
    gate["driver"]("torque")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    capture = (FIXTURES / "torque/capture-3-unknown-version.txt").read_text().replace("alice", gate["user"])
    capture = capture.replace("<job_state>R</job_state>", "<job_state>C</job_state><exit_status>1</exit_status>")
    if case == "requeue":
        capture = capture.replace("<start_count>1</start_count>", "<start_count>2</start_count>")
    command_stub(bindir, "qstat", capture)
    gate["local"].env["PATH"] = str(bindir) + os.pathsep + os.environ["PATH"]
    job = "7804058.login1.cluster1.example.edu"
    run, directory = gate["seed"](job)
    if case == "requeue":
        (directory / "state" / "exit_status.7804058.4.r0").write_text("0\n")
    code, body = call(capsys, "job", run)
    assert code == 0, body
    executions = body["result"]["jobs"][0]["executions"]
    assert any(
        row["index"] == 4 and row["state"] == "failed" and row["restart"] == (1 if case == "requeue" else 0)
        for row in executions
    ), body
    code, body = call(capsys, "tasks", run, "--failed")
    assert code == 0 and body["result"]["indices"] == [4], body
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "3s")
    assert code == 1 and body["result"]["verdict"] == "failed", body


@pytest.mark.parametrize("scheduler_name", ["slurm", "torque"])
def test_standin_running_to_verdict(gate, scheduler, scheduler_name, tmp_path, capsys):
    from threading import Thread
    import time

    gate["driver"](scheduler_name)
    gate["local"].env.update(scheduler.env)
    gate["local"].env["RRUN_STANDIN_USER"] = gate["user"]
    release = tmp_path / "release"
    script = tmp_path / "job.sh"
    script.write_text(f"#!/bin/sh\nwhile [ ! -f '{release}' ]; do sleep 0.1; done\n")
    script.chmod(0o755)
    command = ["sbatch", "--parsable"] if scheduler_name == "slurm" else ["qsub"]
    job = scheduler.command(*command, str(script)).stdout.strip()
    scheduler.wait(scheduler_name, job, "RUNNING")
    try:
        code, body = call(capsys, "job", "cluster1:" + job)
        assert code == 0 and body["result"]["jobs"][0]["executions"][0]["state"] == "running", body

        def finish():
            time.sleep(0.5)
            release.touch()

        writer = Thread(target=finish)
        writer.start()
        try:
            code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "8s")
            assert code == 0 and body["result"]["verdict"] == "done", body
        finally:
            writer.join()
    finally:
        release.touch()
        scheduler.wait(scheduler_name, job, "COMPLETED")


@pytest.mark.sshd
@pytest.mark.parametrize("scheduler_name", ["slurm", "torque"])
def test_standin_private_ssh(gate, scheduler, scheduler_name, tmp_path, monkeypatch, capsys):
    import shlex
    from threading import Thread
    import time

    from rrun.common.transport import SSHTransport
    from support.sshd import PrivateSSHServer

    gate["driver"](scheduler_name)
    scheduler.monkeypatch.setenv("RRUN_STANDIN_USER", gate["user"])
    wrapper = tmp_path / "remote-python"
    wrapper.write_text(
        "#!/bin/sh\n"
        + "".join(
            f"export {key}={shlex.quote(scheduler.env[key])}\n"
            for key in ("PATH", "RRUN_STANDIN_STATE", "RRUN_STANDIN_USER")
        )
        + f'exec {shlex.quote(sys.executable)} "$@"\n'
    )
    wrapper.chmod(0o755)
    release = tmp_path / "release"
    script = tmp_path / "job.sh"
    script.write_text(f"#!/bin/sh\nwhile [ ! -f '{release}' ]; do sleep 0.1; done\n")
    script.chmod(0o755)
    command = ["sbatch", "--parsable"] if scheduler_name == "slurm" else ["qsub"]
    job = scheduler.command(*command, str(script)).stdout.strip()
    scheduler.wait(scheduler_name, job, "RUNNING")
    try:
        with PrivateSSHServer(tmp_path / "sshd") as server:
            transport = SSHTransport(
                server.alias, ssh_config=server.ssh_config, fresh_login=True, login_shell=False, python=str(wrapper)
            )
            # No channel is needed, so avoid SSH's short control-socket directory fallback.
            monkeypatch.setattr(transport, "session_directory", lambda: None)

            def session(site, config, **kwargs):
                return open_site_session(site, config, transport=transport, **kwargs)

            monkeypatch.setattr(inspect, "open_site_session", session)
            monkeypatch.setattr(observe, "open_site_session", session)
            code, body = call(capsys, "job", "cluster1:" + job)
            assert code == 0 and body["result"]["jobs"][0]["executions"][0]["state"] == "running", body

            def finish():
                time.sleep(1)
                release.touch()

            writer = Thread(target=finish)
            writer.start()
            try:
                code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "1", "--deadline", "15s")
                assert code == 0 and body["result"]["verdict"] == "done", body
                assert server.accepted_connections() >= 2
            finally:
                writer.join()
    finally:
        release.touch()
        scheduler.wait(scheduler_name, job, "COMPLETED")


@pytest.mark.systemd
def test_direct_systemd_cli(gate, tmp_path, capsys):
    import subprocess
    import uuid

    gate["driver"]("direct")
    job = "direct-" + uuid.uuid4().hex[:12]
    unit = "rrun-" + job + ".service"
    run, directory = gate["seed"](job)
    seal(gate["store"], run)
    receipt = directory / "state" / f"exit_status.{job}.r0"
    try:
        subprocess.run(
            ["systemd-run", "--user", "--unit", unit, "/bin/sh", "-c", f"sleep 3; echo 0 > {receipt}"],
            check=True,
            capture_output=True,
            timeout=10,
        )
        code, body = call(capsys, "job", run)
        assert code == 0 and body["result"]["jobs"][0]["executions"][0]["state"] == "running", body
        code, body = call(capsys, "wait", run, "--poll", "0.5", "--deadline", "15s")
        assert code == 0 and body["result"]["verdict"] == "done", body
    finally:
        subprocess.run(["systemctl", "--user", "stop", unit], capture_output=True, timeout=10)


def test_standin_slurm_requeue_wait(gate, scheduler, tmp_path, capsys):
    gate["local"].env.update(scheduler.env)
    script = tmp_path / "requeue.sh"
    script.write_text('#!/bin/sh\n[ "$SLURM_RESTART_COUNT" = 1 ]\n')
    script.chmod(0o755)
    job = scheduler.command("sbatch", "--parsable", "--array=0-0", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "FAILED", index=0, restart=0)
    scheduler.command("scontrol", "requeue", job + "_0")
    scheduler.wait("slurm", job, "COMPLETED", index=0, restart=1)
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "4s")
    assert code == 0 and body["result"]["verdict"] == "done", body


def test_standin_torque_transport_loss(gate, scheduler, tmp_path, monkeypatch, capsys):
    scheduler_name = "torque"
    gate["driver"](scheduler_name)
    gate["local"].env.update(scheduler.env)
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nsleep 10\n")
    script.chmod(0o755)
    command = ["sbatch", "--parsable"] if scheduler_name == "slurm" else ["qsub"]
    job = scheduler.command(*command, str(script)).stdout.strip()
    scheduler.wait(scheduler_name, job, "RUNNING")
    with Store(gate["store"]) as store:
        before = store.connection.execute("SELECT count(*) FROM requests").fetchone()[0]

    def offline(*args, **kwargs):
        raise OSError("offline")

    monkeypatch.setattr(observe, "open_site_session", offline)
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.1", "--deadline", "0.5s")
    assert code == 4 and body["result"]["verdict"] == "unreachable", body
    with Store(gate["store"]) as store:
        assert store.connection.execute("SELECT count(*) FROM requests").fetchone()[0] == before


def test_standin_torque_rerun(gate, scheduler, tmp_path, capsys):
    gate["driver"]("torque")
    gate["local"].env.update(scheduler.env)
    gate["local"].env["RRUN_STANDIN_USER"] = gate["user"]
    marker = tmp_path / "first"
    script = tmp_path / "job.sh"
    script.write_text(f'#!/bin/sh\nif [ ! -f "{marker}" ]; then touch "{marker}"; exit 1; fi\n')
    script.chmod(0o755)
    job = scheduler.command("qsub", "-t", "0-0", str(script)).stdout.strip()
    scheduler.wait("torque", job, "FAILED", index=0, restart=0)
    run, directory = gate["seed"](job)
    (directory / "state" / ("exit_status." + job.split("[")[0] + ".0.r0")).write_text("1\n")
    scheduler.command("qrerun", job)
    scheduler.wait("torque", job, "COMPLETED", index=0, restart=1)
    code, body = call(capsys, "job", run)
    assert code == 0, body
    executions = body["result"]["jobs"][0]["executions"]
    assert {(row["index"], row["restart"], row["state"]) for row in executions} == {
        (0, 0, "failed"),
        (0, 1, "succeeded"),
    }, body
    code, body = call(capsys, "tasks", run, "--failed")
    assert code == 0 and body["result"]["counts"] == {"succeeded": 1} and body["result"]["indices"] == [], body
    code, body = call(capsys, "wait", "cluster1:" + job, "--poll", "0.5", "--deadline", "4s")
    assert code == 0 and body["result"]["verdict"] == "done", body
