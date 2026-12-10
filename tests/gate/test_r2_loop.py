# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R2 submission-to-cleanup gate through the CLI.

Direct has no arrays or dependencies, so it runs one payload with expectations and an inline seal.
A Torque site without process tracking requires a writer-stopped attestation for cleanup by design (rule 9).
"""

import json
import os
from pathlib import Path
import shlex
import shutil
import socket
import sqlite3
import sys

import pytest

from rrun.cli import main
from rrun.client.machine import host_identity
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import write_config, write_site


def call(capsys, expected, *args):
    status = main([*args, "--json"])
    output = capsys.readouterr()
    assert status == expected, output.out + output.err
    return json.loads(output.out)


def site(tool_env, base, driver, *, remote_python=None):
    write_site(
        tool_env,
        "test",
        python=remote_python or sys.executable,
        fresh_login=True,
        login_shell=False,
        tables={
            "scheduler": {"driver": driver, "poll_min_seconds": 0},
            "storage": {"root": str(base / "root"), "scratch": {"default": str(base / "scratch")}},
            "capabilities": {"attest_writers_stopped": driver == "torque"},
        },
    )


def shape(repo, direct=False):
    (repo / "run.sh").write_text(
        "#!/bin/bash\nset -eu\n"
        'if [ "$RUN_JOB" = map ]; then\n'
        '  printf map > "$DIR_RUN/output/map-${RUN_TASK_INDEX}"\n'
        'elif [ "$RUN_JOB" = combine ]; then\n'
        '  test -f "$DIR_RUN/output/map-0" && test -f "$DIR_RUN/output/map-1"\n'
        '  printf joined > "$DIR_RUN/output/result"\n'
        'else\n  printf joined > "$DIR_RUN/output/result"\nfi\n'
    )
    spec = 'kind="production"\nentrypoint="run.sh"\nexpect=["output/result"]\n'
    if not direct:
        spec += '[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    (repo / "submit.toml").write_text(spec)
    git(repo, "add", "run.sh", "submit.toml")
    git(repo, "commit", "-qm", "production run")


def fetch(repo, run, identity, state, *, ssh=False):
    result = run_launched(
        "gate.test_r2_loop:ssh_cli" if ssh else "rrun",
        ["fetch", run, "--json"],
        env={"RRUN_TEST_HOST_ID": identity, "XDG_STATE_HOME": str(state)},
        cwd=repo,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)["result"]


def ssh_cli(args):
    from rrun.common.transport import SSHTransport

    SSHTransport.session_directory = lambda self: None
    return main(args)


def facts(base, run):
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        return db.execute(
            "SELECT jobs_state, outputs_state, expectations_state, retrieval_state, site_data_state "
            "FROM runs WHERE run_id=?",
            (run,),
        ).fetchone()


def loop(environment, capsys, monkeypatch, *, driver, same_host=False, ssh=False):
    repo, scheduler, base = environment
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    shape(repo, direct=driver == "direct")
    result = call(capsys, 0, "submit", "submit.toml")["result"]
    run = result["run_id"]
    run_dir = Path(result["run_directory"])
    if driver != "direct":
        assert len(result["jobs"]) == 2 and result["seal_job"]["name"] == "seal"
        assert len({row["id"] for row in scheduler.rows(driver)}) == 3
    else:
        assert len(result["jobs"]) == 1 and result["seal_job"] is None
    snapshots = list((base / "root" / "proj" / "snapshots").iterdir())
    assert len(snapshots) == 1
    waited = call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")
    assert waited["result"]["verdict"] == "done"
    assert facts(base, run)[:3] == ("succeeded", "sealed", "met")
    if same_host:
        fetch(repo, run, host_identity(), base / "same-host")
        denied = call(capsys, 3, "clean", run)["result"]["runs"][0]
        assert "clean_manifest_on_store" in {item["code"] for item in denied["blockers"]}
    fetched = fetch(repo, run, "other-host", base / "other-host", ssh=ssh)
    assert (Path(fetched["destination"]) / "output" / "result").read_text() == "joined"
    assert facts(base, run)[3] == "complete"
    attestation = ("--attest-stopped", "stand-in scheduler confirmed all jobs stopped") if driver == "torque" else ()
    plan = call(capsys, 0, "clean", run, "--plan", *attestation)["result"]["runs"][0]
    assert not plan["blockers"]
    targets = {item["kind"]: Path(item["path"]) for item in plan["targets"]}
    assert {"run_directory", "scratch_place", "snapshot"} <= targets.keys()
    assert targets["run_directory"] == run_dir and targets["snapshot"] == snapshots[0]
    cleaned = call(capsys, 0, "clean", run, *attestation)["result"]["runs"][0]
    assert cleaned["cleaned"] and all(t["state"] == "verified" for t in cleaned["targets"])
    assert facts(base, run)[4] == "cleaned"
    assert all(not path.exists() for path in targets.values())


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_local_loop(prepared, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    site(tool_env, prepared[2], driver)
    loop(prepared, capsys, monkeypatch, driver=driver, same_host=driver == "slurm")


@pytest.mark.sshd
@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_ssh_loop(prepared, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    from rrun.common.transport import SSHTransport
    from support.sshd import PrivateSSHServer

    monkeypatch.setattr(SSHTransport, "session_directory", lambda self: None)
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())

    repo, scheduler, base = prepared
    with PrivateSSHServer(base / "sshd") as server:
        python = base / "remote-python"
        python.write_text(
            "#!/bin/sh\n"
            + "".join(
                f"export {key}={shlex.quote(scheduler.env[key])}\n"
                for key in ("PATH", "RRUN_STANDIN_STATE", "RRUN_STANDIN_USER", "RRUN_STANDIN_NODE", "TMPDIR")
                # GitHub's hosted Linux runner leaves TMPDIR unset.
                if key in scheduler.env
            )
            + f'exec {shlex.quote(sys.executable)} "$@"\n'
        )
        python.chmod(0o755)
        ssh = base / "ssh-bin"
        ssh.mkdir()
        wrapper = ssh / "ssh"
        wrapper.write_text(
            f'#!/bin/sh\nexec {shlex.quote(shutil.which("ssh"))} -F {shlex.quote(str(server.ssh_config))} "$@"\n'
        )
        wrapper.chmod(0o755)
        monkeypatch.setenv("PATH", str(ssh) + os.pathsep + os.environ["PATH"])
        write_config(
            tool_env, aliases={"test": server.alias}, values={"store": {"home": "local", "path": str(base / "store")}}
        )
        site(tool_env, base, driver, remote_python=str(python))
        loop(prepared, capsys, monkeypatch, driver=driver, ssh=True)
        assert server.accepted_connections() >= 2


@pytest.mark.systemd
def test_direct_loop(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    site(tool_env, prepared[2], "direct")
    loop(prepared, capsys, monkeypatch, driver="direct")


def test_cut_submit_reply_resume_once(prepared, capsys, monkeypatch):  # noqa: F811
    from rrun.common.session import Session
    from rrun.drivers.slurm import SlurmDriver
    from support.scripted import ScriptedTransport

    repo, scheduler, _base = prepared
    original = SlurmDriver.submit

    def cut(self, real_session, *, request):
        transport = ScriptedTransport(
            cut_reply=True,
            replies={"submit_run": lambda frame: real_session.request("submit_run", frame["args"])},
        )
        with Session.open(
            transport, user="alice", hostnames=["node.example"], package="rrun.endpoint", modules={}, ops=["submit"]
        ) as scripted:
            return original(self, scripted, request=request)

    monkeypatch.setattr(SlurmDriver, "submit", cut)
    status = main(["submit", "submit.toml", "--json"])
    output = capsys.readouterr()
    assert status != 0, output.out + output.err
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    monkeypatch.setattr(SlurmDriver, "submit", original)
    resumed = call(capsys, 0, "submit", "--resume", "@last")["result"]
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    assert resumed["jobs"][0]["id"] == "1"
