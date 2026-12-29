# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""A checkpoint stays while an abandoned run may still read it."""

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys

import pytest

from rrun.cli import main
from rrun.common.output import ToolError
from rrun.drivers.slurm import SlurmDriver
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import write_site

LINUX_ONLY = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")

# The first run writes a checkpoint; a run that continues from it goes on reading it until it is stopped.
_PAYLOAD = (
    "#!/bin/bash\nset -eu\n"
    'if [ -z "$DIR_RESUME_CHECKPOINT" ]; then echo saved > "$DIR_RUN/checkpoint/saved"; exit 0; fi\n'
    'test -f "$DIR_RESUME_CHECKPOINT/saved"\n'
    "exec sleep 600\n"
)


def _invoke(capsys, code, *args):
    status = main([*args, "--json"])
    captured = capsys.readouterr()
    assert status == code, captured.out + captured.err
    return json.loads(captured.out)


def _query(base, sql, *values):
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        return db.execute(sql, values).fetchall()


def _reader(base):
    """Return the run that continues from a checkpoint, with its run directory."""
    ((run, directory),) = _query(
        base, "SELECT r.run_id, r.run_directory FROM runs r JOIN checkpoint_deps d ON d.run_id = r.run_id"
    )
    return run, Path(directory)


def _held(reply):
    """Return the checkpoint-hold message of a cleanup reply, or None."""
    blockers = reply["result"]["runs"][0]["blockers"]
    return next((b["message"] for b in blockers if b["code"] == "clean_checkpoint_held"), None)


def _source(environment, capsys, tool_env, monkeypatch, driver="slurm", payload=_PAYLOAD):
    """Seal and fetch a run with a checkpoint, then commit a spec that continues from it."""
    repo, scheduler, base = environment
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    if driver != "slurm":
        write_site(
            tool_env,
            "test",
            python=sys.executable,
            tables={
                "scheduler": {"driver": driver, "poll_min_seconds": 0},
                "storage": {"root": str(base / "root"), "scratch": {"default": str(base / "scratch")}},
                "capabilities": {"attest_writers_stopped": driver == "torque"},
            },
        )
    (repo / "run.sh").write_text(payload)
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "write and read a checkpoint")
    source = _invoke(capsys, 0, "submit", "submit.toml")["result"]
    _invoke(capsys, 0, "wait", source["run_id"], "--poll", "0.5", "--deadline", "45s")
    # Recovers the first run's scratch now, so that its cleanup later asks nothing of accounting.
    _invoke(capsys, 0, "reconcile", "--site", "test")
    fetched = run_launched(
        "rrun",
        ["fetch", source["run_id"], "--json"],
        env={"RRUN_TEST_HOST_ID": "off-disk", "XDG_STATE_HOME": str(base / "second")},
        cwd=repo,
    )
    assert fetched.returncode == 0, fetched.stdout + fetched.stderr
    (repo / "submit.toml").write_text(f'kind="validation"\nentrypoint="run.sh"\nresume_from="{source["run_id"]}"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "continue from the checkpoint")
    checkpoint = Path(source["run_directory"]) / "checkpoint" / "saved"
    attest = ("--attest-stopped", "checked the first run") if driver == "torque" else ()
    return source["run_id"], checkpoint, attest


def _interrupted(repo, checkpoint, *args):
    stopped = run_launched("rrun", [*args, "--json"], env={"RRUN_TEST": "checkpoint=" + checkpoint}, cwd=repo)
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr


@contextmanager
def _direct_unit(driver, run):
    """Name the unit of a direct reader's job and stop it on the way out."""
    unit = "rrun-direct-" + hashlib.sha256((run + ":main").encode()).hexdigest()[:12] + ".service"
    try:
        yield unit
    finally:
        if driver == "direct":
            for action in ("stop", "reset-failed"):
                subprocess.run(["systemctl", "--user", action, unit], capture_output=True, check=False)


@pytest.mark.parametrize("driver", ["slurm", "torque", pytest.param("direct", marks=pytest.mark.systemd)])
def test_lost_reply_and_abandon_hold_until_the_job_ends(prepared, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    repo, scheduler, base = prepared
    source, checkpoint, attest = _source(prepared, capsys, tool_env, monkeypatch, driver)
    _interrupted(repo, "ep.scheduler_returned", "submit", "submit.toml")
    run, run_dir = _reader(base)
    with _direct_unit(driver, run) as unit:
        assert not list((run_dir / "state").glob("*.id"))
        assert _query(base, "SELECT scheduler_job_id, outcome FROM jobs WHERE run_id = ?", run) == [(None, None)]
        # Before it is abandoned, the run holds by the stored facts alone.
        assert _held(_invoke(capsys, 3, "clean", source, *attest)) == "checkpoint is held by: " + run
        _invoke(capsys, 0, "abandon", run, "--reason", "the reply was lost")

        claim = run_dir / "state" / "submit-token.claimed"
        token = claim.read_text()
        planned = _held(_invoke(capsys, 0, "clean", source, "--plan", *attest))
        assert claim.read_text() == token
        refused = _held(_invoke(capsys, 3, "clean", source, *attest))
        reason = f"unit {unit} is active" if driver == "direct" else "job main is in the queue as "
        assert planned == refused and refused.startswith(f"checkpoint is held by: {run} (abandoned: {reason}")
        assert checkpoint.is_file() and claim.read_text() == "abandoned\n"

        if driver == "direct":
            subprocess.run(["systemctl", "--user", "stop", unit], check=True, capture_output=True)
        else:
            job = max(row["id"] for row in scheduler.rows(driver))
            scheduler.command("scancel" if driver == "slurm" else "qdel", str(job))
        assert _invoke(capsys, 0, "clean", source, *attest)["result"]["runs"][0]["cleaned"]
    assert not checkpoint.exists()
    ((detail,),) = _query(base, "SELECT detail_json FROM events WHERE kind = 'clean.cleaning' AND run_id = ?", source)
    assert json.loads(detail)["released_readers"] == [run]


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_a_scheduler_command_that_outlives_the_endpoint_holds(prepared, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    repo, scheduler, base = prepared
    source, checkpoint, attest = _source(prepared, capsys, tool_env, monkeypatch, driver)
    # The endpoint is killed while the scheduler's command waits for a busy controller.
    command, release = scheduler.bin / ("sbatch" if driver == "slurm" else "qsub"), base / "release"
    wait = (
        "import signal, time\n"
        f"assert os.getppid() not in (1, {os.getpid()})\n"
        "os.kill(os.getppid(), signal.SIGKILL)\n"
        f"until = time.monotonic() + 60\nwhile not os.path.exists({str(release)!r}):\n"
        "    assert time.monotonic() < until\n    time.sleep(0.05)\n"
    )
    command.write_text(command.read_text().replace("os.execv(", wait + "os.execv("))
    jobs = len(scheduler.rows(driver))
    try:
        # The endpoint of a local site is the client's own process.
        killed = run_launched("rrun", ["submit", "submit.toml", "--json"], env={}, cwd=repo)
        assert killed.returncode == -signal.SIGKILL, killed.stdout + killed.stderr
        run, _ = _reader(base)
        _invoke(capsys, 0, "abandon", run, "--reason", "the connection was lost")
        assert "a submission or a seal is in progress" in _held(_invoke(capsys, 3, "clean", source, *attest))
        assert len(scheduler.rows(driver)) == jobs
    finally:
        release.touch()
    scheduler.wait_until(lambda: len(scheduler.rows(driver)) > jobs)
    job = str(max(row["id"] for row in scheduler.rows(driver)))
    scheduler.wait(driver, job, "RUNNING")
    # The job itself does not have the lock, so it is found by the queue alone.
    assert "job main is in the queue as " in _held(_invoke(capsys, 3, "clean", source, *attest))
    assert checkpoint.is_file()
    scheduler.command("scancel" if driver == "slurm" else "qdel", job)
    assert _invoke(capsys, 0, "clean", source, *attest)["result"]["runs"][0]["cleaned"]


@pytest.mark.parametrize("stop", ["no_run_directory", "run_directory_written", "token_claimed"])
def test_abandoned_before_the_scheduler_call_releases_and_shuts_out_the_client(
    prepared,  # noqa: F811
    capsys,
    monkeypatch,
    tool_env,
    stop,
):
    repo, scheduler, base = prepared
    source, checkpoint, _ = _source(prepared, capsys, tool_env, monkeypatch)
    jobs = len(scheduler.rows("slurm"))

    def abandon_and_clean():
        run, _ = _reader(base)
        _invoke(capsys, 0, "abandon", run, "--reason", "no longer wanted")
        assert _invoke(capsys, 0, "clean", source)["result"]["runs"][0]["cleaned"]
        assert not checkpoint.exists()

    if stop == "no_run_directory":

        def die(*args):
            raise ToolError("scheduler_down", "the client lost the site", exit_class="unreachable")

        monkeypatch.setattr("rrun.commands.submit._launch", die)
        _invoke(capsys, 4, "submit", "submit.toml")
        assert not _reader(base)[1].exists()
        abandon_and_clean()
        assert not _reader(base)[1].exists()
    else:
        original = SlurmDriver.submit

        def overtaken(self, session, *, request):
            # Another session acts while this client is on its way to the scheduler.
            abandon_and_clean()
            return original(self, session, request=request)

        command = ["submit", "submit.toml"]
        if stop == "token_claimed":
            # A resumed client holds the right token, which an earlier attempt claimed.
            _interrupted(repo, "ep.token_claimed", *command)
            command = ["submit", "--resume", _reader(base)[0]]
        monkeypatch.setattr(SlurmDriver, "submit", overtaken)
        assert _invoke(capsys, 3, *command)["error"]["code"] == "submit_token_claimed"
    assert len(scheduler.rows("slurm")) == jobs


# Without accounting the source can be cleaned only after reconcile has removed its scratch, which needs Linux.
@pytest.mark.parametrize("accounting", [True, pytest.param(False, marks=LINUX_ONLY)])
def test_known_job_holds_until_it_leaves_the_queue(prepared, capsys, monkeypatch, tool_env, accounting):  # noqa: F811
    _repo, scheduler, base = prepared
    source, checkpoint, _ = _source(prepared, capsys, tool_env, monkeypatch)
    job = _invoke(capsys, 0, "submit", "submit.toml")["result"]["jobs"][0]["id"]
    run, run_dir = _reader(base)
    if not accounting:
        # A site without accounting: the stand-in's sacct refuses, and the site file says so.
        scheduler.accounting(False)
        (site,) = Path(tool_env["XDG_CONFIG_HOME"]).glob("rrun/sites/test.toml")
        site.write_text(site.read_text() + "\n[capabilities]\naccounting=false\n")
    _invoke(capsys, 0, "abandon", run, "--reason", "outcome unknown")
    assert _query(base, "SELECT scheduler_job_id, outcome FROM jobs WHERE run_id = ?", run) == [(job, None)]
    prefix = f"checkpoint is held by: {run} (abandoned: "
    assert _held(_invoke(capsys, 3, "clean", source)) == f"{prefix}job main is in the queue as {job})"

    with (run_dir / "state" / "submit.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert _held(_invoke(capsys, 3, "clean", source)) == prefix + "a submission or a seal is in progress)"

    squeue = scheduler.bin / "squeue"
    working = squeue.read_text()
    squeue.write_text("#!/bin/sh\necho 'slurmctld does not answer' >&2\nexit 1\n")
    assert "the queue cannot be listed: slurmctld does not answer" in _held(_invoke(capsys, 3, "clean", source))
    squeue.write_text(working)
    assert checkpoint.is_file()

    scheduler.command("scancel", job)
    assert _invoke(capsys, 0, "clean", source)["result"]["runs"][0]["cleaned"]
    assert not checkpoint.exists()


def test_a_reader_with_an_unrecorded_retry_cannot_be_abandoned(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    # The ledger refuses the abandonment until a later resubmit has asked for the retry and found none.
    repo, scheduler, base = prepared
    payload = _PAYLOAD.replace("exec sleep 600\n", "exit 1\n")
    source, checkpoint, _ = _source(prepared, capsys, tool_env, monkeypatch, payload=payload)
    job = _invoke(capsys, 0, "submit", "submit.toml")["result"]["jobs"][0]["id"]
    run, _ = _reader(base)
    scheduler.wait("slurm", job, "FAILED")
    _invoke(capsys, 0, "reconcile", "--site", "test")
    _interrupted(repo, "ep.scheduler_returned", "resubmit", run, "--failed")
    assert _invoke(capsys, 3, "abandon", run, "--reason", "give up")["error"]["code"] == "abandon_jobs_active"
    assert _held(_invoke(capsys, 3, "clean", source)) == "checkpoint is held by: " + run
    assert checkpoint.is_file()
