# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""A run that was abandoned while its job could still run is settled by reconcile and then cleaned."""

from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
import shutil
import socket
import sqlite3
import sys

import pytest

from rrun.commands.admin import build_client
from rrun.commands.observe import observe_sites
from rrun.common.output import ToolError
from rrun.sites.config import load_ledger_config
from clean.test_checkpoint_readers import _direct_unit, _interrupted, _invoke, _query
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import write_site


LINUX = sys.platform.startswith("linux")
LINUX_ONLY = pytest.mark.skipif(not LINUX, reason="scratch recovery reads Linux /proc")

# Waits to be let go, then either writes its result or kills its launcher before anything is sealed.
_PAYLOAD = (
    "#!/bin/bash\nset -eu\n"
    'while [ ! -e "{base}/go" ]; do sleep 0.05; done\n'
    'if [ -e "{base}/kill" ]; then kill -KILL "$PPID"; exit 1; fi\n'
    'printf done > "$DIR_RUN/output/result-${{RUN_TASK_INDEX:-0}}"\n'
)
_ARRAY = '[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'


def _setup(environment, tool_env, monkeypatch, driver, jobs="", **tables):
    """Prepare a site and commit the waiting payload; return the attestation that cleanup needs there."""
    repo, _, base = environment
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": driver, "poll_min_seconds": 0},
            "storage": {"root": str(base / "root"), "scratch": {"default": str(base / "scratch")}},
            "capabilities": {"attest_writers_stopped": driver == "torque", "node_scratch": str(base / "node")},
            **tables,
        },
    )
    (repo / "run.sh").write_text(_PAYLOAD.format(base=base))
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n' + jobs)
    git(repo, "add", "run.sh", "submit.toml")
    git(repo, "commit", "-qm", "wait to be let go")
    return ("--attest-stopped", "checked the run") if driver == "torque" else ()


def _newest(base):
    ((run, directory),) = _query(
        base, "SELECT run_id, run_directory FROM runs ORDER BY registered_at DESC, run_id DESC LIMIT 1"
    )
    return run, Path(directory)


def _settled(capsys, run):
    """Return reconcile's row for a run, or None; an abandoned run never makes the site unchecked."""
    site = _invoke(capsys, 0, "reconcile", "--site", "test")["result"]["sites"]["test"]
    assert site["checked"], site
    return next((row for row in site["runs"] if row["run_id"] == run), None)


def _fetch(repo, base, run):
    """Retrieve a run's outputs on another host, which also keeps the sealed manifest off the store's."""
    env = {"RRUN_TEST_HOST_ID": "off-disk", "XDG_STATE_HOME": str(base / "second")}
    fetched = run_launched("rrun", ["fetch", run, "--json"], env=env, cwd=repo)
    assert fetched.returncode == 0, fetched.stdout + fetched.stderr


def _blocked(capsys, *args):
    """Return the blockers of a refused cleanup, the first of each code."""
    row = _invoke(capsys, 3, "clean", *args)["result"]["runs"][0]
    assert not row["cleaned"]
    return {item["code"]: item for item in reversed(row["blockers"])}


@pytest.mark.parametrize(
    "driver,reply,ending",
    [
        ("slurm", "known", "sealed"),
        ("slurm", "lost", "sealed"),
        ("torque", "known", "sealed"),
        ("torque", "lost", "sealed"),
        ("slurm", "lost", "killed"),
        ("torque", "known", "killed"),
        ("slurm", "known", "array"),
        # Only the array was submitted before the reply was lost.
        ("slurm", "lost", "array"),
        # Scratch on the node is removed by a job that reconcile sends there.
        pytest.param("slurm", "lost", "killed-node", marks=LINUX_ONLY),
        pytest.param("direct", "lost", "sealed", marks=pytest.mark.systemd),
        pytest.param("direct", "lost", "killed", marks=pytest.mark.systemd),
    ],
)
def test_job_of_an_abandoned_run_ends(prepared, capsys, monkeypatch, tool_env, driver, reply, ending):  # noqa: F811
    repo, scheduler, base = prepared
    attest = _setup(prepared, tool_env, monkeypatch, driver, _ARRAY if ending == "array" else "")
    command = ["submit", "submit.toml", *(("--scratch", "node") if ending == "killed-node" else ())]
    if reply == "lost":
        _interrupted(repo, "ep.scheduler_returned", *command)
    else:
        _invoke(capsys, 0, *command)
    run, run_dir = _newest(base)
    with _direct_unit(driver, run) as unit:
        _invoke(capsys, 0, "abandon", run, "--reason", "no longer wanted")
        reason = f"unit {unit} is " if driver == "direct" else "job "
        blockers = _blocked(capsys, run, *attest)
        assert blockers["clean_writers_active"]["message"].startswith(
            "a job of this abandoned run may still start or run: " + reason
        )
        assert _blocked(capsys, run, "--discard-unsealed", "early", *attest).keys() == {"clean_writers_active"}
        row = _settled(capsys, run)
        assert row["waiting"].startswith(reason) and not row["seals_recorded"]

        if ending.startswith("killed"):
            (base / "kill").touch()
        (base / "go").touch()
        rows = []

        def over():
            rows.append(_settled(capsys, run))
            # Torque leaves scratch for cleanup, which the attestation covers. So does any site without Linux's /proc,
            # where cleanup asks the scheduler.
            left = driver == "torque" or not LINUX
            removed = left or all(item["state"] == "removed" for item in rows[-1].get("scratch", []))
            return "waiting" not in rows[-1] and removed

        scheduler.wait_until(over, timeout=30)
        assert bool(list((run_dir / "state").glob("reconcile.rrun-clean-*.started"))) == (ending == "killed-node")
        sealed = not ending.startswith("killed") and not (ending == "array" and reply == "lost")
        assert sum(len(row.get("seals_recorded", [])) for row in rows) == sealed
        assert not any(row.get("seal_jobs_submitted") or row.get("direct_seals") for row in rows)

        if sealed:
            _fetch(repo, base, run)
            cleaned = _invoke(capsys, 0, "clean", run, *attest)["result"]["runs"][0]
        else:
            assert "--discard-unsealed" in _blocked(capsys, run, *attest)["clean_outputs_open"]["fix"]
            args = ("clean", run, "--discard-unsealed", "killed", *attest)
            cleaned = _invoke(capsys, 0, *args)["result"]["runs"][0]
    assert cleaned["cleaned"]
    (snapshot,) = (item["path"] for item in cleaned["targets"] if item["kind"] == "snapshot")
    assert not run_dir.exists() and not Path(snapshot).exists()
    assert not list(base.glob("scratch/proj/*")) and not list(base.glob("node/**/rrun-*"))
    assert _settled(capsys, run) is None


@pytest.mark.parametrize(
    "driver,stop",
    [
        ("slurm", "no_run_directory"),
        ("slurm", "ep.stage.copied"),
        ("slurm", "submit.rundir"),
        ("torque", "submit.rundir"),
        ("slurm", "ep.token_claimed"),
        ("slurm", "folder_removed"),
    ],
)
def test_abandoned_run_without_a_job_asks_for_nothing(
    prepared,  # noqa: F811
    capsys,
    monkeypatch,
    tool_env,
    driver,
    stop,
):
    repo, scheduler, base = prepared
    attest = _setup(prepared, tool_env, monkeypatch, driver)
    jobs = len(scheduler.rows(driver))
    if stop == "no_run_directory":

        def die(*args):
            raise ToolError("scheduler_down", "the client lost the site", exit_class="unreachable")

        with monkeypatch.context() as patch:
            patch.setattr("rrun.commands.submit._launch", die)
            _invoke(capsys, 4, "submit", "submit.toml")
    else:
        checkpoint = "ep.token_claimed" if stop == "folder_removed" else stop
        _interrupted(repo, checkpoint, "submit", "submit.toml")
    run, run_dir = _newest(base)
    _invoke(capsys, 0, "abandon", run, "--reason", "never launched")
    if stop == "folder_removed":
        shutil.rmtree(run_dir)
    row = _settled(capsys, run)
    if stop in ("submit.rundir", "ep.token_claimed"):
        assert not any(value for key, value in row.items() if key != "run_id"), row
        args = ("clean", run, "--discard-unsealed", "never launched", *attest)
        cleaned = _invoke(capsys, 0, *args)["result"]["runs"][0]
        (snapshot,) = (item["path"] for item in cleaned["targets"] if item["kind"] == "snapshot")
        assert cleaned["cleaned"] and not run_dir.exists() and not Path(snapshot).exists()
    else:
        assert row is None
    assert len(scheduler.rows(driver)) == jobs
    if stop in ("no_run_directory", "ep.stage.copied"):
        # Such a run has nothing to clean, so its snapshot goes with the next run of the same commit.
        (base / "go").touch()
        job = _invoke(capsys, 0, "submit", "submit.toml")["result"]["jobs"][0]["id"]
        scheduler.wait(driver, job, "COMPLETED")
        again, _ = _newest(base)
        _settled(capsys, again)
        _fetch(repo, base, again)
        assert _invoke(capsys, 0, "clean", again)["result"]["runs"][0]["cleaned"]
        assert not list((base / "root/proj/snapshots").iterdir())


def test_recovery_seal_job_whose_reply_was_lost_before_the_abandonment(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    # No tree is small enough to be sealed without a job.
    _setup(prepared, tool_env, monkeypatch, "slurm", seal={"inline_max_files": 0, "job": {"cpus": 1}})
    (base / "kill").touch()
    (base / "go").touch()
    job = _invoke(capsys, 0, "submit", "submit.toml")["result"]["jobs"][0]["id"]
    scheduler.wait("slurm", job, "FAILED")
    _interrupted(repo, "ep.scheduler_returned", "reconcile", "--site", "test")
    run, run_dir = _newest(base)
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        # The interrupted reconcile still holds the site's lease.
        db.execute("DELETE FROM locks")
    _invoke(capsys, 0, "abandon", run, "--reason", "the connection was lost")
    scheduler.wait_until(lambda: "waiting" not in _settled(capsys, run), timeout=30)
    assert _query(base, "SELECT seal_number, seal_job_name FROM seals WHERE run_id = ?", run) == [(1, None)]
    _fetch(repo, base, run)
    assert _invoke(capsys, 0, "clean", run)["result"]["runs"][0]["cleaned"]
    assert not run_dir.exists()


@pytest.mark.parametrize("seal_job", [False, True])
# Torque forgets the retry before anything asks about it, so that the ledger never learns how it ended.
@pytest.mark.parametrize("driver,known", [("slurm", "failed"), ("torque", "unknown")])
def test_abandoned_retry_of_a_sealed_run_gets_a_seal(
    prepared,  # noqa: F811
    capsys,
    monkeypatch,
    tool_env,
    driver,
    known,
    seal_job,
):
    repo, scheduler, base = prepared
    tables = {"seal": {"inline_max_files": 0, "job": {"cpus": 1}}} if seal_job else {}
    attest = _setup(prepared, tool_env, monkeypatch, driver, **tables)
    # Fails once, which is sealed; the retry kills its launcher before anything is.
    (repo / "run.sh").write_text(
        '#!/bin/bash\nif [[ -e "$DIR_RUN/output/marker" ]]; then kill -KILL "$PPID"; exit 1; fi\n'
        'touch "$DIR_RUN/output/marker"; exit 1\n'
    )
    git(repo, "commit", "-qam", "fail, then die unsealed")
    job = _invoke(capsys, 0, "submit", "submit.toml")["result"]["jobs"][0]["id"]
    scheduler.wait(driver, job, "FAILED")
    run, run_dir = _newest(base)
    assert _settled(capsys, run)["seals_recorded"]
    retry = _invoke(capsys, 0, "resubmit", run, "--failed")["result"]["retry_jobs"][0]["id"]
    scheduler.wait(driver, retry, "FAILED")
    if known == "unknown":
        scheduler.purge_after(driver, 0)
    # The ledger must have asked about the retry before it lets the run be abandoned, without anything sealing it.
    config = load_ledger_config()
    client = build_client(Namespace(actor=None), config)
    observe_sites(client, config, ["test"], now=datetime.now(timezone.utc), timeout=10)
    assert _query(base, "SELECT outcome FROM jobs WHERE run_id = ? AND role = 'retry'", run) == [(known,)]
    _invoke(capsys, 0, "abandon", run, "--reason", "the retry is not wanted")

    rows = []

    def sealed():
        rows.append(_settled(capsys, run))
        return _query(base, "SELECT outputs_state FROM runs WHERE run_id = ?", run) == [("sealed",)]

    scheduler.wait_until(sealed, timeout=30)
    assert sum(len(row["direct_seals"]) for row in rows) == (not seal_job)
    assert sum(len(row["seal_jobs_submitted"]) for row in rows) == seal_job
    _fetch(repo, base, run)
    assert _invoke(capsys, 0, "clean", run, *attest)["result"]["runs"][0]["cleaned"]
    assert not run_dir.exists()


@pytest.mark.parametrize("ending", ["found", "abandoned"])
def test_retry_whose_reply_was_lost(prepared, capsys, monkeypatch, tool_env, ending):  # noqa: F811
    repo, scheduler, base = prepared
    attest = _setup(prepared, tool_env, monkeypatch, "torque", _ARRAY.split('[[job]]\nname="combine')[0])
    # Each task fails once, and the retry succeeds.
    (repo / "run.sh").write_text(
        '#!/bin/bash\nmarker="$DIR_RUN/output/failed-$RUN_TASK_INDEX"\n'
        '[ -e "$marker" ] || { touch "$marker"; exit 1; }\n'
        'touch "$DIR_RUN/output/done-$RUN_TASK_INDEX"\n'
    )
    git(repo, "commit", "-qam", "fail once")
    submitted = _invoke(capsys, 0, "submit", "submit.toml")["result"]
    scheduler.wait("torque", submitted["seal_job"]["id"], "COMPLETED")
    run, run_dir = _newest(base)
    assert _settled(capsys, run)["seals_recorded"]
    _interrupted(repo, "ep.scheduler_returned", "resubmit", run, "--failed")
    retry = max(row["id"] for row in scheduler.rows("torque"))
    scheduler.wait("torque", retry, "COMPLETED")
    assert _invoke(capsys, 3, "abandon", run, "--reason", "early")["error"]["code"] == "abandon_jobs_active"

    # The queue no longer lists the retry.
    qstat = scheduler.bin / "qstat"
    listing = qstat.read_text()
    qstat.write_text(listing.replace("os.execv(", "sys.argv[1:] == ['-f'] and sys.exit(0)\nos.execv("))
    for _ in range(2):
        reply = _invoke(capsys, 5, "resubmit", run, "--failed")
        assert reply["error"]["code"] == "resubmit_unknown"
        assert _query(base, "SELECT jobs_state, outputs_state FROM runs WHERE run_id = ?", run) == [("unknown", "open")]
    known = "SELECT outcome, scheduler_job_id FROM jobs WHERE run_id = ? AND ordinal > 1 ORDER BY ordinal"
    assert _query(base, known, run) == [("unknown", None)] * 2
    if ending == "found":
        qstat.write_text(listing)
        found = _invoke(capsys, 0, "resubmit", run, "--failed")["result"]
        assert found["retry_jobs"][0]["id"].startswith(f"{retry}[]")
        assert _query(base, "SELECT jobs_state FROM runs WHERE run_id = ?", run) == [("pending",)]
        scheduler.wait("torque", found["seal_job"]["id"], "COMPLETED")
        assert _settled(capsys, run)["seals_recorded"]
        assert _query(base, "SELECT jobs_state FROM runs WHERE run_id = ?", run) == [("succeeded",)]
    else:
        _invoke(capsys, 0, "abandon", run, "--reason", "the retry cannot be found")
        # The retry's seal job was never submitted, and reconcile seals what the retry left.
        assert len(_settled(capsys, run)["direct_seals"]) == 1
    assert max(row["id"] for row in scheduler.rows("torque")) == retry + (ending == "found")
    _fetch(repo, base, run)
    assert _invoke(capsys, 0, "clean", run, *attest)["result"]["runs"][0]["cleaned"]
    assert not run_dir.exists()
