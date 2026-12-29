# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run actions against the stand-in over the local site transport."""

import json
import os
import pwd
import sys

import pytest

from observe.support_runs import seed
from rrun.cli import main
from rrun.client.client import Client
from rrun.client.machine import host_identity
from rrun.client.transport import InProcessTransport
from rrun.commands import inspect
from rrun.common.session import open_site_session
from rrun.common.transport import LocalProcessTransport
from rrun.sites.config import load_ledger_config
from rrun.store import Store
from rrun.store.schema import format_time


@pytest.fixture
def action_site(tmp_path, scheduler, monkeypatch, capsys):
    site_dir = tmp_path / "config" / "rrun" / "sites"
    site_dir.mkdir(parents=True)
    user = pwd.getpwuid(os.getuid()).pw_name
    monkeypatch.setenv("RRUN_STANDIN_USER", user)
    root = tmp_path / "site"
    root.mkdir()
    scratch = root / "scratch"
    scratch.mkdir()
    profile = site_dir / "cluster1.toml"
    path = tmp_path / "store"
    with Store(path):
        pass
    config = load_ledger_config({"XDG_CONFIG_HOME": str(tmp_path / "config"), "HOME": str(tmp_path)})
    monkeypatch.setattr(inspect, "load_ledger_config", lambda: config)

    def setup(driver="slurm", python="python3"):
        profile.write_text(
            f'schema = 1\n[site]\nkey = "cluster1"\nuser = "{user}"\nhostnames = ["*"]\n'
            f'[ssh]\nalias = "standin"\npython = "{python}"\n'
            f'[scheduler]\ndriver = "{driver}"\n[storage]\nroot = "{root}"\n[storage.scratch]\nshared = "{scratch}"\n'
        )

    def session(site, config, **kwargs):
        transport = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
        return open_site_session(site, config, transport=transport, **kwargs)

    def invoke(*args, status=0, actor="test", events=None):
        from rrun.commands import actions

        def client(*_):
            return Client(tmp_path / f"client-{actor}", InProcessTransport(path), {"kind": "script", "user": actor})

        monkeypatch.setattr(inspect, "build_client", client)
        monkeypatch.setattr(actions, "build_client", client)
        code = main(["--json", *args])
        out = capsys.readouterr().out
        lines = [json.loads(line) for line in out.splitlines()]
        if events is not None:
            events.extend(lines[:-1])
        result = lines[-1]
        assert code == status, result
        return result

    monkeypatch.setattr(inspect, "open_site_session", session)
    return setup, invoke, path, root, user


def _another_run(store, run, job, directory):
    other = "example/20260101T0001Z-bbbbbb"
    db = store.connection
    db.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, site_key, account, "
        "run_directory, launch_state, launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
        "site_data_changed_at) SELECT ?, project_id, ?, kind, registered_at, submitted_by, site_key, account, ?, "
        "launch_state, launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
        "site_data_changed_at FROM runs WHERE run_id=?",
        (other, other.split("/")[1], str(directory), run),
    )
    db.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, submitted_at, outcome) "
        "VALUES (?, 'payload', 0, 'payload', ?, ?, 'pending')",
        (other, job, format_time()),
    )
    return other


def _submit(scheduler, driver, script, *options):
    command = ("sbatch", "--parsable") if driver == "slurm" else ("qsub",)
    return scheduler.command(*command, *options, str(script)).stdout.strip()


def test_cancel_exact_run_jobs_and_takeover(action_site, scheduler, tmp_path):
    setup, invoke, path, root, user = action_site
    setup()
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nsleep 60\n")
    job = _submit(scheduler, "slurm", script)
    scheduler.wait("slurm", job, "RUNNING")
    other = _submit(scheduler, "slurm", script, "--dependency=afterany:9000")
    unowned = _submit(scheduler, "slurm", script, "--dependency=afterany:9000")
    seal = _submit(scheduler, "slurm", script, f"--dependency=afterany:{job}")
    with Store(path) as store:
        run, directory = seed(store, root, job_id=job)
        store.connection.execute("UPDATE runs SET account = ?", (user,))
        store.connection.execute("UPDATE actors SET host = ? WHERE user = 'test'", (host_identity(),))
        _another_run(store, run, other, directory)
        store.connection.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, outcome) "
            "VALUES (?, 'seal', 1, 'seal', ?, 'pending')",
            (run, seal),
        )
    assert invoke("abandon", run, "--reason", "stop", status=3)["error"]["code"] == "abandon_jobs_active"
    denied = invoke("cancel", run, "--reason", "stop", actor="next", status=3)
    assert denied["error"]["code"] == "takeover_required"
    scheduler.wait("slurm", job, "RUNNING")
    result = invoke("cancel", run, "--reason", "stop", "--takeover", "maintenance", actor="next")["result"]
    assert [(j["scheduler_job_id"], j["outcome"]) for j in result["cancelled"]] == [
        (job, "cancelled"),
        (seal, "cancelled"),
    ]
    assert result["observed_at"]
    scheduler.wait("slurm", other, "PENDING")
    scheduler.wait("slurm", unowned, "PENDING")
    with Store(path) as store:
        db = store.connection
        event = db.execute("SELECT detail_json FROM events WHERE kind='run.cancel_requested'").fetchone()
        assert json.loads(event[0])["reason"] == "stop"
        assert db.execute("SELECT jobs_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "cancelled"
    assert invoke("cancel", run, "--reason", "again", actor="next")["result"]["cancelled"] == []
    assert invoke("abandon", run, "--reason", "stop", actor="next")["result"]["abandoned"]


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_alter_pending(action_site, scheduler, tmp_path, driver):
    setup, invoke, path, root, user = action_site
    setup(driver)
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nsleep 60\n")
    deps = ("--dependency=afterany:9000",) if driver == "slurm" else ("-W", "depend=afterany:9000.server")
    array = ("--array=1-2",) if driver == "slurm" else ("-t", "1-2")
    job = _submit(scheduler, driver, script, *deps, *array)
    parent = _submit(scheduler, driver, script, *deps)
    with Store(path) as store:
        run, directory = seed(store, root, job_id=job, tasks=(1, 2))
        store.connection.execute("UPDATE runs SET account = ?", (user,))
        store.connection.execute("UPDATE actors SET host = ? WHERE user = 'test'", (host_identity(),))
        store.connection.execute("UPDATE jobs SET array_spec = '1-2'")
        predecessor = _another_run(store, run, parent, directory)

    def states():
        return scheduler.wait(driver, job.replace("[]", ""), "PENDING")

    invoke("alter", run, "--hold")
    assert all(row["hold"] for row in states())
    invoke("alter", run, "--release")
    assert all(not row["hold"] for row in states())
    invoke("alter", run, "--throttle", "1")
    assert all(row["throttle"] == 1 for row in states())
    invoke("alter", run, "--after", predecessor)
    assert all(row["dependencies"] == [{"kind": "afterany", "id": "2"}] for row in states())
    if driver == "slurm":
        invoke("alter", run, "--no-after")
        assert all(row["dependencies"] == [] for row in scheduler.rows(driver) if row["id"] == 1)
    else:
        assert invoke("alter", run, "--no-after", status=3)["error"]["code"] == "alter_unsupported"
        result = invoke("cancel", run, "--reason", "stop array")["result"]
        assert result["cancelled"][0]["outcome"] == "failed"
        scheduler.wait("torque", job.replace("[]", ""), "CANCELLED")


def test_direct_refuses_named_changes(action_site):
    setup, invoke, path, root, _ = action_site
    setup("direct")
    with Store(path) as store:
        run, _ = seed(store, root, job_id="direct-000000000001")
    for change, value in (("--throttle", "2"), ("--after", run)):
        result = invoke("alter", run, change, value, status=3)
        assert result["error"]["code"] == "alter_unsupported"
        assert "direct" in result["error"]["message"] and change in result["error"]["message"]


def test_exec_argv_and_exit(action_site):
    setup, invoke, path, root, user = action_site
    setup()
    with Store(path) as store:
        run, directory = seed(store, root)
        store.connection.execute("UPDATE runs SET account = ?", (user,))
        store.connection.execute("UPDATE actors SET host = ? WHERE user = 'test'", (host_identity(),))
    value = "space 'quotes' \"double\" $HOME\nnewline"
    events = []
    command = (
        "import json, os, sys; print(json.dumps([os.getcwd(), *sys.argv[1:]])); sys.stderr.write('err'); sys.exit(7)"
    )
    result = invoke(
        "exec",
        run,
        "--",
        sys.executable,
        "-c",
        command,
        value,
        "--json",
        status=1,
        events=events,
    )
    assert result["error"]["code"] == "exec_failed"
    assert result["result"]["exit_status"] == 7
    assert result["result"]["observed_at"]
    assert json.loads("".join(e["text"] for e in events if e["output"] == "stdout")) == [
        str(directory),
        value,
        "--json",
    ]
    assert "".join(e["text"] for e in events if e["output"] == "stderr") == "err"
    directory.rename(root / "moved")
    assert invoke("exec", run, "--", "pwd", status=3)["error"]["code"] == "run_directory_missing"


@pytest.mark.parametrize("array", [False, True])
def test_exec_in_slurm(action_site, scheduler, tmp_path, array):
    setup, invoke, path, root, _ = action_site
    setup()
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nsleep 60\n")
    job = _submit(scheduler, "slurm", script, *(("--array=2",) if array else ()))
    scheduler.wait("slurm", job, "RUNNING")
    with Store(path) as store:
        run, _ = seed(store, root, job_id=job, tasks=(2,) if array else ())
        store.connection.execute("UPDATE actors SET host = ? WHERE user = 'test'", (host_identity(),))
    events = []
    options = ["--in-job", "--task", "2"] if array else ["--in-job"]
    result = invoke(
        "exec",
        run,
        *options,
        "--",
        sys.executable,
        "-c",
        "import os; print(os.environ['SLURM_JOB_ID'])",
        events=events,
    )["result"]
    assert result["exit_status"] == 0
    assert "".join(e["text"] for e in events).strip() == ("1000100002" if array else job)


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_site_compute_job(action_site, scheduler, driver):
    setup, invoke, path, root, _ = action_site
    setup(driver)
    node, cache = root.parent / "node" / "disk", root / "cache"
    cache.mkdir()
    with (root.parent / "config/rrun/sites/cluster1.toml").open("a") as profile:
        profile.write(f'inside = "$DIR_RUN/scratch/tmp"\n[storage.cache]\nbig = "{cache}"\n')
        profile.write(f'[capabilities]\nnode_scratch = "{node}"\n')
    parent = root / ".rrun-check"
    parent.mkdir(mode=0o700)
    sibling = parent / "existing"
    sibling.mkdir()
    result = invoke("site", "check", "cluster1", "--job")["result"]
    checks = {check["name"]: check for check in result["checks"]}
    assert checks["compute.interpreter"]["ok"]
    assert checks["compute.storage.shared"]["ok"]
    # A cache is probed like scratch, scratch inside the run directory not at all, and a missing node place is made.
    assert checks["storage.cache.big"]["ok"] and checks["compute.storage.cache.big"]["ok"]
    assert not any("inside" in name for name in checks)
    assert checks["compute.node_scratch"]["ok"] and node.stat().st_mode & 0o777 == 0o700
    assert list(parent.iterdir()) == [sibling]
    rows = scheduler.rows(driver)
    assert len(rows) == 1
    assert rows[0]["accepted"]["TimeLimit" if driver == "slurm" else "Resource_List.walltime"] == "00:01:00"
    with Store(path) as store:
        assert store.connection.execute("SELECT count(*) FROM runs").fetchone()[0] == 0


def test_site_compute_missing_interpreter_and_preflight(action_site, scheduler, tmp_path):
    setup, invoke, _, root, _ = action_site
    interpreter = tmp_path / "python-on-login"
    interpreter.write_text(f'#!/bin/sh\n[ -z "$SLURM_JOB_ID" ] || exit 127\nexec "{sys.executable}" "$@"\n')
    interpreter.chmod(0o700)
    setup(python=str(interpreter))
    result = invoke("site", "check", "cluster1", "--job", status=6)
    assert result["error"]["code"] == "site_check_failed"
    failed = [check for check in result["result"]["checks"] if not check["ok"]]
    assert [check["name"] for check in failed] == ["compute.interpreter"]
    assert "[ssh] python" in failed[0]["fix"]
    assert list((root / ".rrun-check").iterdir()) == []
    (root / "scratch").rmdir()
    result = invoke("site", "check", "cluster1", "--job", status=6)
    assert [check["name"] for check in result["result"]["checks"] if not check["ok"]] == ["storage.shared"]
    assert len(scheduler.rows("slurm")) == 1


def test_exec_output_is_bounded_per_stream(action_site):
    setup, invoke, path, root, _ = action_site
    setup()
    with Store(path) as store:
        run, _ = seed(store, root)
        store.connection.execute("UPDATE actors SET host = ? WHERE user = 'test'", (host_identity(),))
    events = []
    command = "import sys; sys.stdout.write('a' * 1100000); sys.stderr.write('b' * 1100000)"
    result = invoke("exec", run, "--", sys.executable, "-c", command, events=events)["result"]
    assert result["exit_status"] == 0
    assert result["stdout_truncated"] and result["stderr_truncated"]
    for stream in ("stdout", "stderr"):
        assert sum(len(event["text"]) for event in events if event["output"] == stream) == 1024 * 1024


def test_site_compute_skips_failed_scheduler(action_site, scheduler):
    setup, invoke, _, root, _ = action_site
    setup()
    command = scheduler.bin / "squeue"
    command.write_text('#!/bin/sh\n[ "$1" = "--version" ] && echo "stand-in"\n')
    result = invoke("site", "check", "cluster1", "--job", status=4)
    assert result["error"]["code"] == "scheduler_down"
    assert not (root / ".rrun-check").exists()
    assert scheduler.rows("slurm") == []
