# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Waiter lifecycle and scheduler observation integration."""

import json
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import pwd
import signal
import subprocess
import sys
import threading
import time

import pytest

from rrun.commands import observe, wait
from rrun.endpoint import framing
from rrun.common.output import ToolError
from rrun.common.session import open_site_session
from rrun.common.transport import LocalProcessTransport
from rrun.sites.config import load_ledger_config
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.store import Store

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "observe"))
from support_runs import seed


# Scratch removal reads /proc and needs cgroups; elsewhere it correctly stays pending.
LINUX_ONLY = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")


def until(fn, timeout=10):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = fn()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("timed out")


def cli(*args):
    return subprocess.run([sys.executable, "-m", "rrun", "--json", *args], text=True, capture_output=True, timeout=15)


def call(*args):
    proc = cli(*args)
    try:
        body = json.loads(proc.stdout)
    except ValueError:
        pytest.fail(f"invalid output: {proc.stdout} {proc.stderr}")
    return proc.returncode, body


@pytest.fixture
def local_site(tmp_path, scheduler, monkeypatch):
    directory = Path(os.environ["XDG_CONFIG_HOME"]) / "rrun" / "sites"
    directory.mkdir(parents=True)
    user = pwd.getpwuid(os.getuid()).pw_name
    text = (
        Path("tests/fixtures/sites/cluster1.toml")
        .read_text()
        .replace('user = "alice"', f'user = "{user}"')
        .replace('hostnames = ["login*.cluster1.example.edu"]', 'hostnames = ["*"]')
        .replace("login_shell = true", "login_shell = false")
    )
    (directory / "cluster1.toml").write_text(text)
    # Exercise the real endpoint through a local process in detached CLI tests.
    ssh = scheduler.bin / "ssh"
    ssh.write_text('#!/bin/bash\nexec /bin/sh -c "${!#}"\n')
    ssh.chmod(0o755)
    return directory


def script(tmp_path, contents):
    path = tmp_path / "job.sh"
    path.write_text("#!/bin/sh\n" + contents + "\n")
    path.chmod(0o755)
    return path


def test_receipt_and_array(tmp_path, scheduler, local_site, monkeypatch):
    config = load_ledger_config()
    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    scheduler.purge_after("torque", 0)
    site = local_site / "cluster1.toml"
    site.write_text(site.read_text().replace('driver = "slurm"', 'driver = "torque"'))
    job = scheduler.command("qsub", str(script(tmp_path, "exit 0"))).stdout.strip()
    scheduler.wait("torque", job, "COMPLETED")
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=job)
    (directory / "state" / ("exit_status." + job.split(".")[0] + ".r0")).write_text("0\n")
    with Store(store_path) as store:
        db = store.connection
        at = "2026-12-06T12:00:00.000000Z"
        digest = "b" * 64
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
    result = wait._poll(client, config, {"items": [run]}, 10)
    assert result[0]["state"] == "succeeded"
    assert result[0]["verdict"] == "done"
    site.write_text(site.read_text().replace('driver = "torque"', 'driver = "slurm"'))
    job = scheduler.command(
        "sbatch", "--parsable", "--array=1-2", str(script(tmp_path, '[ "$SLURM_ARRAY_TASK_ID" = 1 ]'))
    ).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED", index=1)
    scheduler.wait("slurm", job, "FAILED", index=2)
    result = wait._poll(client, config, {"items": ["cluster1:" + job]}, 10)
    assert result[0]["verdict"] == "failed"


def test_deadline_and_transport_loss(local_site, scheduler):
    job = scheduler.command("sbatch", "--parsable", str(script(scheduler.root, "sleep 30"))).stdout.strip()
    # The deadline leaves room for a first session on a loaded machine; a site never observed gives 4, not 7.
    code, body = call("wait", "cluster1:" + job, "--poll", "0.1", "--deadline", "4s")
    assert code == 7, body
    (scheduler.bin / "ssh").write_text("#!/bin/sh\nexit 1\n")
    code, body = call("wait", "cluster1:" + job, "--poll", "0.1", "--deadline", "0.5s")
    assert code == 4, body
    assert body["result"]["verdict"] == "unreachable"


def test_detach_dead_replaced_and_stop(tmp_path, scheduler, local_site):
    release = tmp_path / "release"
    job = scheduler.command(
        "sbatch", "--parsable", str(script(tmp_path, f'while [ ! -f "{release}" ]; do sleep 0.1; done'))
    ).stdout.strip()
    args = ["cluster1:" + job, "--poll", "0.2", "--deadline", "8s", "--detach"]
    old = call("wait", *args)[1]["result"]["watch_id"]
    old_record = until(lambda: v if (v := call("watch", "show", old)[1]["result"])["last_observation"] else None)
    same = call("wait", *args)[1]["result"]["watch_id"]
    assert old == same
    os.kill(old_record["pid"], signal.SIGKILL)
    until(lambda: not call("watch", "show", old)[1]["result"]["alive"])
    assert not next(r for r in call("watch", "ls")[1]["result"]["items"] if r["id"] == old)["alive"]
    new = call("wait", *args)[1]["result"]["watch_id"]
    assert new != old
    try:
        until(lambda: v if (v := call("watch", "show", new)[1]["result"])["last_observation"] else None)
        assert call("watch", "stop", new)[1]["result"]["verdict"] == "stopped"
        assert scheduler.rows("slurm")[0]["state"] == "RUNNING"
    finally:
        release.touch()
        scheduler.wait("slurm", job, "COMPLETED")


def test_detach_to_verdict(tmp_path, scheduler, local_site):
    release = tmp_path / "release"
    job = scheduler.command(
        "sbatch", "--parsable", str(script(tmp_path, f'while [ ! -f "{release}" ]; do sleep 0.1; done'))
    ).stdout.strip()
    watch_id = call("wait", "cluster1:" + job, "--poll", "0.2", "--deadline", "8s", "--detach")[1]["result"]["watch_id"]
    try:
        until(lambda: v if (v := call("watch", "show", watch_id)[1]["result"])["last_observation"] else None)
        release.touch()
        record = until(lambda: v if (v := call("watch", "show", watch_id)[1]["result"])["verdict"] else None)
        assert record["verdict"] == "done"
    finally:
        release.touch()
        call("watch", "stop", watch_id)


def test_legacy_watch_uses_its_recorded_default_store(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from support.sites import write_config

    original = tmp_path / "original"
    replacement = tmp_path / "replacement"
    write_config(os.environ, values={"store": {"path": str(replacement)}})
    watch_id = "a" * 32
    record = {
        "schema": 1,
        "id": watch_id,
        "pid": os.getpid(),
        "process_token": wait._proc_token(os.getpid()),
        "request": {"store": {"home": "local", "path": str(original)}, "items": ["cluster1:37"]},
        "verdict": None,
        "heartbeat_time": wait._now(),
        "poll": 1,
    }
    with wait._locked() as root:
        wait.atomic_json(wait._path(root, watch_id), record)
    assert wait.watch_show(SimpleNamespace(id=watch_id))["ledger"] == "default"
    assert [item["ledger"] for item in wait.watch_ls(None)["items"]] == ["default"]

    def owner(record, args, config, client):
        assert client.ledger.name == "default"
        assert client.transport.store_path == original
        assert client.state_dir == root.parent
        return {"id": record["id"], "verdict": "done"}

    monkeypatch.setattr(wait, "_owner", owner)
    assert wait.wait(SimpleNamespace(_watch=watch_id, actor=None))["verdict"] == "done"
    record["verdict"] = "done"
    wait.atomic_json(wait._path(root, watch_id), record)
    assert wait.watch_stop(SimpleNamespace(id=watch_id)) == {**record, "alive": False}


def test_starting_waiter_with_short_poll_is_not_stale(monkeypatch):
    # A detached waiter that needs longer than three short polls to start must not be judged stale and killed.
    record = {"verdict": None, "pid": os.getpid(), "process_token": wait._proc_token(os.getpid()), "poll": 0.1}
    monkeypatch.setattr(wait, "_now", lambda: 1000.0)
    record["heartbeat_time"] = 1000.0 - 5
    assert wait._alive(record)
    record["heartbeat_time"] = 1000.0 - wait._STALE_FLOOR_SECONDS - 1
    assert not wait._alive(record)
    record.update(poll=60.0, heartbeat_time=1000.0 - 170)
    assert wait._alive(record)


def _watches():
    return call("watch", "ls")[1]["result"]["items"]


def test_mcp_wait_error_ends_its_record_and_a_stale_mcp_owner_is_not_killed(local_site):
    from rrun.mcp import tools

    # An error inside an MCP wait used to leave an unfinished record owned by the server's own process.
    arguments = {"items": ["nosuch:1"], "poll": 0.2, "timeout": 2}
    first = tools.call("wait", arguments, None)
    assert first["isError"] and first["structuredContent"]["error"]["code"] == "site_unknown"
    (record,) = _watches()
    assert record["verdict"] == "ended" and record["embedded"] and record["error"]["code"] == "site_unknown"
    # A repeated wait reports the error again instead of following the old record to a deadline.
    again = tools.call("wait", {**arguments, "timeout": 3}, None)
    assert again["structuredContent"]["error"]["code"] == "site_unknown"

    # A stale unfinished record owned by this process (as by an MCP server) is ended, never signalled.
    path = wait._path(wait._root(), record["id"])
    stale = json.loads(path.read_text())
    stale.update(verdict=None, error=None, heartbeat_time=time.time() - 3600)
    path.write_text(json.dumps(stale))
    code, body = call("wait", "nosuch:1", "--poll", "0.2", "--deadline", "2s")
    assert body["error"]["code"] == "site_unknown"
    ended = json.loads(path.read_text())
    assert ended["verdict"] == "ended" and ended["reason"] == "stale"


def test_watch_stop_ends_an_mcp_wait_without_a_signal(tmp_path, scheduler, local_site):
    from rrun.mcp import tools

    release = tmp_path / "release"
    job = scheduler.command(
        "sbatch", "--parsable", str(script(tmp_path, f'while [ ! -f "{release}" ]; do sleep 0.1; done'))
    ).stdout.strip()
    replies = []
    arguments = {"items": ["cluster1:" + job], "poll": 0.2, "timeout": 60}
    thread = threading.Thread(target=lambda: replies.append(tools.call("wait", arguments, None)))
    thread.start()
    try:
        record = until(lambda: next((r for r in _watches() if r["last_observation"]), None), timeout=30)
        assert record["embedded"] and record["pid"] == os.getpid()
        assert call("watch", "stop", record["id"])[1]["result"]["verdict"] == "stopped"
        thread.join(30)
        assert not thread.is_alive()
        assert replies[0]["structuredContent"]["error"]["code"] == "wait_stopped"
    finally:
        release.touch()
        thread.join(30)
        scheduler.wait("slurm", job, "COMPLETED")


def test_precedence_and_wait_facts():
    assert wait.most_urgent(["failed", "unknown", "deadline"]) == "unknown"
    assert (
        wait.job_wait_verdict(
            wait._bare_state(
                [
                    {"index": 1, "restart": 0, "state": "succeeded"},
                    {"index": 1, "restart": 1, "state": "failed"},
                ]
            )
        )[0]
        == "failed"
    )
    with pytest.raises(ToolError):
        wait._return({"id": "x", "verdict": "unknown"})


def test_follower_shares_poll_and_timeout(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    entered, release = Event(), Event()
    calls = []

    def poll(client, config, request, timeout):
        calls.append(timeout)
        entered.set()
        assert release.wait(3)
        return [
            {
                "id": "cluster1:37",
                "state": "succeeded",
                "verdict": "done",
                "basis": "scheduler alone",
                "reachable": True,
            }
        ]

    monkeypatch.setattr(wait, "_poll", poll)
    args = SimpleNamespace(_watch=None, items=["cluster1:37"], deadline="2s", poll=0.2, detach=False, actor=None)
    with ThreadPoolExecutor(max_workers=2) as pool:
        owner = pool.submit(wait.wait, args)
        assert entered.wait(2)
        follower = pool.submit(wait.wait, args)
        time.sleep(0.3)
        assert len(calls) == 1
        release.set()
        assert owner.result(timeout=3)["watch_id"] == follower.result(timeout=3)["watch_id"]
    assert 0 < calls[0] <= 2


@pytest.mark.parametrize("leader_end", ["deadline", "stopped"])
def test_follower_keeps_own_deadline(tmp_path, scheduler, local_site, leader_end):
    release = tmp_path / "follower-release"
    job = scheduler.command(
        "sbatch", "--parsable", str(script(tmp_path, f'while [ ! -f "{release}" ]; do sleep 0.1; done'))
    ).stdout.strip()
    leader = call("wait", "cluster1:" + job, "--poll", "0.1", "--deadline", "3s", "--detach")[1]["result"]["watch_id"]
    follower = subprocess.Popen(
        [sys.executable, "-m", "rrun", "--json", "wait", "cluster1:" + job, "--poll", "0.1", "--deadline", "90s"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        until(lambda: v if (v := call("watch", "show", leader)[1]["result"])["last_observation"] else None, timeout=30)
        if leader_end == "stopped":
            call("watch", "stop", leader)
        else:
            # A slow first session can end the leader as unreachable; the follower takes over from either. Under a
            # loaded full suite the detached leader can take well past its 3-second deadline to observe and to record
            # a verdict; the waits stay within the suite's 120-second limit per test, and the follower's deadline
            # outlasts them.
            until(
                lambda: call("watch", "show", leader)[1]["result"]["verdict"] in {"deadline", "unreachable"}, timeout=30
            )
        release.touch()
        out, err = follower.communicate(timeout=30)
        assert follower.returncode == 0, (out, err)
        assert json.loads(out)["result"]["verdict"] == "done"
    finally:
        release.touch()
        if follower.poll() is None:
            follower.kill()
            follower.wait()


def test_lease_busy_reaches_deadline_without_site_failure(tmp_path, scheduler, local_site):
    config = load_ledger_config()
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, _ = seed(store, tmp_path / "runs")
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    assert client.lease("observe.lock", {"site": "cluster1", "holder": "other", "lease_seconds": 120})["ok"]
    result = wait._poll(client, config, {"items": [run]}, 1, expired=True)[0]
    assert result["verdict"] == "deadline" and result["reachable"]


def test_wait_alone_supplies_missing_seal(tmp_path, scheduler, local_site, monkeypatch):
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    job = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "exit 0"))).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=job)
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    result = wait._poll(client, config, {"items": [run]}, 10)
    assert result[0]["verdict"] == "done", result
    with Store(store_path) as store:
        assert (
            store.connection.execute("SELECT outputs_state FROM runs WHERE run_id = ?", (run,)).fetchone()[0]
            == "sealed"
        )


def test_wait_replaces_a_failed_seal_job(tmp_path, scheduler, local_site, monkeypatch):
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    payload_script = script(tmp_path, "exit 0")
    payload = scheduler.command("sbatch", "--parsable", str(payload_script)).stdout.strip()
    scheduler.wait("slurm", payload, "COMPLETED")
    seal_script = tmp_path / "failed-seal.sh"
    seal_script.write_text("#!/bin/sh\nexit 1\n")
    seal_script.chmod(0o755)
    seal_job = scheduler.command("sbatch", "--parsable", str(seal_script)).stdout.strip()
    scheduler.wait("slurm", seal_job, "FAILED")
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=payload)
        store.connection.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, submitted_at, outcome) "
            "VALUES (?, 'seal', 1, 'seal', ?, ?, 'pending')",
            (run, seal_job, "2026-01-01T00:00:00.000000Z"),
        )
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    result = wait._poll(client, config, {"items": [run]}, 10)
    assert result[0]["verdict"] == "done", result
    with Store(store_path) as store:
        assert tuple(
            store.connection.execute("SELECT jobs_state, outputs_state FROM runs WHERE run_id=?", (run,)).fetchone()
        ) == ("succeeded", "sealed")


def test_walltime_kill_is_sealed_by_reconcile(tmp_path, scheduler, local_site, monkeypatch):
    from rrun.commands.reconcile import reconcile_sites

    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    job = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "sleep 60"))).stdout.strip()
    scheduler.wait("slurm", job, "RUNNING")
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=job)
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    scheduler.kill_walltime(job)
    scheduler.wait("slurm", job, "TIMEOUT")
    result = reconcile_sites(client, config)
    assert result["sites"]["cluster1"]["checked"], result
    assert result["sites"]["cluster1"]["runs"][0]["direct_seals"][0]["seal_number"] == 1
    with Store(store_path) as store:
        assert (
            store.connection.execute("SELECT outputs_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "sealed"
        )


def test_large_seal_job_is_submitted_once(tmp_path, scheduler, local_site, monkeypatch):
    from rrun.commands.reconcile import reconcile_sites
    from rrun.endpoint import seal as seal_module, manifest as manifest_module

    site_path = local_site / "cluster1.toml"
    site_path.write_text(site_path.read_text().replace("inline_max_files = 2000", "inline_max_files = 0"))
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    payload = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "exit 0"))).stdout.strip()
    scheduler.wait("slurm", payload, "COMPLETED")
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=payload)
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "output" / "result").write_text("done")
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    (directory / "seal.py").write_text(Path(seal_module.__file__).read_text())
    (directory / "manifest.py").write_text(Path(manifest_module.__file__).read_text())
    first = reconcile_sites(client, config)
    assert first["sites"]["cluster1"]["checked"], first
    submitted = first["sites"]["cluster1"]["runs"][0]["seal_jobs_submitted"]
    assert len(submitted) == 1, first
    scheduler.wait("slurm", submitted[0]["id"], "COMPLETED")
    # Expire the observation cache so the seal job's terminal status is observed.
    with Store(store_path) as store:
        store.connection.execute("UPDATE site_observations SET last_good_at = '2000-01-01T00:00:00.000000Z'")
    second = reconcile_sites(client, config)
    assert second["sites"]["cluster1"]["checked"], second
    assert second["sites"]["cluster1"]["runs"][0]["seal_jobs_submitted"] == []
    with Store(store_path) as store:
        assert (
            store.connection.execute("SELECT outputs_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "sealed"
        )
        events = store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    third = reconcile_sites(client, config)
    assert third["sites"]["cluster1"]["checked"], third
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == events
    assert len(scheduler.rows("slurm")) == 2


@LINUX_ONLY
def test_reconcile_recovers_shared_scratch_only_after_healthy_accounting(tmp_path, scheduler, local_site, monkeypatch):
    import socket
    from rrun.commands.reconcile import reconcile_sites

    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname().split(".", 1)[0])
    monkeypatch.setenv("RRUN_STANDIN_NODE_STATE", "DOWN")
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    monkeypatch.setattr(
        observe,
        "open_site_session",
        lambda site, config, **kw: open_site_session(
            site, config, transport=LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env), **kw
        ),
    )
    job = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "sleep 60"))).stdout.strip()
    running = scheduler.wait("slurm", job, "RUNNING")[0]
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=job)
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    scratch_root = tmp_path / "scratch"
    scratch_root.mkdir()
    with Store(store_path) as store:
        store.connection.execute(
            "UPDATE runs SET account=?, scratch_place='test' WHERE run_id=?", (pwd.getpwuid(os.getuid()).pw_name, run)
        )
        store.connection.execute("INSERT INTO run_storage_places VALUES (?, 'test', ?)", (run, str(scratch_root)))
    target = scratch_root / "rrun-target"
    target.mkdir()
    attempt = job + ".r0"
    owner = {
        "schema": 1,
        "run_id": run,
        "job": job,
        "attempt": attempt,
        "host": socket.gethostname(),
        "scratch_path": str(target),
    }
    (target / ".rrun-owner.json").write_text(json.dumps(owner))
    (target / "temporary").write_text("payload")
    (directory / "state" / ("scratch_owner." + attempt + ".json")).write_text(json.dumps(owner))
    (directory / "state" / ("attempt_started." + attempt)).write_text(str(int(running["start"])) + "\n")
    (directory / "state" / ("cleanup." + attempt)).write_text(
        json.dumps({"schema": 1, "state": "pending", "reason": "killed", "scratch_path": str(target), "evidence": {}})
    )
    (directory / "launch.json").write_text(
        json.dumps(
            {
                "run_id": run,
                "dir_run": str(directory),
                "driver": "slurm",
                "scratch_place": str(scratch_root),
                "node_scratch": None,
                "expect": [],
            }
        )
    )
    scheduler.kill_walltime(job)
    scheduler.wait("slurm", job, "TIMEOUT")
    first = reconcile_sites(client, config)
    assert first["sites"]["cluster1"]["checked"], first
    assert first["sites"]["cluster1"]["runs"][0]["scratch"][0]["state"] == "pending"
    assert target.is_dir()
    monkeypatch.setenv("RRUN_STANDIN_NODE_STATE", "IDLE")
    second = reconcile_sites(client, config)
    assert second["sites"]["cluster1"]["checked"], second
    assert second["sites"]["cluster1"]["runs"][0]["scratch"][0]["state"] == "removed", second
    assert not target.exists()
    with Store(store_path) as store:
        assert (
            store.connection.execute("SELECT state FROM clean_targets WHERE run_id=?", (run,)).fetchone()[0]
            == "removed"
        )
        events = store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    assert reconcile_sites(client, config)["sites"]["cluster1"]["checked"]
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == events


@LINUX_ONLY
def test_reconcile_node_scratch_through_pinned_standin_job(tmp_path, scheduler, local_site, monkeypatch):
    import socket
    from rrun.commands.reconcile import reconcile_sites
    from rrun.endpoint import launcher

    node = socket.gethostname().split(".", 1)[0]
    monkeypatch.setenv("RRUN_STANDIN_NODE", node)
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    monkeypatch.setattr(
        observe,
        "open_site_session",
        lambda site, config, **kw: open_site_session(
            site, config, transport=LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env), **kw
        ),
    )
    job = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "sleep 60"))).stdout.strip()
    running = scheduler.wait("slurm", job, "RUNNING")[0]
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=job)
        store.connection.execute("UPDATE runs SET account=? WHERE run_id=?", (pwd.getpwuid(os.getuid()).pw_name, run))
    for name in ("output", "logs"):
        (directory / name).mkdir()
    scratch_root = tmp_path / "node-scratch"
    scratch_root.mkdir()
    target = scratch_root / "rrun-target"
    target.mkdir()
    attempt = job + ".r0"
    owner = {
        "schema": 1,
        "run_id": run,
        "job": job,
        "attempt": attempt,
        "host": socket.gethostname(),
        "scratch_path": str(target),
    }
    (target / ".rrun-owner.json").write_text(json.dumps(owner))
    (target / "temporary").write_text("payload")
    (directory / "state" / ("scratch_owner." + attempt + ".json")).write_text(json.dumps(owner))
    (directory / "state" / ("attempt_started." + attempt)).write_text(str(int(running["start"])) + "\n")
    (directory / "state" / ("cleanup." + attempt)).write_text(
        json.dumps({"schema": 1, "state": "pending", "reason": "killed", "scratch_path": str(target), "evidence": {}})
    )
    (directory / "launcher.py").write_text(Path(launcher.__file__).read_text())
    (directory / "launch.json").write_text(
        json.dumps(
            {
                "run_id": run,
                "dir_run": str(directory),
                "driver": "slurm",
                "scratch_place": None,
                "node_scratch": str(scratch_root),
                "expect": [],
            }
        )
    )
    running_result = reconcile_sites(client, config)
    assert running_result["sites"]["cluster1"]["runs"][0]["scratch"][0]["state"] == "pending"
    assert target.is_dir() and len(scheduler.rows("slurm")) == 1
    scheduler.kill_walltime(job)
    scheduler.wait("slurm", job, "TIMEOUT")
    monkeypatch.setenv("RRUN_STANDIN_NODE_STATE", "DOWN")
    unhealthy = reconcile_sites(client, config)
    assert unhealthy["sites"]["cluster1"]["runs"][0]["scratch"][0]["state"] == "pending"
    assert target.is_dir() and len(scheduler.rows("slurm")) == 1
    monkeypatch.setenv("RRUN_STANDIN_NODE_STATE", "IDLE")
    first = reconcile_sites(client, config)
    assert first["sites"]["cluster1"]["checked"], first
    recovery = first["sites"]["cluster1"]["runs"][0]["scratch"][0]
    assert recovery["state"] == "pending" and recovery.get("id"), recovery
    rows = scheduler.wait("slurm", recovery["id"], "COMPLETED")
    assert "--nodelist=" + node in rows[0]["submit_args"]
    assert not target.exists()
    second = reconcile_sites(client, config)
    assert second["sites"]["cluster1"]["checked"], second
    assert second["sites"]["cluster1"]["runs"][0]["scratch"][0]["state"] == "removed"
    with Store(store_path) as store:
        assert store.connection.execute(
            "SELECT target_kind, state FROM clean_targets WHERE run_id=?", (run,)
        ).fetchone()[:] == ("node_local_scratch", "removed")
    assert len(scheduler.rows("slurm")) == 2


def test_reconcile_recovers_lost_seal_submission_reply(tmp_path, scheduler, local_site, monkeypatch):
    from rrun.commands.reconcile import reconcile_sites
    from rrun.endpoint import seal as seal_module, manifest as manifest_module

    monkeypatch.setenv("RRUN_STANDIN_USER", pwd.getpwuid(os.getuid()).pw_name)
    site_path = local_site / "cluster1.toml"
    site_path.write_text(site_path.read_text().replace("inline_max_files = 2000", "inline_max_files = 0"))
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    dropped = []
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)

    class DropReply:
        def __init__(self, inner):
            self.inner = inner
            self.hello = inner.hello

        def __enter__(self):
            self.inner.__enter__()
            return self

        def __exit__(self, *args):
            return self.inner.__exit__(*args)

        def request(self, name, *args, **kwargs):
            answer = self.inner.request(name, *args, **kwargs)
            if name == "submit_seal" and not dropped:
                dropped.append(answer["id"])
                raise OSError("simulated lost seal reply")
            return answer

    monkeypatch.setattr(
        observe,
        "open_site_session",
        lambda site, config, **kw: DropReply(open_site_session(site, config, transport=local, **kw)),
    )
    payload = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "exit 0"))).stdout.strip()
    scheduler.wait("slurm", payload, "COMPLETED")
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=payload)
    for name in ("output", "logs"):
        (directory / name).mkdir()
    (directory / "output" / "result").write_text("done")
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    (directory / "seal.py").write_text(Path(seal_module.__file__).read_text())
    (directory / "manifest.py").write_text(Path(manifest_module.__file__).read_text())
    first = reconcile_sites(client, config)
    assert not first["sites"]["cluster1"]["checked"] and len(dropped) == 1, first
    scheduler.wait("slurm", dropped[0], "COMPLETED")
    # Simulate a crash after scheduler acceptance but before the durable ID receipt.
    (directory / "state" / "reconcile.rrun-seal-1.id").unlink()
    second = reconcile_sites(client, config)
    assert second["sites"]["cluster1"]["checked"], second
    with Store(store_path) as store:
        assert (
            store.connection.execute("SELECT outputs_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "sealed"
        )
        assert (
            store.connection.execute("SELECT COUNT(*) FROM jobs WHERE run_id=? AND role='seal'", (run,)).fetchone()[0]
            == 1
        )
    assert len(scheduler.rows("slurm")) == 2


def test_wait_finds_old_bare_job_with_large_accounting_history(tmp_path, scheduler, local_site, monkeypatch):
    job = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "exit 2"))).stdout.strip()
    [row] = scheduler.wait("slurm", job, "FAILED")
    old = int((datetime.now(timezone.utc) - timedelta(days=3)).timestamp())
    job_file = next((scheduler.state / "slurm").glob(f"job-{job}-*.json"))
    job_file.write_text(json.dumps({**row, "submit": old - 60, "start": old - 60, "end": old}))
    scheduler.slurm_history(35739, old)
    # Model a transport that drops a broad accounting reply without generating a 64 MiB fixture.
    monkeypatch.setattr(framing, "MAX_FRAME", 1024 * 1024)

    config = load_ledger_config()
    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    identifier = "cluster1:" + job
    result = wait._poll(client, config, {"items": [identifier]}, 10)
    assert result == [
        {"id": identifier, "state": "failed", "verdict": "failed", "basis": "scheduler alone", "reachable": True}
    ]


def test_mixed_wait_uses_one_site_session(tmp_path, scheduler, local_site, monkeypatch):
    config = load_ledger_config()
    store_path = tmp_path / "store"
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    opened = []

    def session(site, config, **kw):
        opened.append(1)
        return open_site_session(site, config, transport=local, **kw)

    monkeypatch.setattr(observe, "open_site_session", session)
    payload = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "exit 0"))).stdout.strip()
    scheduler.wait("slurm", payload, "COMPLETED")
    bare = scheduler.command("sbatch", "--parsable", str(script(tmp_path, "exit 0"))).stdout.strip()
    [row] = scheduler.wait("slurm", bare, "COMPLETED")
    old = int((datetime.now(timezone.utc) - timedelta(days=3)).timestamp())
    job_file = next((scheduler.state / "slurm").glob(f"job-{bare}-*.json"))
    job_file.write_text(json.dumps({**row, "submit": old - 60, "start": old - 60, "end": old}))
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "runs", job_id=payload)
    for name in ("output", "logs"):
        (directory / name).mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    result = wait._poll(client, config, {"items": [run, "cluster1:" + bare]}, 10)
    assert [item["verdict"] for item in result] == ["done", "done"], result
    assert len(opened) == 1
    with Store(store_path) as store:
        [cached] = store.connection.execute("SELECT last_good_answer_json FROM site_observations").fetchone()
    assert {row["job_id"] for row in json.loads(cached)["executions"]} == {payload}
