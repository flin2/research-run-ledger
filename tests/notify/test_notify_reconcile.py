# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""A verdict is delivered once when two clients reconcile it."""

from contextlib import nullcontext
from datetime import datetime, timezone
import json
import sys
from types import SimpleNamespace

from gate.test_r2_loop import call, site
from observe.support_runs import seed
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands import observe, reconcile
from rrun.drivers.base import Accounting, Execution, Observation
from rrun.endpoint import reconcile as endpoint
from rrun.model.evidence import JobEvidence
from rrun.store import Store
from support.sites import write_config


def test_two_clients_reconcile_one_delivery(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome='succeeded' WHERE run_id=?", (run,))
        store.connection.execute("UPDATE runs SET jobs_state='succeeded' WHERE run_id=?", (run,))
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    site = SimpleNamespace(
        site={"user": "alice", "python": "python3"},
        tables={"scheduler": {"driver": "slurm"}, "capabilities": {}, "seal": {"inline_max_files": 10, "job": {}}},
    )
    monkeypatch.setattr("rrun.sites.tables.load_site_file", lambda *args, **kwargs: site)
    monkeypatch.setattr(observe, "_run_site", lambda *args, **kwargs: {"status": "idle"})

    class Session:
        def request(self, name, args, timeout):
            return endpoint.OPS[name](args, None)

    monkeypatch.setattr(observe, "open_site_session", lambda *args, **kwargs: nullcontext(Session()))
    path = tmp_path / "events.jsonl"
    program = "import sys; open(sys.argv[1], 'a').write(sys.stdin.read()+'\\n')"
    config = SimpleNamespace(values={"notify": {"run": {"finished": [sys.executable, "-c", program, str(path)]}}})
    clients = [Client(tmp_path / name, InProcessTransport(store_path), {"kind": "script"}) for name in ("one", "two")]
    for client in clients:
        result = reconcile.reconcile_sites(client, config)
        assert result["sites"]["cluster1"]["checked"], result
        assert not result["notifications"]
    lines = path.read_text().splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["hook_event"] == "run.finished" and payload["kind"] == "run.headline"
    assert payload["old"] == "sealing" and payload["new"] == "succeeded"
    with Store(store_path) as store:
        assert (
            store.connection.execute(
                "SELECT COUNT(*) FROM notification_deliveries WHERE delivered_at IS NOT NULL"
            ).fetchone()[0]
            == 1
        )


def test_checkpoint_leaves_event_and_then_delivers_once(tmp_path):
    import os

    from rrun.common.checkpoints import install_test_hook
    from rrun.notify import deliver
    from test_notify_store import failed_verdict

    store_path = tmp_path / "store"
    with Store(store_path) as store:
        failed_verdict(store, tmp_path / "site")
    target = tmp_path / "notification"
    program = "import sys; open(sys.argv[1], 'a').write(sys.stdin.read()+'\\n')"
    config = SimpleNamespace(values={"notify": {"run": {"failed": [sys.executable, "-c", program, str(target)]}}})
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    pid = os.fork()
    if pid == 0:
        install_test_hook({"RRUN_TEST": "checkpoint=notify.saved"})
        deliver(client, config)
        os._exit(99)
    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 86
    assert not target.exists()
    with Store(store_path) as store:
        assert (
            store.connection.execute("SELECT new_value FROM events WHERE kind='run.headline'").fetchone()[0] == "failed"
        )
        assert store.connection.execute("SELECT COUNT(*) FROM notification_deliveries").fetchone()[0] == 0
    assert not deliver(client, config)
    assert not deliver(client, config)
    assert len(target.read_text().splitlines()) == 1


def test_observation_attempts_hooks_once_after_releasing_lease(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        seed(store, tmp_path / "site")
    now = datetime.now(timezone.utc)
    execution = Execution(JobEvidence(scheduler_state="FAILED", exit_receipt=1), "failed")
    observed = Observation("cluster1", "slurm", now, True, {("37", None, 0): execution}, Accounting("available"))
    driver = SimpleNamespace(endpoint_modules=[], observe=lambda *args, **kwargs: observed)
    site = SimpleNamespace(site={"user": "alice"}, tables={"scheduler": {"driver": "slurm"}, "capabilities": {}})
    monkeypatch.setattr(observe, "load_site_file", lambda *args, **kwargs: site)
    monkeypatch.setattr(observe, "load_driver", lambda name: lambda *args, **kwargs: driver)
    monkeypatch.setattr(observe, "open_site_session", lambda *args, **kwargs: nullcontext())
    calls = []
    failure = {"error": "hook failed"}

    def deliver(client, config):
        with Store(store_path) as store:
            calls.append(store.connection.execute("SELECT holder FROM locks").fetchall())
        return [failure]

    monkeypatch.setattr("rrun.notify.deliver", deliver)
    config = SimpleNamespace(values={"observe": {"unknown_poll_days": 7}})
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    result = observe.observe_sites(client, config, ["cluster1"], now=now, timeout=10)["cluster1"]
    assert result["status"] == "observed", result
    assert result["notifications"] == [failure]
    assert calls == [[]]


def test_bare_job_delivers_saved_verdict(tmp_path, scheduler, tool_env, capsys):
    from test_notify_store import failed_verdict

    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run = failed_verdict(store, tmp_path / "site")
    site(tool_env, tmp_path, "slurm")
    target = tmp_path / "notified"
    program = "import sys; open(sys.argv[1], 'w').write(sys.stdin.read())"
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={
            "store": {"home": "local", "path": str(store_path)},
            "notify": {"run": {"failed": [sys.executable, "-c", program, str(target)]}},
        },
    )
    script = tmp_path / "bare.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    assert call(capsys, 0, "job", "test:" + job)["result"]["jobs"][0]["job_id"] == job
    payload = json.loads(target.read_text())
    assert (payload["run_id"], payload["hook_event"]) == (run, "run.failed")
