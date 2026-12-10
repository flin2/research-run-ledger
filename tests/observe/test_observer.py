# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the observer against a local stand-in scheduler."""

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import pwd
import sys

import pytest

from rrun.client.client import Client
from rrun.client.transport import InProcessTransport, Unreachable
from rrun.codes import LedgerError
from rrun.commands import observe
from rrun.common.session import open_site_session
from rrun.common.transport import LocalProcessTransport
from rrun.sites.config import load_ledger_config
from rrun.store import Store
from rrun.store.schema import format_time
from support_runs import seed


@pytest.fixture
def setup(tmp_path, scheduler, monkeypatch):
    site_dir = tmp_path / "config" / "rrun" / "sites"
    site_dir.mkdir(parents=True)
    user = pwd.getpwuid(os.getuid()).pw_name
    text = (
        Path("tests/fixtures/sites/cluster1.toml")
        .read_text()
        .replace('user = "alice"', f'user = "{user}"')
        .replace('hostnames = ["login*.cluster1.example.edu"]', 'hostnames = ["*"]')
    )
    (site_dir / "cluster1.toml").write_text(text)
    config = load_ledger_config({"XDG_CONFIG_HOME": str(tmp_path / "config"), "HOME": str(tmp_path)})
    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)

    def session(site, config, **kwargs):
        return open_site_session(site, config, transport=local, **kwargs)

    monkeypatch.setattr(observe, "open_site_session", session)
    return config, client, store_path


def test_standin_reuse_success_and_failure(tmp_path, scheduler, monkeypatch, setup):
    config, client, store_path = setup
    release = tmp_path / "release"
    script = tmp_path / "job.sh"
    script.write_text(f"#!/bin/sh\nwhile [ ! -f '{release}' ]; do sleep 0.1; done\nexit 0\n")
    script.chmod(0o755)
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "RUNNING")
    with Store(store_path) as store:
        seed(store, tmp_path / "runs", job_id=job)
    now = datetime.now(timezone.utc)
    first = observe.observe_sites(client, config, ["cluster1"], now=now, timeout=10)["cluster1"]
    assert first["status"] == "observed", first
    assert first["jobs"][0]["outcome"] == "running"

    def unavailable(*args, **kwargs):
        raise OSError("connection lost")

    monkeypatch.setattr(observe, "open_site_session", unavailable)
    second = observe.observe_sites(client, config, ["cluster1"], now=now + timedelta(seconds=1), timeout=10)["cluster1"]
    assert second["status"] == "reused"
    failure = observe.observe_sites(client, config, ["cluster1"], now=now + timedelta(seconds=61), timeout=10)[
        "cluster1"
    ]
    assert failure["status"] == "failed"
    with Store(store_path) as store:
        assert store.connection.execute("SELECT jobs_state FROM runs").fetchone()[0] == "running"
        assert (
            store.connection.execute("SELECT last_failed_message FROM site_observations").fetchone()[0]
            == "connection lost"
        )
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 3
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    release.touch()
    scheduler.wait("slurm", job, "COMPLETED")
    done = observe.observe_sites(client, config, ["cluster1"], now=now + timedelta(seconds=62), timeout=10)["cluster1"]
    assert done["status"] == "observed", done
    assert done["jobs"][0]["outcome"] == "succeeded"
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 6


def test_stuck_not_polled_and_bare_has_no_store_write(tmp_path, scheduler, monkeypatch, setup):
    config, client, store_path = setup
    with Store(store_path) as store:
        seed(store, tmp_path / "runs")
        old = format_time(datetime.now(timezone.utc) - timedelta(days=15))
        store.connection.execute("UPDATE jobs SET outcome='unknown', first_unknown_at=?", (old,))
        before = store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
    now = datetime.now(timezone.utc)
    result = observe.observe_sites(client, config, ["cluster1"], now=now, timeout=10)["cluster1"]
    assert result["status"] == "idle" and result["stuck"][0]["stuck"]
    result = observe.observe_sites(client, config, ["cluster1:37"], now=now, timeout=10)["cluster1"]
    assert result["status"] == "observed" and result["bare"] == {"37": []}
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == before
        assert store.connection.execute("SELECT COUNT(*) FROM locks").fetchone()[0] == 0


def test_unreachable_lease_is_not_spooled(tmp_path):
    class Offline:
        def send(self, request):
            raise Unreachable("offline")

    client = Client(tmp_path / "client", Offline(), {"kind": "script"})
    with pytest.raises(LedgerError) as error:
        client.lease("observe.lock", {"site": "cluster1", "holder": "one"})
    assert error.value.code == "store_unreachable"
    assert not list(client.spool.dir.glob("*.json"))
    assert not list(client.journal.dir.glob("*.json"))


def test_two_observers_one_lease(tmp_path, scheduler, monkeypatch, setup):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    config, first_client, store_path = setup
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nsleep 10\n")
    script.chmod(0o755)
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "RUNNING")
    with Store(store_path) as store:
        seed(store, tmp_path / "runs", job_id=job)
    second_client = Client(tmp_path / "second-client", InProcessTransport(store_path), {"kind": "script"})
    entered, release = Event(), Event()
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)

    def delayed(site, config, **kwargs):
        entered.set()
        assert release.wait(10)
        return open_site_session(site, config, transport=local, **kwargs)

    monkeypatch.setattr(observe, "open_site_session", delayed)
    now = datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(observe.observe_sites, first_client, config, ["cluster1"], now=now, timeout=10)
        assert entered.wait(10)
        second = observe.observe_sites(second_client, config, ["cluster1"], now=now, timeout=10)["cluster1"]
        release.set()
        first = future.result()["cluster1"]
    assert first["status"] == "observed", first
    assert second["status"] == "busy" and "already in progress" in second["reason"]
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 3


def test_bare_job_has_execution_evidence_without_store_write(tmp_path, scheduler, setup):
    config, client, store_path = setup
    script = tmp_path / "bare.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    script.chmod(0o755)
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    result = observe.observe_sites(client, config, ["cluster1:" + job], now=datetime.now(timezone.utc), timeout=10)[
        "cluster1"
    ]
    assert result["status"] == "observed", result
    assert result["bare"][job][0]["state"] == "succeeded"
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0
        assert store.connection.execute("SELECT COUNT(*) FROM locks").fetchone()[0] == 0


def test_purged_torque_job_survives_on_receipt(tmp_path, scheduler, monkeypatch, setup):
    config, client, store_path = setup
    path = tmp_path / "config" / "rrun" / "sites" / "cluster1.toml"
    path.write_text(path.read_text().replace('driver = "slurm"', 'driver = "torque"'))
    scheduler.purge_after("torque", 0)
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    script.chmod(0o755)
    job = scheduler.command("qsub", str(script)).stdout.strip()
    scheduler.wait("torque", job, "COMPLETED")
    with Store(store_path) as store:
        _, directory = seed(store, tmp_path / "runs", job_id=job)
    (directory / "state" / ("exit_status." + job.split(".")[0] + ".r0")).write_text("0\n")
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr(
        observe, "open_site_session", lambda site, config, **kw: open_site_session(site, config, transport=local, **kw)
    )
    result = observe.observe_sites(client, config, ["cluster1"], now=datetime.now(timezone.utc), timeout=10)["cluster1"]
    assert result["status"] == "observed", result
    assert result["jobs"][0]["outcome"] == "succeeded"
    assert result["jobs"][0]["exit_receipt"] == 0


def test_caller_owns_session_and_lease(tmp_path, scheduler, setup):
    import rrun.endpoint as endpoint
    from rrun.common.session import endpoint_modules
    from rrun.drivers.slurm import SlurmDriver
    from rrun.sites.tables import load_site_file

    config, client, store_path = setup
    script = tmp_path / "caller.sh"
    script.write_text("#!/bin/sh\nexit 0\n")
    script.chmod(0o755)
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED")
    with Store(store_path) as store:
        seed(store, tmp_path / "runs", job_id=job)
    assert client.lease("observe.lock", {"site": "cluster1", "holder": "caller"})["ok"]
    site = load_site_file("cluster1", config=config)
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    with open_site_session(
        site,
        config,
        transport=local,
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=list(SlurmDriver.endpoint_modules),
    ) as session:
        result = observe._run_site(
            client, config, "cluster1", True, [], datetime.now(timezone.utc), 10, holder="caller", session=session
        )
        assert result["status"] == "observed", result
        assert session.request("ping", timeout=10) is not None
    with Store(store_path) as store:
        assert store.connection.execute("SELECT holder FROM locks").fetchone()[0] == "caller"
