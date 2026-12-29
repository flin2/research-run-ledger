# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Site reconciliation and command outcomes."""

from contextlib import nullcontext
from types import SimpleNamespace
import json
import os
import shutil
import sys

import pytest

from observe.support_runs import seed
from support.sites import write_site
from rrun.cli import main
from rrun.client.client import Client
from rrun.client.machine import host_identity
from rrun.client.transport import InProcessTransport
from rrun.commands import admin, inspect, observe, reconcile, wait
from rrun.common.transport import LocalProcessTransport
from rrun.endpoint import reconcile as endpoint
from rrun.store import Store
from submit.test_integration import prepared  # noqa: F401


@pytest.mark.parametrize("command", ["reconcile", "wait", "cancel", "usage"])
def test_commands_with_slurm_accounting_without_restarts(tmp_path, monkeypatch, capsys, scheduler, command):
    scheduler.slurm_without_restarts()
    root = tmp_path / "site"
    write_site(
        os.environ,
        "cluster1",
        alias="standin",
        tables={"scheduler": {"driver": "slurm"}, "storage": {"root": str(root)}},
    )
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)
    monkeypatch.setattr("rrun.common.transport.transport_for_site", lambda *args: local)
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/sh\n" + ("sleep 60\n" if command == "cancel" else "exit 0\n"))
    job = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "RUNNING" if command == "cancel" else "COMPLETED")
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, directory = seed(store, root, job_id=job)
        store.connection.execute("UPDATE actors SET host = ? WHERE user = 'test'", (host_identity(),))
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script", "user": "test"})
    for module in (admin, inspect, wait):
        monkeypatch.setattr(module, "build_client", lambda *args: client)

    arguments = {
        "reconcile": ["--site", "cluster1"],
        "wait": [run, "--deadline", "10s", "--poll", "0.1"],
        "cancel": [run, "--reason", "test cancellation"],
        "usage": [run],
    }
    status = main(["--json", command, *arguments[command]])
    reply = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert status == 0, reply
    result = reply["result"]
    if command == "reconcile":
        site = result["sites"]["cluster1"]
        assert site["checked"] and site["runs"][0]["direct_seals"][0]["seal_number"] == 1
    elif command == "wait":
        assert result["verdict"] == "done"
    elif command == "cancel":
        assert result["cancelled"][0]["outcome"] == "cancelled"
    else:
        assert result["items"][0]["cpu_time"] == "00:00:00"


def test_site_direct_seal_and_second_reconcile(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id = ?", (run,))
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

    opened = []

    def open_session(*args, **kwargs):
        opened.append(1)
        return nullcontext(Session())

    monkeypatch.setattr(observe, "open_site_session", open_session)
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    first = reconcile.reconcile_sites(client, None)
    assert first["sites"]["cluster1"]["checked"], first
    assert len(first["sites"]["cluster1"]["runs"][0]["seals_recorded"]) == 1
    with Store(store_path) as store:
        events = store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    second = reconcile.reconcile_sites(client, None)
    assert second["sites"]["cluster1"]["checked"], second
    assert second["sites"]["cluster1"]["runs"][0]["seals_recorded"] == []
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == events
    assert len(opened) == 2


def test_run_whose_folder_was_removed_does_not_stop_the_others(prepared, capsys):  # noqa: F811
    _, scheduler, base = prepared
    runs = {}
    for _ in range(2):
        assert main(["submit", "submit.toml", "--json"]) == 0
        submitted = json.loads(capsys.readouterr().out)["result"]
        scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
        runs[submitted["run_id"]] = submitted["run_directory"]
    missing, other = sorted(runs)
    shutil.rmtree(runs[missing])
    for recorded in (1, 0):
        assert main(["reconcile", "--site", "test", "--json"]) == 6
        site = json.loads(capsys.readouterr().out)["result"]["sites"]["test"]
        assert not site["checked"] and f"run {missing}: " in site["reason"] and other not in site["reason"]
        rows = {row["run_id"]: row for row in site["runs"]}
        assert rows.keys() == runs.keys() and rows[missing]["error"] in site["reason"]
        assert "error" not in rows[other] and len(rows[other]["seals_recorded"]) == recorded
    with Store(base / "store") as store:
        facts = dict(store.connection.execute("SELECT run_id, outputs_state FROM runs").fetchall())
    assert facts == {missing: "open", other: "sealed"}


def test_unreachable_site_is_incomplete(tmp_path, monkeypatch, capsys):
    from rrun.cli import main
    from rrun.commands import admin
    from rrun.sites import config as config_module

    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    monkeypatch.setattr(admin, "build_client", lambda *args: client)
    monkeypatch.setattr(config_module, "load_ledger_config", lambda: None)

    def inaccessible(*args, **kwargs):
        raise OSError("unreachable test site")

    monkeypatch.setattr("rrun.sites.tables.load_site_file", inaccessible)
    assert main(["reconcile", "--site", "cluster1", "--json"]) == 6
    assert "unreachable test site" in capsys.readouterr().out


def test_inspection_precedes_observation_writes_and_lost_lease_stops_recovery(tmp_path, monkeypatch):
    from rrun.store.schema import format_time

    store_path = tmp_path / "store"
    with Store(store_path) as store:
        _, directory = seed(store, tmp_path / "site")
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    order = []
    site = SimpleNamespace(site={"user": "alice"}, tables={"scheduler": {"driver": "slurm"}, "capabilities": {}})
    monkeypatch.setattr("rrun.sites.tables.load_site_file", lambda *args, **kwargs: site)

    class Session:
        def request(self, name, args, timeout):
            assert name == "reconcile_inspect"
            order.append("inspect")
            return endpoint.inspect_state(args, None)

    monkeypatch.setattr(observe, "open_site_session", lambda *args, **kwargs: nullcontext(Session()))

    def observation(client, config, site, requested, bare, now, timeout, *, holder, session):
        assert order == ["inspect"]
        with Store(store_path) as store:
            store.connection.execute("UPDATE locks SET lease_ends_at = ? WHERE holder = ?", (format_time(), holder))
        return {"status": "failed", "reason": "lease expired"}

    monkeypatch.setattr(observe, "_run_site", observation)
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    result = reconcile.reconcile_sites(client, None)
    assert not result["sites"]["cluster1"]["checked"]
    assert "lease expired" in result["sites"]["cluster1"]["reason"]
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0


def test_unknown_kind_of_scratch_records_no_target(monkeypatch):
    receipt = {"schema": 1, "state": "removed", "scratch_path": "/local/proj/rrun-1", "reason": "gone"}
    written = []
    client = SimpleNamespace(write=lambda op, args: written.append(args["kind"]) or {"ok": True, "result": None})
    run = {"run": {"run_id": "proj/run", "account": "alice"}}
    # launch.json cannot be read the first time, as after a stale file handle.
    for node_local, expected in ((None, []), (True, ["node_local_scratch"])):
        inspected = {"cleanup": [{"attempt": "1.r0", "receipt": receipt}], "node_local": node_local}
        row = {"scratch": []}
        reconcile._recover_targets(client, None, run, inspected, None, SimpleNamespace(name="slurm"), "holder", 10, row)
        assert row["scratch"][0]["state"] == "removed" and written == expected


def test_reopened_run_supplies_new_receipt(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id=?", (run,))
    (directory / "output").mkdir()
    (directory / "logs").mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    site = SimpleNamespace(
        site={"user": "alice"},
        tables={"scheduler": {"driver": "slurm"}, "capabilities": {}, "seal": {"inline_max_files": 10, "job": {}}},
    )
    monkeypatch.setattr("rrun.sites.tables.load_site_file", lambda *args, **kwargs: site)
    monkeypatch.setattr(observe, "_run_site", lambda *args, **kwargs: {"status": "idle"})

    class Session:
        def request(self, name, args, timeout):
            return endpoint.OPS[name](args, None)

    monkeypatch.setattr(observe, "open_site_session", lambda *args, **kwargs: nullcontext(Session()))
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    assert reconcile.reconcile_sites(client, None)["sites"]["cluster1"]["checked"]
    with Store(store_path) as store:
        store.connection.execute(
            "UPDATE runs SET outputs_state='open', current_seal_number=NULL, current_seal_digest=NULL, "
            "expectations_state=NULL, retrieval_state='none', retrieval_seal_number=NULL, "
            "retrieval_seal_digest=NULL WHERE run_id=?",
            (run,),
        )
    (directory / "output" / "new-result").write_text("changed")
    result = reconcile.reconcile_sites(client, None)
    assert result["sites"]["cluster1"]["checked"], result
    assert result["sites"]["cluster1"]["runs"][0]["seals_recorded"][0]["seal_number"] == 2


def test_changed_frozen_identity_is_refused_before_observation(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, _ = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE runs SET account='original-user' WHERE run_id=?", (run,))
    site = SimpleNamespace(
        site={"user": "different-user"}, tables={"scheduler": {"driver": "slurm"}, "capabilities": {}}
    )
    monkeypatch.setattr("rrun.sites.tables.load_site_file", lambda *args, **kwargs: site)
    monkeypatch.setattr(
        observe,
        "open_site_session",
        lambda *args, **kwargs: nullcontext(SimpleNamespace(hello={"user": "different-user", "host": "host"})),
    )
    monkeypatch.setattr(
        observe, "_run_site", lambda *args, **kwargs: pytest.fail("must not observe a different account")
    )
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    result = reconcile.reconcile_sites(client, None)
    assert not result["sites"]["cluster1"]["checked"]
    assert "frozen run account" in result["sites"]["cluster1"]["reason"]


def test_unknown_started_seal_is_reported_without_resubmission(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome='succeeded' WHERE run_id=?", (run,))
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    name = "rrun-seal-1"
    intent = {"run_id": run, "driver": "slurm", "job": {"name": name}, "script": "script"}
    (directory / "state" / ("reconcile." + name + ".intent")).write_text(json.dumps(intent))
    (directory / "state" / ("reconcile." + name + ".started")).write_text("started\n")
    site = SimpleNamespace(site={"user": "alice"}, tables={"scheduler": {"driver": "slurm"}, "capabilities": {}})
    monkeypatch.setattr("rrun.sites.tables.load_site_file", lambda *args, **kwargs: site)
    monkeypatch.setattr(observe, "_run_site", lambda *args, **kwargs: {"status": "idle"})
    called = []

    class Session:
        def request(self, operation, args, timeout):
            called.append(operation)
            if operation == "reconcile_inspect":
                return endpoint.inspect_state(args, None)
            if operation == "reconcile_find_seal":
                return {"status": "unknown", "reason": "identifier not found"}
            pytest.fail("unexpected attempt to seal or submit")

    monkeypatch.setattr(observe, "open_site_session", lambda *args, **kwargs: nullcontext(Session()))
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    result = reconcile.reconcile_sites(client, None)
    site_result = result["sites"]["cluster1"]
    assert site_result["checked"] and site_result["runs"][0]["seal_pending"]["status"] == "seal_unknown"
    assert called == ["reconcile_inspect", "reconcile_find_seal"]
