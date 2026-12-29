# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Missing seal supply remains single-shot across lost replies."""

import json
from types import SimpleNamespace

import pytest

from observe.support_runs import seed
from rrun.endpoint import reconcile, submit
from rrun.store import Store
from seal.test_store import request


def tree(root):
    for name in ("state", "logs", "output"):
        (root / name).mkdir(parents=True, exist_ok=True)
    (root / "launch.json").write_text(json.dumps({"expect": []}))


def test_inline_limit_and_retry(tmp_path):
    tree(tmp_path)
    (tmp_path / "output" / "one").write_text("one")
    args = {"run_directory": str(tmp_path), "inline_max_files": 0}
    assert reconcile.direct_seal(args, None)["status"] == "too_large"
    args["inline_max_files"] = 1
    assert reconcile.direct_seal(args, None)["status"] == "sealed"
    assert reconcile.direct_seal(args, None)["status"] == "existing"
    assert len(list((tmp_path / "state").glob("seal.*.json"))) == 1


def seal_args(root):
    name = "rrun-seal-1"
    return {
        "run_dir": str(root),
        "run_id": "example/run",
        "driver": "slurm",
        "job": {
            "name": name,
            "argv": ["sbatch", str(root / "state" / ("reconcile." + name + ".sh"))],
            "after": {},
            "array": False,
            "user": "alice",
            "since": "2026-01-01",
            "direct_job_id": None,
            "allocation": {},
        },
        "script": "#!/bin/sh\nexit 0\n",
        "commands": {},
    }


def test_started_marker_finds_job_without_second_submission(tmp_path, monkeypatch):
    tree(tmp_path)
    calls = []
    monkeypatch.setattr(submit, "_run", lambda cmd, **_: calls.append(cmd) or (0, "17\n", ""))
    monkeypatch.setattr(submit, "_allocation", lambda *args: {})
    monkeypatch.setattr(submit, "_find", lambda *args: ("17", None))
    args = seal_args(tmp_path)

    def crash(_):
        raise RuntimeError("lost reply")

    with pytest.raises(RuntimeError):
        submit.submit_seal(args, SimpleNamespace(checkpoint=crash))
    result = submit.submit_seal(args, SimpleNamespace(checkpoint=lambda _: None))
    assert result["id"] == "17" and len(calls) == 1
    assert submit.submit_seal(args, SimpleNamespace(checkpoint=lambda _: None))["id"] == "17"
    assert len(calls) == 1
    assert (
        reconcile.direct_seal({"run_directory": str(tmp_path), "inline_max_files": 10}, None)["status"] == "job_started"
    )


def test_unknown_marker_never_resubmits(tmp_path, monkeypatch):
    tree(tmp_path)
    args = seal_args(tmp_path)
    monkeypatch.setattr(submit, "_run", lambda cmd, **_: (1, "", "lost"))
    monkeypatch.setattr(submit, "_find", lambda *args: (None, "not found"))
    ctx = SimpleNamespace(checkpoint=lambda _: None)
    assert submit.submit_seal(args, ctx)["status"] == "unknown"
    monkeypatch.setattr(submit, "_run", lambda cmd, **_: pytest.fail("must not submit again"))
    assert submit.submit_seal(args, ctx)["status"] == "unknown"


def test_job_registration_requires_terminal_payload_and_lease(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "owner"}))["ok"]
        args = {
            "run_id": run,
            "holder": "owner",
            "name": "rrun-seal-1",
            "id": "17",
            "visible_id": run + ":rrun-seal-1",
            "resources": {},
            "allocation": {},
        }
        assert store.serve(request("reconcile.seal_job", args))["error"]["code"] == "seal_jobs_active"
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id = ?", (run,))
        assert (
            store.serve(request("reconcile.seal_job", dict(args, holder="other")))["error"]["code"]
            == "reconcile_lock_lost"
        )
        assert store.serve(request("reconcile.seal_job", args))["result"]["created"]
        events = store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        assert not store.serve(request("reconcile.seal_job", args))["result"]["created"]
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == events
        assert not store.serve(request("reconcile.seal_job", dict(args, name="rrun-seal-2", id="18")))["ok"]


def test_supply_job_then_keep_pending(tmp_path, monkeypatch):
    from rrun.client.client import Client
    from rrun.client.transport import InProcessTransport
    from rrun.commands.reconcile import supply_missing_seal
    from rrun.drivers.slurm import SlurmDriver

    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, directory = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome='succeeded' WHERE run_id=?", (run,))
    tree(directory)
    (directory / "output" / "file").write_text("one")
    calls = []
    monkeypatch.setattr(submit, "_run", lambda command, **_: calls.append(command) or (0, "17\n", ""))
    monkeypatch.setattr(submit, "_allocation", lambda *args: {"cpus": 1})
    ctx = SimpleNamespace(checkpoint=lambda _: None)

    class Session:
        def request(self, name, args, timeout):
            if name == "resolve_program":
                return {"python": "/usr/bin/python3"}
            if name == "submit_seal":
                return submit.submit_seal(args, ctx)
            return reconcile.OPS[name](args, ctx)

    site = SimpleNamespace(
        site={"user": "alice"}, ssh={"python": "python3"}, tables={"seal": {"inline_max_files": 0, "job": {"cpus": 1}}}
    )
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    assert client.lease("observe.lock", {"site": "cluster1", "holder": "owner"})["ok"]
    resolved = client.query("run.resolve", {"handle": run, "project_id": None})["result"]
    answer = supply_missing_seal(client, Session(), resolved, site, SlurmDriver("cluster1"), "owner", 10)
    assert answer["status"] == "submitted" and answer["id"] == "17"
    resolved = client.query("run.resolve", {"handle": run, "project_id": None})["result"]
    assert (
        supply_missing_seal(client, Session(), resolved, site, SlurmDriver("cluster1"), "owner", 10)["status"]
        == "seal_pending"
    )
    assert len(calls) == 1


def test_unknown_payload_blocks_recovery_seal_job(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "owner"}))["ok"]
        store.connection.execute("UPDATE jobs SET outcome='failed' WHERE run_id=?", (run,))
        store.connection.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome) VALUES (?, 'other', 1, 'payload', 'unknown')",
            (run,),
        )
        args = {
            "run_id": run,
            "holder": "owner",
            "name": "rrun-seal-1",
            "id": "17",
            "visible_id": run + ":rrun-seal-1",
            "resources": {},
            "allocation": {},
        }
        reply = store.serve(request("reconcile.seal_job", args))
        assert reply["error"]["code"] == "seal_jobs_active"
