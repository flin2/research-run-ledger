# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Direct runs with several jobs get one seal, and their jobs start only on the recorded host."""

import json
from types import SimpleNamespace

from clean.test_abandoned_run import _newest, _setup
from clean.test_checkpoint_readers import _interrupted, _invoke
from observe.support_runs import seed
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands.reconcile import supply_missing_seal
from rrun.drivers.direct import DirectDriver
from rrun.endpoint import reconcile
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401


def test_direct_multiple_jobs_reconcile_supplies_one_new_seal(tmp_path):
    path = tmp_path / "store"
    with Store(path) as store:
        run, directory = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome='failed' WHERE run_id=?", (run,))
        store.connection.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome) "
            "VALUES (?, 'other', 1, 'payload', 'succeeded')",
            (run,),
        )
    for name in ("logs", "output"):
        (directory / name).mkdir()
    (directory / "launch.json").write_text(json.dumps({"expect": []}))
    (directory / "output" / "item").write_text("one")

    class Session:
        def request(self, name, args, timeout):
            return reconcile.OPS[name](args, None)

    site = SimpleNamespace(tables={"seal": {"inline_max_files": 10}})
    client = Client(tmp_path / "client", InProcessTransport(path), {"kind": "script"})
    assert client.lease("observe.lock", {"site": "cluster1", "holder": "owner"})["ok"]
    driver = DirectDriver("cluster1")
    resolved = client.query("run.resolve", {"handle": run, "project_id": None})["result"]
    first = supply_missing_seal(client, Session(), resolved, site, driver, "owner", 10)
    assert first["seal"]["seal_number"] == 1
    batch = client.write(
        "resubmit.register",
        {
            "run_id": run,
            "overrides": {},
            "seal_resources": {},
            "make_seal": False,
            "takeover": "the seeded run has another submitter",
        },
    )["result"]
    assert len(batch["jobs"]) == 1
    retry = batch["jobs"][0]["name"]
    assert client.write(
        "resubmit.record",
        {
            "run_id": run,
            "number": 1,
            "jobs": [
                {
                    "name": retry,
                    "id": "direct-aaaaaaaaaaaa",
                    "visible_id": "rrun-direct-aaaaaaaaaaaa.service",
                    "allocation": {},
                }
            ],
        },
    )["ok"]
    with Store(path) as store:
        store.connection.execute("UPDATE jobs SET outcome='succeeded' WHERE run_id=? AND job_name=?", (run, retry))
    resolved = client.query("run.resolve", {"handle": run, "project_id": None})["result"]
    second = supply_missing_seal(client, Session(), resolved, site, driver, "owner", 10)
    assert second["seal"]["seal_number"] == 2
    resolved = client.query("run.resolve", {"handle": run, "project_id": None})["result"]
    assert supply_missing_seal(client, Session(), resolved, site, driver, "owner", 10)["status"] == "already_sealed"
    with Store(path) as store:
        seals = store.connection.execute(
            "SELECT seal_number, superseded_by FROM seals WHERE run_id=? ORDER BY seal_number", (run,)
        ).fetchall()
        assert [tuple(s) for s in seals] == [(1, 2), (2, None)]


def test_direct_jobs_start_only_on_the_recorded_host(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    _setup(prepared, tool_env, monkeypatch, "direct")
    (repo / "run.sh").write_text("#!/bin/bash\nexit 1\n")
    git(repo, "commit", "-qam", "fail")
    units = base / "units"
    # Two hosts share the site's storage and its host pattern; a unit runs to its end at once and is then forgotten.
    for name, code in {
        "hostname": 'echo "$TEST_HOST"',
        "systemd-run": f'echo "$TEST_HOST" >> "{units}"\n'
        'for arg; do case $arg in --setenv=*) export "${arg#--setenv=}";; esac; done\n"$arg" >/dev/null 2>&1 || true',
        "systemctl": '[ "$2" = list-units ] || { echo LoadState=not-found; exit 1; }',
    }.items():
        path = scheduler.bin / name
        path.write_text("#!/bin/sh\n" + code + "\n")
        path.chmod(0o755)

    def refused_elsewhere(*args):
        monkeypatch.setenv("TEST_HOST", "node2.example.org")
        error = _invoke(capsys, 3, *args)["error"]
        assert error["code"] == "submit_identity_changed"
        assert "node1.example.org" in error["message"] and "node2.example.org" in error["message"]
        monkeypatch.setenv("TEST_HOST", "node1.example.org")
        return _invoke(capsys, 0, *args)["result"]

    monkeypatch.setenv("TEST_HOST", "node1.example.org")
    _interrupted(repo, "submit.rundir", "submit", "submit.toml")
    run, _ = _newest(base)
    assert refused_elsewhere("submit", "--resume", run)["run_id"] == run
    _invoke(capsys, 0, "reconcile", "--site", "test")
    assert len(refused_elsewhere("resubmit", run, "--failed")["retry_jobs"]) == 1
    assert units.read_text().split() == ["node1.example.org"] * 2
