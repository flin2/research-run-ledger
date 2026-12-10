# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Reconciliation supplies one seal for a direct run with independent jobs."""

import json
from types import SimpleNamespace

from observe.support_runs import seed
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands.reconcile import supply_missing_seal
from rrun.drivers.direct import DirectDriver
from rrun.endpoint import reconcile
from rrun.store import Store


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
