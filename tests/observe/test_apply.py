# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Observation application and restart-safe state."""

from datetime import datetime, timedelta, timezone
import uuid

from rrun.store import Store
from rrun.store.schema import format_time
from support_runs import seed


def request(op, args, at, replay=None):
    req = {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": "test", "host_id": None},
        "actor": {"kind": "script"},
        "observed_at": format_time(at),
        "args": args,
    }
    if replay is not None:
        req["replay"] = {"commit_seq": replay}
    return req


def snapshot(at, executions, complete=True):
    return {
        "scheduler": "slurm",
        "observed_at": format_time(at),
        "complete": complete,
        "executions": executions,
        "covered": [["example/20260101T0000Z-abcdef", "payload"]],
    }


def execution(state, native, restart=0, index=None, receipt=None):
    return {
        "job_id": "37",
        "index": index,
        "restart": restart,
        "state": state,
        "evidence": {"scheduler_state": native, "exit_receipt": receipt},
    }


def test_merge_unknown_restart_purge_and_failure(tmp_path):
    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root")
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "one"}, now))["ok"]

        def apply(seconds, snap):
            return store.serve(
                request(
                    "observe.apply",
                    {"site": "cluster1", "holder": "one", "observation": snap},
                    now + timedelta(seconds=seconds),
                )
            )

        def state():
            return store.connection.execute(
                "SELECT outcome, restart_number FROM jobs WHERE run_id=?", (run,)
            ).fetchone()

        def events():
            return store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]

        running = snapshot(now, [execution("running", "RUNNING")])
        assert apply(0, running)["ok"]
        assert state()[0] == "running" and events() == 3
        assert apply(1, snapshot(now + timedelta(seconds=1), [execution("running", "RUNNING")]))["ok"]
        assert events() == 3
        assert apply(2, snapshot(now - timedelta(seconds=1), [execution("pending", "PENDING")]))["ok"]
        assert state()[0] == "running" and events() == 3
        assert apply(3, snapshot(now + timedelta(seconds=3), [execution("succeeded", "COMPLETED", receipt=0)]))["ok"]
        assert apply(4, snapshot(now + timedelta(seconds=4), []))["ok"]
        assert state()[0] == "succeeded" and events() == 6
        assert apply(5, snapshot(now + timedelta(seconds=5), [execution("running", "RUNNING", restart=1)]))["ok"]
        assert tuple(state()) == ("running", 1) and events() == 9
        assert apply(6, snapshot(now + timedelta(seconds=6), [], complete=False))["ok"]
        assert state()[0] == "running" and events() == 9
        failure = {
            "scheduler": "slurm",
            "observed_at": format_time(now + timedelta(seconds=7)),
            "complete": False,
            "failure": {"code": "transport", "message": "offline"},
        }
        assert apply(7, failure)["ok"]
        assert state()[0] == "running" and events() == 9
        row = store.connection.execute("SELECT * FROM site_observations").fetchone()
        assert row["last_good_at"] == format_time(now + timedelta(seconds=5)) and row["last_failed_code"] == "transport"


def test_failed_array_task(tmp_path):
    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root", tasks=[0, 1])
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "one"}, now))["ok"]
        data = snapshot(now, [execution("succeeded", "COMPLETED", index=0), execution("failed", "FAILED", index=1)])
        assert store.serve(request("observe.apply", {"site": "cluster1", "holder": "one", "observation": data}, now))[
            "ok"
        ]
        assert store.connection.execute("SELECT jobs_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "failed"


def test_observation_replays_without_a_lease(tmp_path):
    import sqlite3
    from rrun.store.maintenance import install_database

    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root")
        backup = tmp_path / "backup.sqlite3"
        with sqlite3.connect(backup) as target:
            store.connection.backup(target)
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "one"}, now))["ok"]
        original = request(
            "observe.apply",
            {"site": "cluster1", "holder": "one", "observation": snapshot(now, [execution("running", "RUNNING")])},
            now,
        )
        first = store.serve(original)
        assert first["ok"]
        install_database(store, backup)
        assert store.connection.execute("SELECT COUNT(*) FROM locks").fetchone()[0] == 0
        replay = store.serve({**original, "replay": {"commit_seq": first["commit_seq"]}})
        assert replay == first
        assert store.connection.execute("SELECT jobs_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "running"
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 3


def test_unknown_interval_resets_on_higher_restart(tmp_path):
    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root")
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "one"}, now))["ok"]

        def apply(moment, restart):
            data = snapshot(moment, [execution("unknown", None, restart=restart)])
            reply = store.serve(
                request("observe.apply", {"site": "cluster1", "holder": "one", "observation": data}, moment)
            )
            assert reply["ok"], reply

        apply(now, 0)
        next_time = now + timedelta(seconds=10)
        apply(next_time, 1)
        row = store.connection.execute(
            "SELECT first_unknown_at, restart_number FROM jobs WHERE run_id=?", (run,)
        ).fetchone()
        assert tuple(row) == (format_time(next_time), 1)


def test_failed_seal_does_not_change_payload_jobs_fact(tmp_path):
    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root")
        store.connection.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, submitted_at, outcome) "
            "VALUES (?, 'seal', 1, 'seal', '38', ?, 'pending')",
            (run, format_time(now)),
        )
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "one"}, now))["ok"]
        data = snapshot(
            now, [execution("succeeded", "COMPLETED", receipt=0), {**execution("failed", "FAILED"), "job_id": "38"}]
        )
        data["covered"].append([run, "seal"])
        result = store.serve(request("observe.apply", {"site": "cluster1", "holder": "one", "observation": data}, now))
        assert result["ok"], result
        row = store.connection.execute("SELECT jobs_state, outputs_state FROM runs WHERE run_id=?", (run,)).fetchone()
        assert tuple(row) == ("succeeded", "open")
        assert (
            store.connection.execute("SELECT outcome FROM jobs WHERE run_id=? AND job_name='seal'", (run,)).fetchone()[
                0
            ]
            == "failed"
        )
