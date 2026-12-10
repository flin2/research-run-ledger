# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Observed job aggregate transitions produce hook-eligible verdict events."""

from datetime import datetime, timezone

from observe.support_runs import seed
from rrun.store import Store
from test_notify_store import make_request


def request(op, args, at):
    return make_request(op, args, client={"client_id": "test", "host_id": None})


def execution(state, native, receipt):
    return {
        "job_id": "37",
        "index": None,
        "restart": 0,
        "state": state,
        "evidence": {"scheduler_state": native, "exit_receipt": receipt},
    }


def snapshot(at, executions):
    from rrun.store.schema import format_time

    return {
        "scheduler": "slurm",
        "observed_at": format_time(at),
        "complete": True,
        "executions": executions,
        "covered": [["example/20260101T0000Z-abcdef", "payload"]],
    }


def test_observation_emits_one_aggregate_headline(tmp_path):
    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root")
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "one"}, now))["ok"]
        data = snapshot(now, [execution("failed", "FAILED", receipt=1)])
        result = store.serve(request("observe.apply", {"site": "cluster1", "holder": "one", "observation": data}, now))
        assert result["ok"], result
        event = store.connection.execute("SELECT * FROM events WHERE kind='run.headline'").fetchone()
        assert (event["run_id"], event["field"], event["old_value"], event["new_value"]) == (
            run,
            "headline",
            "queued",
            "failed",
        )
        pending = store.serve(request("notify.pending", {"hooks": ["run.failed"], "client_id": "test"}, now))
        feed = store.serve(request("events.since", {}, now))["result"]["items"]
        verdict = next(item for item in feed if item["event_id"] == event["event_id"])
        assert pending["result"]["items"][0]["event"] == {**verdict, "hook_event": "run.failed"}


def test_cleanup_pending_only_for_ended_run_and_unremoved_target(tmp_path):
    import json

    from rrun.store.schema import format_time
    from test_notify_store import register_args

    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "root")
        args = register_args()
        args.update(project_id="b" * 32, key="other")
        assert store.serve(make_request("project.register", args))["ok"]
        db = store.connection
        db.execute(
            "UPDATE events SET run_id=?, kind='scratch.pending', detail_json=?", (run, json.dumps({"target_id": 1}))
        )
        db.execute(
            "INSERT INTO clean_targets (run_id, target_id, target_kind, path, state, planned_at) "
            "VALUES (?, 1, 'scratch_place', '/scratch/job', 'planned', ?)",
            (run, format_time()),
        )
        db.commit()
        query = {"hooks": ["cleanup.pending"], "client_id": "client-1"}
        assert store.serve(make_request("notify.pending", query))["result"]["items"] == []
        db.execute("UPDATE runs SET jobs_state='succeeded' WHERE run_id=?", (run,))
        db.commit()
        assert (
            store.serve(make_request("notify.pending", query))["result"]["items"][0]["event"]["hook_event"]
            == "cleanup.pending"
        )
        db.execute("UPDATE clean_targets SET state='removed', removed_at=? WHERE run_id=?", (format_time(), run))
        db.commit()
        assert store.serve(make_request("notify.pending", query))["result"]["items"] == []
