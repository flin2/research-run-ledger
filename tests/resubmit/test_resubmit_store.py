# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Retry batch registration and current task outcomes."""

import pytest
import uuid

from rrun.store import Store
from rrun.store.handlers.resubmit import jobs_fact
from rrun.store.schema import format_time


def seed(store, root, tasks=()):
    at = format_time()
    run = "example/20260101T0000Z-abcdef"
    db = store.connection
    # The submitter is the requesting person, so ownership passes unless a test changes it.
    actor = db.execute("INSERT INTO actors (kind, user, host) VALUES ('person', 'alice', 'workstation-one')").lastrowid
    db.execute("INSERT INTO projects VALUES (?, 'example', ?, ?)", ("a" * 32, at, actor))
    db.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, site_key, run_root, "
        "run_directory, launch_state, launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
        "site_data_changed_at) VALUES (?, ?, ?, 'test', ?, ?, 'cluster1', ?, ?, 'submitted', ?, ?, ?, ?, ?)",
        (run, "a" * 32, run.split("/")[1], at, actor, str(root), str(root / "run"), at, at, at, at, at),
    )
    db.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, submitted_at, outcome) "
        "VALUES (?, 'payload', 0, 'payload', '37', ?, 'pending')",
        (run, at),
    )
    db.executemany(
        "INSERT INTO tasks (run_id, job_name, task_index, outcome) VALUES (?, 'payload', ?, 'pending')",
        [(run, i) for i in tasks],
    )
    return run, root


def make_request(op, args):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": "client-1", "host_id": "workstation-one"},
        "actor": {"kind": "person", "user": "alice"},
        "observed_at": format_time(),
        "args": args,
    }


def seal(db, run):
    at = format_time()
    digest = "b" * 64
    db.execute("INSERT INTO manifests VALUES (?, 0, 0, 0, ?)", (digest, at))
    db.execute("INSERT INTO seals VALUES (?, 1, ?, ?, 0, 0, 'none', NULL, NULL)", (run, digest, at))
    db.execute(
        "UPDATE runs SET outputs_state='sealed', current_seal_number=1, current_seal_digest=?, "
        "expectations_state='none', retrieval_seal_number=1, retrieval_seal_digest=? WHERE run_id=?",
        (digest, digest, run),
    )


def request(store, op, args):
    return store.serve(make_request(op, args))


@pytest.mark.parametrize(
    "retry_state,expected", [("succeeded", "succeeded"), ("failed", "failed"), ("pending", "pending")]
)
def test_latest_retry_outcome_wins_and_seal_is_excluded(tmp_path, retry_state, expected):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site", tasks=(0, 1))
        db = store.connection
        db.execute("UPDATE jobs SET array_spec='0-1', outcome='failed' WHERE run_id=?", (run,))
        db.execute(
            "UPDATE tasks SET outcome=CASE task_index WHEN 0 THEN 'succeeded' ELSE 'failed' END WHERE run_id=?", (run,)
        )
        db.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, retry_of_job_name, array_spec, outcome) "
            "VALUES (?, 'retry', 1, 'retry', 'payload', '1', ?)",
            (run, retry_state),
        )
        db.execute(
            "INSERT INTO tasks (run_id, job_name, task_index, outcome) VALUES (?, 'retry', 1, ?)", (run, retry_state)
        )
        db.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome) VALUES (?, 'seal', 2, 'seal', 'failed')",
            (run,),
        )
        assert jobs_fact(db, run) == expected


def test_register_resumes_until_receipts_recorded(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site", tasks=(0, 1))
        db = store.connection
        seal(db, run)
        db.execute("UPDATE jobs SET array_spec='0-1', outcome='failed' WHERE run_id=?", (run,))
        db.execute(
            "UPDATE tasks SET outcome=CASE task_index WHEN 0 THEN 'succeeded' ELSE 'failed' END WHERE run_id=?", (run,)
        )
        args = {
            "run_id": run,
            "overrides": {"cpus": 2},
            "seal_resources": {"cpus": 1},
            "make_seal": True,
            "takeover": None,
        }
        first = request(store, "resubmit.register", args)
        assert first["ok"], first
        batch = first["result"]
        assert batch["number"] == 1
        assert batch["jobs"][0]["array"] == "1"
        assert len(batch["jobs"]) == 2
        assert jobs_fact(db, run) == "pending"
        second = request(store, "resubmit.register", args)
        assert second["ok"] and second["result"]["resumed"]
        assert second["result"]["jobs"] == batch["jobs"]
        receipts = [
            {
                "name": j["name"],
                "id": str(100 + i),
                "visible_id": run + ":" + j["name"],
                "allocation": {k: None for k in j["resources"]},
            }
            for i, j in enumerate(batch["jobs"])
        ]
        result = request(store, "resubmit.record", {"run_id": run, "number": 1, "jobs": receipts})
        assert result["ok"], result
        assert db.execute("SELECT COUNT(*) FROM jobs WHERE run_id=?", (run,)).fetchone()[0] == 3
        assert (
            db.execute("SELECT COUNT(*) FROM job_dependencies WHERE run_id=? AND condition='any'", (run,)).fetchone()[0]
            == 1
        )


@pytest.mark.parametrize(
    "launch, site_state, job_state, expected",
    [
        ("registered", "present", "failed", "resubmit_launch"),
        ("abandoned", "present", "failed", "resubmit_abandoned"),
        ("submitted", "cleaning", "failed", "resubmit_cleaned"),
        ("submitted", "cleaned", "failed", "resubmit_cleaned"),
        ("submitted", "present", "pending", "resubmit_active"),
        ("submitted", "present", "unknown", "resubmit_active"),
        ("submitted", "present", "succeeded", "resubmit_nothing_failed"),
        ("submitted", "present", "cancelled", "resubmit_nothing_failed"),
    ],
)
def test_refusals(tmp_path, launch, site_state, job_state, expected):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        store.connection.execute(
            "UPDATE runs SET launch_state=?, site_data_state=?, abandon_reason=? WHERE run_id=?",
            (launch, site_state, "abandoned" if launch == "abandoned" else None, run),
        )
        store.connection.execute("UPDATE jobs SET outcome=? WHERE run_id=?", (job_state, run))
        seal(store.connection, run)
        result = request(
            store,
            "resubmit.register",
            {"run_id": run, "overrides": {}, "seal_resources": {}, "make_seal": False, "takeover": None},
        )
        assert result["error"]["code"] == expected
        assert result["error"]["fix"]
        assert store.connection.execute("SELECT count(*) FROM jobs WHERE run_id=?", (run,)).fetchone()[0] == 1


def test_retry_only_current_failed_indices(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site", tasks=(0, 1, 2, 3))
        db = store.connection
        seal(db, run)
        db.execute("UPDATE jobs SET array_spec='0-3', outcome='failed' WHERE run_id=?", (run,))
        for index, outcome in enumerate(("failed", "failed", "cancelled", "unknown")):
            db.execute("UPDATE tasks SET outcome=? WHERE run_id=? AND task_index=?", (outcome, run, index))
        db.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, retry_of_job_name, array_spec, "
            "outcome, scheduler_job_id) "
            "VALUES (?, 'previous', 1, 'retry', 'payload', '0', 'succeeded', '38')",
            (run,),
        )
        db.execute(
            "INSERT INTO tasks (run_id, job_name, task_index, outcome) VALUES (?, 'previous', 0, 'succeeded')", (run,)
        )
        result = request(
            store,
            "resubmit.register",
            {"run_id": run, "overrides": {}, "seal_resources": {}, "make_seal": False, "takeover": None},
        )
        assert result["ok"], result
        assert result["result"]["jobs"][0]["array"] == "1"


@pytest.mark.parametrize("role", ["seal", "retry"])
def test_active_seal_or_previous_retry_blocks_batch(tmp_path, role):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        db = store.connection
        db.execute("UPDATE jobs SET outcome='failed' WHERE run_id=?", (run,))
        db.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, retry_of_job_name, outcome, scheduler_job_id) "
            "VALUES (?, 'later', 1, ?, ?, 'running', '38')",
            (run, role, "payload" if role == "retry" else None),
        )
        result = request(
            store,
            "resubmit.register",
            {"run_id": run, "overrides": {}, "seal_resources": {}, "make_seal": False, "takeover": None},
        )
        assert result["error"]["code"] == "resubmit_active"


def test_unobserved_planned_array_task_cannot_become_succeeded(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site", tasks=(0,))
        db = store.connection
        db.execute("UPDATE jobs SET array_spec='0-2:2', outcome='succeeded' WHERE run_id=?", (run,))
        db.execute("UPDATE tasks SET outcome='succeeded' WHERE run_id=?", (run,))
        assert jobs_fact(db, run) == "unknown"
        db.execute(
            "INSERT INTO tasks (run_id, job_name, task_index, outcome) VALUES (?, 'payload', 2, 'succeeded')", (run,)
        )
        assert jobs_fact(db, run) == "succeeded"


def test_another_actor_needs_takeover(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        db = store.connection
        seal(db, run)
        other = db.execute("INSERT INTO actors (kind, user) VALUES ('script', 'other')").lastrowid
        db.execute("UPDATE runs SET submitted_by=? WHERE run_id=?", (other, run))
        db.execute("UPDATE jobs SET outcome='failed' WHERE run_id=?", (run,))
        args = {"run_id": run, "overrides": {}, "seal_resources": {}, "make_seal": False, "takeover": None}
        refused = request(store, "resubmit.register", args)
        assert refused["error"]["code"] == "takeover_required"
        assert db.execute("SELECT count(*) FROM jobs WHERE run_id=?", (run,)).fetchone()[0] == 1
        accepted = request(store, "resubmit.register", {**args, "takeover": "the original session ended"})
        assert accepted["ok"], accepted
        assert db.execute("SELECT count(*) FROM takeovers WHERE run_id=?", (run,)).fetchone()[0] == 1
