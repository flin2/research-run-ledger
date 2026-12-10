# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
from datetime import datetime, timezone

from rrun.store import Store
from rrun.store.apply import apply_request
from rrun.store.retention import apply, plan


NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
OLD = "2020-01-01T00:00:00.000000Z"


def seed(store):
    c = store.connection
    c.execute("INSERT INTO clients VALUES ('c', NULL, ?, ?)", (OLD, OLD))
    c.execute("INSERT INTO actors (actor_id, kind) VALUES (1, 'system')")
    c.execute("INSERT INTO projects VALUES (?, 'test', ?, 1)", ("a" * 32, OLD))
    for run in ("old", "pinned", "source", "dependent"):
        c.execute(
            "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, record_days, "
            "site_data_state, launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
            "site_data_changed_at) VALUES (?, ?, ?, 'probe', ?, 1, 10, 'cleaned', ?, ?, ?, ?, ?)",
            (run, "a" * 32, run, OLD, OLD, OLD, OLD, OLD, OLD),
        )
    c.execute("INSERT INTO pins VALUES ('pinned', 1, ?, 'keep')", (OLD,))
    c.execute("INSERT INTO checkpoint_deps VALUES ('dependent', 'source', ?)", (OLD,))
    for i, outcome in enumerate(("applied", "rejected"), 1):
        c.execute(
            "INSERT INTO requests VALUES (?, 'c', 'note', 1, ?, ?, ?, '{}', ?, 0)",
            (f"00000000-0000-0000-0000-{i:012d}", OLD, OLD, outcome, i),
        )


def test_store_plan_apply_and_replay(tmp_path):
    store = Store(tmp_path)
    seed(store)
    c = store.connection
    for run in ("old", "pinned"):
        for kind in ("resubmit.registered", "seal.receipt", "clean.cleaning"):
            c.execute(
                "INSERT INTO events (event_id, request_id, run_id, at, actor_id, kind) VALUES (?, ?, ?, ?, 1, ?)",
                (run + kind, "00000000-0000-0000-0000-000000000001", run, OLD, kind),
            )
    c.execute(
        "INSERT INTO notification_deliveries VALUES (?, 'hook', 'c', ?, ?, 1, NULL)", ("oldseal.receipt", OLD, OLD)
    )
    empty = plan(c, None, NOW)
    assert empty["replies"] == []
    result = plan(c, 10, NOW)
    assert [x["run_id"] for x in result["runs"]] == ["dependent", "old"]
    assert apply(c, 10, NOW) == result
    assert c.execute("SELECT run_id FROM runs ORDER BY run_id").fetchall()[0][0] == "pinned"
    assert c.execute("SELECT count(*) FROM runs WHERE run_id = 'source'").fetchone()[0] == 1
    c.execute(
        "INSERT INTO replay_window (opened_at, restored_commit_seq, highest_offered_commit_seq) VALUES (?, 0, 0)",
        (OLD,),
    )
    for seq in (1, 2):
        request = {
            "protocol": 1,
            "request_id": f"00000000-0000-0000-0000-{seq:012d}",
            "op": "project.register",
            "client": {"client_id": "c", "host_id": None},
            "actor": {"kind": "system"},
            "observed_at": OLD,
            "args": {},
            "replay": {"commit_seq": seq},
        }
        reply = apply_request(c, request)
        assert reply["commit_seq"] == seq
        if seq == 1:
            assert reply["ok"] and reply["result"] == {"reply_expired": True}
        else:
            assert not reply["ok"] and reply["error"]["code"] == "request_reply_expired"
    assert c.execute("SELECT count(*) FROM events WHERE run_id = 'old'").fetchone()[0] == 0
    assert c.execute("SELECT count(*) FROM events WHERE run_id = 'pinned'").fetchone()[0] == 3
    assert c.execute("SELECT count(*) FROM notification_deliveries").fetchone()[0] == 0
    assert not c.execute("PRAGMA foreign_key_check").fetchall()
    store.close()


def test_open_replay_window_blocks_everything(tmp_path):
    store = Store(tmp_path)
    seed(store)
    store.connection.execute(
        "INSERT INTO replay_window (opened_at, restored_commit_seq, highest_offered_commit_seq) VALUES (?, 0, 0)",
        (OLD,),
    )
    assert apply(store.connection, 10, NOW) == {"runs": [], "replies": []}
    store.close()


def test_apply_rechecks_new_pin(tmp_path):
    store = Store(tmp_path)
    seed(store)
    c = store.connection
    assert "old" in [item["run_id"] for item in plan(c, None, NOW)["runs"]]
    c.execute("INSERT INTO pins VALUES ('old', 1, ?, 'keep')", (OLD,))
    assert "old" not in [item["run_id"] for item in apply(c, None, NOW)["runs"]]
    assert c.execute("SELECT 1 FROM runs WHERE run_id = 'old'").fetchone()
    store.close()
