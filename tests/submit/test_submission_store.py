# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Atomic registration, frozen placement and submission receipts."""

from contextlib import closing
import sqlite3
import uuid

import pytest

from rrun.client import Client, InProcessTransport, replay
from rrun.store import Store
from rrun.store.maintenance import install_database
from rrun.store.schema import format_time

RUN = "alpha/20261205T1200Z-abcdef"
PROJECT = "a" * 32
DIGEST = "b" * 64
COMMIT = "c" * 40
TOKEN = "d" * 32


def request(op, args):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": "client", "host_id": "host"},
        "actor": {"kind": "person", "user": "alice"},
        "observed_at": format_time(),
        "args": args,
    }


def registration(run=RUN):
    return {
        "run_id": run,
        "project_id": PROJECT,
        "site": "cluster",
        "kind": "validation",
        "label": "trial",
        "entrypoint": "launch.sh",
        "policy": {"expect_required": False, "suggest_clean_after_days": 7, "record_days": None},
        "spec_text": "{}",
        "expect": ["output/*.csv"],
        "jobs": [{"name": "main", "role": "payload", "array": None, "after": {}, "resources": {"cpus": 2}}],
        "findings": [],
        "snapshot": {
            "digest": DIGEST,
            "directory_name": COMMIT[:12] + "-" + DIGEST[:12],
            "anchor_commit": COMMIT,
            "repositories": [["alpha", COMMIT]],
            "file_count": 1,
            "byte_total": 5,
        },
        "hostnames": ["cluster*"],
        "token": TOKEN,
    }


def staging(run=RUN, source=None):
    return {
        "run_id": run,
        "account": "alice",
        "host_seen": "cluster1",
        "run_root": "/work",
        "run_directory": "/work/alpha/runs/" + run.split("/")[1],
        "scratch_place": "fast",
        "storage_places": {"fast": "/scratch"},
        "checkpoint_run_id": source,
    }


@pytest.fixture
def store(tmp_path):
    with Store(tmp_path / "store") as store:
        assert store.serve(request("project.register", {"project_id": PROJECT, "key": "alpha"}))["ok"]
        conn = store.connection
        conn.execute("INSERT INTO manifests VALUES (?, 1, 5, 4, ?)", (DIGEST, format_time()))
        conn.execute("INSERT INTO manifest_roles VALUES (?, 'snapshot')", (DIGEST,))
        yield store


def test_submission_replays_every_write_exactly_once(store):
    first = request("run.register", registration())
    reply = store.serve(first)
    assert reply["ok"]
    assert store.serve(first) == reply
    second = request("run.staged", staging())
    assert store.serve(second)["ok"]
    assert store.serve(second)["ok"]
    placement = request(
        "run.placed",
        {"run_id": RUN, "mover": "builtin", "transfer_attempt_id": None, "store_id": store.store_id, "reused": False},
    )
    assert store.serve(placement)["ok"]
    assert store.serve(placement)["ok"]
    directory = request("run.rundir", {"run_id": RUN})
    assert store.serve(directory)["ok"]
    assert store.serve(directory)["ok"]
    receipt = request(
        "run.submitted",
        {
            "run_id": RUN,
            "watch_id": None,
            "jobs": [{"name": "main", "id": "123.server", "visible_id": RUN + ":main", "allocation": {"cpus": 2}}],
        },
    )
    sent = store.serve(receipt)
    assert sent["ok"]
    assert store.serve(receipt) == sent
    row = store.connection.execute("SELECT * FROM runs WHERE run_id = ?", (RUN,)).fetchone()
    assert (row["launch_state"], row["site_data_state"], row["intent_token_id"]) == ("submitted", "present", TOKEN)
    job = store.connection.execute("SELECT * FROM jobs WHERE run_id = ?", (RUN,)).fetchone()
    assert job["scheduler_job_id"] == "123.server"
    assert store.connection.execute("SELECT COUNT(*) FROM events WHERE run_id = ?", (RUN,)).fetchone()[0] == 16
    assert (
        store.connection.execute("SELECT accepted_value FROM job_resources WHERE run_id = ?", (RUN,)).fetchone()[0]
        == "2"
    )


def test_legacy_registration_replays_after_restore(store, tmp_path):
    source = tmp_path / "backup.sqlite3"
    with closing(sqlite3.connect(source)) as backup:
        store.connection.backup(backup)
    transport = InProcessTransport(store.database_path.parent)
    client = Client(tmp_path / "client", transport, {"kind": "person", "user": "alice"})
    original = client.register("run.register", registration())
    assert original["ok"]
    # A later run of the same files from another commit, as after a revert.
    other, later = "e" * 40, "alpha/20261205T1201Z-abcdef"
    again = registration(later)
    again["token"] = "f" * 32
    again["snapshot"].update(
        directory_name=other[:12] + "-" + DIGEST[:12], anchor_commit=other, repositories=[["alpha", other]]
    )
    repeated = client.register("run.register", again)
    assert repeated["ok"], repeated
    moved = registration("alpha/20261205T1202Z-abcdef")
    moved["snapshot"]["repositories"].append(["beta", other])
    assert "repository paths differ" in store.serve(request("run.register", moved))["error"]["message"]
    install_database(store, source)
    assert not client.query("run.submission", {"handle": RUN, "project_id": None})["ok"]

    report = replay(client)
    assert not report["refused"] and not report["held"]
    assert [entry["commit_seq"] for entry in report["applied"]] == [original["commit_seq"], repeated["commit_seq"]]
    restored = client.query("run.submission", {"handle": RUN, "project_id": None})
    assert restored["result"]["run"]["run_id"] == RUN
    submission = client.query("run.submission", {"handle": later, "project_id": None})["result"]["submission"]
    assert submission["snapshot"]["directory_name"] == registration()["snapshot"]["directory_name"]
    assert submission["repositories"] == [{"layout_path": "alpha", "commit_id": other}]


def test_incomplete_receipts_are_atomic(store):
    assert store.serve(request("run.register", registration()))["ok"]
    assert store.serve(request("run.staged", staging()))["ok"]
    response = store.serve(request("run.submitted", {"run_id": RUN, "jobs": [], "watch_id": None}))
    assert not response["ok"]
    row = store.connection.execute("SELECT launch_state FROM runs WHERE run_id = ?", (RUN,)).fetchone()
    assert row["launch_state"] == "staged"
    assert store.connection.execute("SELECT scheduler_job_id FROM jobs WHERE run_id = ?", (RUN,)).fetchone()[0] is None


def test_cleaned_source_refuses_dependency_atomically(store):
    assert store.serve(request("run.register", registration()))["ok"]
    assert store.serve(request("run.staged", staging()))["ok"]
    store.connection.execute("UPDATE runs SET site_data_state = 'cleaned' WHERE run_id = ?", (RUN,))
    dest = "alpha/20261205T1200Z-abcdee"
    assert store.serve(request("run.register", registration(dest)))["ok"]
    rejected = store.serve(request("run.staged", staging(dest, RUN)))
    assert rejected["error"]["code"] == "checkpoint_unavailable"
    assert store.connection.execute("SELECT COUNT(*) FROM checkpoint_deps").fetchone()[0] == 0
    assert (
        store.connection.execute("SELECT launch_state FROM runs WHERE run_id = ?", (dest,)).fetchone()[0]
        == "registered"
    )


def test_lost_registration_reply_reuses_request_id(store, tmp_path):
    from rrun.client import Unreachable

    class DropOnce:
        def __init__(self):
            self.dropped = False

        def send(self, envelope):
            response = store.serve(envelope)
            if envelope["op"] == "run.register" and not self.dropped:
                self.dropped = True
                raise Unreachable("lost reply")
            return response

    client = Client(tmp_path / "client", DropOnce(), {"kind": "person", "user": "alice"})
    reply = client.register("run.register", registration())
    assert reply["ok"]
    assert store.connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
    assert store.connection.execute("SELECT COUNT(*) FROM requests WHERE operation = 'run.register'").fetchone()[0] == 1
    assert store.connection.execute("SELECT COUNT(*) FROM events WHERE kind = 'run.registered'").fetchone()[0] == 1


def test_registration_exposes_all_frozen_resume_inputs(store):
    assert store.serve(request("run.register", registration()))["ok"]
    result = store.serve(request("run.submission", {"handle": RUN, "project_id": None}))["result"]
    assert result["submission"]["spec_text"] == "{}"
    assert result["submission"]["snapshot"]["manifest_digest"] == DIGEST
    assert result["submission"]["repositories"] == [{"layout_path": "alpha", "commit_id": COMMIT}]
    assert result["submission"]["hostnames"] == ["cluster*"]
    assert result["submission"]["expectations"] == ["output/*.csv"]


def test_resume_source_dependency_freezes_atomically(store):
    assert store.serve(request("run.register", registration()))["ok"]
    assert store.serve(request("run.staged", staging()))["ok"]
    store.connection.execute("UPDATE runs SET site_data_state = 'present' WHERE run_id = ?", (RUN,))
    dest = "alpha/20261205T1200Z-abcdee"
    assert store.serve(request("run.register", registration(dest)))["ok"]
    assert store.serve(request("run.staged", staging(dest, RUN)))["ok"]
    rows = store.connection.execute("SELECT run_id, checkpoint_run_id FROM checkpoint_deps").fetchall()
    assert [tuple(r) for r in rows] == [(dest, RUN)]
