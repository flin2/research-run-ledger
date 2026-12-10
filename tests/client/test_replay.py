# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Client journal replay across workstations and retained manifest recovery."""

from contextlib import closing
import json
import sqlite3

import pytest

from rrun.client import Client, InProcessTransport, Unreachable, replay
from rrun.client import client as client_module
from rrun.codes import LedgerError
from rrun.common import checkpoints
from rrun.endpoint import manifest as endpoint_manifest
from rrun.store import Store
from rrun.store.maintenance import install_database
from rrun.store.schema import format_time


ACTOR_A = {"kind": "person", "user": "alice"}
ACTOR_B = {"kind": "person", "user": "bob"}


def _backup(connection, path):
    with closing(sqlite3.connect(path)) as destination:
        connection.backup(destination)


def _insert_run(store, run_id):
    project_id = "a" * 32
    actor_id = store.connection.execute(
        "SELECT registered_by FROM projects WHERE project_id = ?", (project_id,)
    ).fetchone()[0]
    at = format_time()
    runname = run_id.split("/", 1)[1]
    store.connection.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
        "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
        "site_data_changed_at) VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
        (run_id, project_id, runname, at, actor_id, at, at, at, at, at),
    )


def _table_state(path):
    omitted_tables = {"replay_window", "replay_window_skipped"}
    omitted_columns = {
        "requests": {"received_at", "replayed"},
    }
    with closing(sqlite3.connect(path)) as connection:
        tables = [
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
            if row[0] not in omitted_tables
        ]
        state = {}
        for table in tables:
            columns = [
                row[1]
                for row in connection.execute("PRAGMA table_info({})".format(table))
                if row[1] not in omitted_columns.get(table, set())
            ]
            selected = ", ".join('"{}"'.format(name) for name in columns)
            rows = connection.execute('SELECT {} FROM "{}"'.format(selected, table)).fetchall()
            state[table] = sorted(rows, key=repr)
        return state


@pytest.mark.parametrize("first_client", ["a", "b", "alternating"])
def test_two_clients_replay_interleaved_writes_in_commit_order(tmp_path, monkeypatch, first_client):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    expected = tmp_path / "expected.sqlite3"
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    client_a = Client(tmp_path / "state-a", InProcessTransport(store_path), ACTOR_A)
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-b")
    client_b = Client(tmp_path / "state-b", InProcessTransport(store_path), ACTOR_B)

    run_id = "alpha/20261205T1200Z-abcdef"
    with Store(store_path) as store:
        registered = client_a.write("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert registered["commit_seq"] == 1
        _insert_run(store, run_id)
        _backup(store.connection, source)

        request_b2 = {"run_id": run_id, "reason": "first B takeover"}
        request_a3 = {"run_id": run_id, "reason": "A takes ownership"}
        request_b4 = {"run_id": run_id, "reason": "B takes ownership again"}
        assert client_b.write("run.takeover", request_b2)["commit_seq"] == 2
        assert client_a.write("run.takeover", request_a3)["commit_seq"] == 3
        assert client_b.write("run.takeover", request_b4)["commit_seq"] == 4
        _backup(store.connection, expected)

        install_database(store, source)

    if first_client == "a":
        first_a = replay(client_a)
        first_b = replay(client_b)
        assert len(first_a["held"]) == 1
        assert len(first_b["held"]) == 1
    elif first_client == "b":
        first_b = replay(client_b)
        first_a = replay(client_a)
        assert len(first_b["held"]) == 1
        assert first_a["held"] == []
    else:
        first_a = replay(client_a)
        first_b = replay(client_b)
        second_b = replay(client_b)
        assert len(first_a["held"]) == 1
        assert len(first_b["held"]) == 1
        assert len(second_b["held"]) == 1

    for _ in range(3):
        replay(client_a)
        replay(client_b)

    status = client_a.query("replay.status", {})["result"]
    assert status["open"] is True
    assert status["restored_commit_seq"] == 1
    assert status["highest_applied_commit_seq"] == 4
    assert status["missing_commit_seqs"] == []
    assert _table_state(store_path / "store.sqlite3") == _table_state(expected)

    with Store(store_path) as store:
        sequences = [row[0] for row in store.connection.execute("SELECT commit_seq FROM requests ORDER BY commit_seq")]
        event_ids = [row[0] for row in store.connection.execute("SELECT event_id FROM events")]
    assert sequences == [1, 2, 3, 4]
    assert len(event_ids) == len(set(event_ids))


def test_manifest_replay_reads_retained_copy_and_reports_missing_digest(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR_A)
    entries = [
        [{"path": "output/a.txt", "type": "file", "size": 1, "sha256": "a" * 64, "exec": False}],
        [{"path": "output/b.txt", "type": "file", "size": 1, "sha256": "b" * 64, "exec": False}],
    ]
    digests = [endpoint_manifest.manifest_digest(item) for item in entries]

    with Store(store_path) as store:
        _backup(store.connection, source)
        for item in entries:
            assert client.upload_manifest(endpoint_manifest.encode_manifest(item))["ok"] is True
        original_arrival = store.connection.execute(
            "SELECT arrival_at FROM manifests WHERE digest = ?", (digests[0],)
        ).fetchone()[0]
        missing_path = tmp_path / "state" / "manifests" / digests[1][:2] / (digests[1] + ".jsonl.gz")
        missing_path.unlink()
        (store.manifest_dir / missing_path.parent.name / missing_path.name).write_bytes(b"corrupt")
        install_database(store, source)

    report = replay(client)

    assert [item["digest"] for item in report["missing_manifests"]] == [digests[1]]
    assert report["applied"][0]["commit_seq"] == 1
    with Store(store_path) as store:
        stored = dict(store.connection.execute("SELECT digest, arrival_at FROM manifests"))
    assert stored == {digests[0]: original_arrival}


def test_missing_manifest_offers_its_commit_number(tmp_path):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR_A)
    entries = [{"path": "output/a.txt", "type": "file", "size": 1, "sha256": "a" * 64, "exec": False}]
    digest = endpoint_manifest.manifest_digest(entries)
    with Store(store_path) as store:
        _backup(store.connection, source)
        assert client.upload_manifest(endpoint_manifest.encode_manifest(entries))["commit_seq"] == 1
        (client.state_dir / "manifests" / digest[:2] / (digest + ".jsonl.gz")).unlink()
        (store.manifest_dir / digest[:2] / (digest + ".jsonl.gz")).unlink()
        install_database(store, source)

        report = replay(client)
        assert [entry["commit_seq"] for entry in report["missing_manifests"]] == [1]
        status = client.query("replay.status", {})["result"]
        assert status["highest_offered_commit_seq"] == 1
        assert status["missing_commit_seqs"] == [1]
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0

    closed = client.close_replay("manifest is missing")
    assert closed["result"]["never_replayed"] == [1]
    assert closed["commit_seq"] == 2
    late_offer = client.transport.send(client._request("replay.offer", {"commit_seq": 10}))
    assert late_offer["error"]["code"] == "replay_window_closed"
    fresh = client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})
    assert fresh["commit_seq"] == 3


def test_historical_close_keeps_second_replay_window_open(tmp_path):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR_A)
    with Store(store_path) as store:
        _backup(store.connection, source)
        install_database(store, source)
        first_close = client.close_replay("first restore complete")
        assert first_close["commit_seq"] == 1
        project = client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert project["commit_seq"] == 2
        install_database(store, source)
        project_request = client.journal.entries()[-1]["request"]
        held = store.serve(dict(project_request, replay={"commit_seq": 2, "replay_window": project["replay_window"]}))
        assert held["error"]["code"] == "replay_out_of_order"

        report = replay(client)
        assert [entry["reply"] for entry in report["applied"]] == [first_close, project]
        saved_close = store.connection.execute(
            "SELECT reply_json FROM requests WHERE request_id = ?", (first_close["request_id"],)
        ).fetchone()[0]
        assert json.loads(saved_close) == first_close
        assert client.query("replay.status", {})["result"]["open"]
        blocked = client.write("project.register", {"project_id": "b" * 32, "key": "bravo"})
        assert blocked["error"]["details"]["reason"] == "maintenance"
        assert store.connection.execute("SELECT key FROM projects").fetchone()[0] == "alpha"
        assert (
            store.connection.execute(
                "SELECT commit_seq FROM requests WHERE request_id = ?", (project["request_id"],)
            ).fetchone()[0]
            == 2
        )
        assert client.close_replay("second restore complete")["commit_seq"] == 3


@pytest.mark.parametrize("backup_has_open_window", [False, True], ids=["unopened-backup", "open-backup"])
def test_saved_close_cannot_close_a_second_restore_of_the_same_backup(tmp_path, monkeypatch, backup_has_open_window):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR_A)
    send = client.transport.send
    dropped = []

    def drop_close_reply(request):
        reply = send(request)
        if request["op"] == "replay.close":
            assert reply["ok"]
            dropped.append(request["request_id"])
            raise Unreachable("cut the close reply")
        return reply

    with Store(store_path) as store:
        _backup(store.connection, source)
        if backup_has_open_window:
            install_database(store, source)
            _backup(store.connection, source)
            assert client.close_replay("finish the original window")["ok"]
        install_database(store, source)
        first_window = client.query("replay.status", {})["result"]
        with monkeypatch.context() as patch:
            patch.setattr(client.transport, "send", drop_close_reply)
            with pytest.raises(LedgerError, match="retry using the same request ID") as lost:
                client.close_replay("first restore complete")
        request_id = lost.value.details["request_id"]
        assert dropped == [request_id, request_id]
        (path,) = (client.state_dir / "register").glob("*.json")
        saved = path.read_bytes()
        assert json.loads(saved)["args"]["window_opened_at"] == first_window["opened_at"]

        install_database(store, source)
        second_window = client.query("replay.status", {})["result"]
        if backup_has_open_window:
            assert second_window["replay_window_id"] == first_window["replay_window_id"]
        rejected = client.close_replay("use the saved close", request_id=request_id)
        assert rejected["ok"] is False
        assert rejected["error"]["code"] == "replay_window_changed"
        assert second_window["opened_at"] != first_window["opened_at"]
        assert client.query("replay.status", {})["result"] == second_window
        assert "commit_seq" not in rejected
        assert path.read_bytes() == saved
        assert client.close_replay("second restore complete")["commit_seq"] == 1


def test_close_status_read_does_not_flush_when_another_client_closed_replay(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    client_a = Client(tmp_path / "state-a", InProcessTransport(store_path), ACTOR_A)
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-b")
    client_b = Client(tmp_path / "state-b", InProcessTransport(store_path), ACTOR_B)

    with Store(store_path) as store:
        _backup(store.connection, source)
        install_database(store, source)
        spooled = client_a.write("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert spooled["error"]["code"] == "write_spooled"
        assert spooled["error"]["details"]["reason"] == "maintenance"
        (pending,) = client_a.spool.pending()

        assert client_b.close_replay("journals checked")["commit_seq"] == 1
        with pytest.raises(LedgerError) as refused:
            client_a.close_replay("close from workstation A")
        assert refused.value.code == "replay_window_changed"
        assert client_a.spool.pending() == [pending]
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 0


@pytest.mark.parametrize("drop_close_replies", [False, True])
def test_maintenance_write_spools_until_window_closes(tmp_path, monkeypatch, drop_close_replies):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    client = Client(tmp_path / "state-a", InProcessTransport(store_path), ACTOR_A)

    spooled = None

    def write_during_install(checkpoint):
        nonlocal spooled
        if checkpoint == "maintenance.installed":
            spooled = client.write("project.register", {"project_id": "b" * 32, "key": "bravo"})

    monkeypatch.setattr(checkpoints, "checkpoint", write_during_install)
    with Store(store_path) as store:
        assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["commit_seq"] == 1
        _backup(store.connection, source)
        install_database(store, source)

    assert spooled["error"]["code"] == "write_spooled"
    assert spooled["error"]["details"]["reason"] == "maintenance"
    assert len(client.spool.pending()) == 1

    reason = "all client journals checked"
    if drop_close_replies:
        send = client.transport.send
        envelopes = client.state_dir / "register"

        def drop_reply(request):
            if request["op"] != "replay.close":
                return send(request)
            saved = list(envelopes.glob("*.json"))
            assert len(saved) == 1
            assert json.loads(saved[0].read_text(encoding="utf-8")) == request
            assert send(request)["ok"]
            raise Unreachable("dropped the close reply")

        with monkeypatch.context() as patch:
            patch.setattr(client.transport, "send", drop_reply)
            with pytest.raises(LedgerError, match="retry using the same request ID") as lost:
                client.close_replay(reason)
        assert len(client.spool.pending()) == 1
        request_id = lost.value.details["request_id"]
        closed = client.close_replay("use saved reason", request_id=request_id)
        assert closed["request_id"] == request_id
        assert list(envelopes.glob("*.json")) == []
    else:
        closed = client.close_replay(reason)
    assert closed["result"]["reason"] == reason
    assert closed["ok"] is True
    assert closed["commit_seq"] == 2
    assert client.spool.pending() == []
    entry = client.journal.entries()[-1]
    assert entry["commit_seq"] == 3
    assert entry["request"]["request_id"] == spooled["request_id"]
