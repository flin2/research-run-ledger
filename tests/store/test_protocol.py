# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store request protocol, atomic writes, and manifest file tests."""

import base64
from contextlib import closing
import os
import sqlite3
import uuid

import pytest

from rrun.codes import UNREACHABLE, lookup
from rrun.endpoint import manifest as endpoint_manifest
from rrun.model.manifest import manifest_digest
from rrun.store import Store
from rrun.store.handlers import READ_HANDLERS, WRITE_HANDLERS
from rrun.store.manifests import write_manifest_file
from rrun.store.maintenance import install_database
from rrun.store.protocol import canonical_json, operation_list
from rrun.store.schema import format_time
from rrun.store.schema import user_tables


def make_request(op, args, *, actor=None, client=None, request_id=None, replay=None, protocol=1):
    request = {
        "protocol": protocol,
        "request_id": str(uuid.uuid4()) if request_id is None else request_id,
        "op": op,
        "client": {
            "client_id": "client-1",
            "host_id": "workstation-one",
        }
        if client is None
        else client,
        "actor": {"kind": "person", "user": "alice"} if actor is None else actor,
        "observed_at": format_time(),
        "args": args,
    }
    if replay is not None:
        request["replay"] = {"commit_seq": replay}
    return request


def counts(connection):
    return {
        table: connection.execute("SELECT COUNT(*) FROM {}".format(table)).fetchone()[0]
        for table in user_tables(connection)
    }


def register_args(project_id="a" * 32, key="alpha"):
    return {"project_id": project_id, "key": key}


def insert_run(connection, project_id, run_id="alpha/20261205T1200Z-abcdef"):
    actor_id = connection.execute("SELECT registered_by FROM projects WHERE project_id = ?", (project_id,)).fetchone()[
        0
    ]
    at = format_time()
    runname = run_id.split("/", 1)[1]
    connection.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
        "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
        "site_data_changed_at) VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
        (run_id, project_id, runname, at, actor_id, at, at, at, at, at),
    )
    return actor_id


def test_retry_returns_stored_reply_and_changes_nothing(tmp_path):
    with Store(tmp_path / "store") as store:
        request = make_request("project.register", register_args())
        first = store.serve(request)
        assert first["ok"]
        stored = store.connection.execute(
            "SELECT reply_json FROM requests WHERE request_id = ?", (request["request_id"],)
        ).fetchone()[0]
        assert canonical_json(first) == stored
        event = store.connection.execute("SELECT event_id, cursor FROM events").fetchone()
        assert event["event_id"] == str(uuid.uuid5(uuid.UUID(request["request_id"]), "event-1"))
        assert event["cursor"] == 1
        before = counts(store.connection)
        second = store.serve(request)
        assert second == first
        assert counts(store.connection) == before
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


def test_merit_rejection_is_stored_with_sequence_and_replayed(tmp_path):
    with Store(tmp_path / "store") as store:
        first = store.serve(make_request("project.register", register_args()))
        rejected_request = make_request("project.register", register_args(project_id="b" * 32))
        rejected = store.serve(rejected_request)
        assert rejected["error"]["code"] == "project_key_taken"
        assert rejected["commit_seq"] == first["commit_seq"] + 1
        row = store.connection.execute(
            "SELECT outcome, commit_seq, reply_json FROM requests WHERE request_id = ?",
            (rejected_request["request_id"],),
        ).fetchone()
        assert row["outcome"] == "rejected"
        assert row["commit_seq"] == rejected["commit_seq"]
        before = counts(store.connection)
        assert store.serve(rejected_request) == rejected
        assert counts(store.connection) == before


@pytest.mark.parametrize("rejected", [False, True])
def test_retry_with_expired_reply_returns_recorded_outcome(tmp_path, rejected):
    with Store(tmp_path / "store") as store:
        if rejected:
            store.serve(make_request("project.register", register_args(project_id="b" * 32)))
        request = make_request("project.register", register_args())
        first = store.serve(request)
        assert first["ok"] is (not rejected)
        store.connection.execute("UPDATE requests SET reply_json = NULL WHERE request_id = ?", (request["request_id"],))
        before = counts(store.connection)

        retry = store.serve(request)

        assert retry["ok"] is first["ok"]
        assert retry["request_id"] == request["request_id"]
        assert retry["commit_seq"] == first["commit_seq"]
        if rejected:
            assert retry["error"]["code"] == "request_reply_expired"
            assert retry["error"]["retry"] is False
            assert "rejected" in retry["error"]["message"]
            assert retry["error"]["details"] == {"reply_expired": True}
        else:
            assert retry["result"] == {"reply_expired": True}
        assert counts(store.connection) == before


def test_contended_write_is_unstored_and_can_be_retried(tmp_path):
    with Store(tmp_path / "store") as store, closing(store.open_connection()) as writer:
        request = make_request("project.register", register_args())
        before = counts(store.connection)
        store.connection.execute("PRAGMA busy_timeout = 1")
        writer.execute("BEGIN IMMEDIATE")

        busy = store.serve(request)

        assert busy["error"]["code"] == "store_busy"
        assert busy["error"]["retry"] is True
        assert lookup("store_busy").exit_class == UNREACHABLE
        assert "commit_seq" not in busy
        assert counts(store.connection) == before

        writer.execute("ROLLBACK")
        applied = store.serve(request)
        assert applied["ok"] and applied["commit_seq"] == 1
        assert store.serve(request) == applied
        after = counts(store.connection)
        assert after["requests"] == after["events"] == after["projects"] == 1


def test_read_sqlite_contention_is_retryable(tmp_path, monkeypatch):
    def fail_read(_ctx, _args):
        raise sqlite3.OperationalError("database is busy")

    monkeypatch.setitem(READ_HANDLERS, "kinds.effective", fail_read)
    with Store(tmp_path / "store") as store:
        reply = store.serve(make_request("kinds.effective", {}))
        assert reply["error"]["code"] == "store_busy"
        assert reply["error"]["retry"] is True
        assert "commit_seq" not in reply


def test_missing_dependency_is_unstored_then_same_request_applies(tmp_path):
    with Store(tmp_path / "store") as store:
        request = make_request("run.takeover", {"run_id": "alpha/20261205T1200Z-abcdef", "reason": "resume"})
        missing = store.serve(request)
        assert missing["error"]["code"] == "dependency_missing"
        assert missing["error"]["retry"] is True
        assert "commit_seq" not in missing
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0

        project = store.serve(make_request("project.register", register_args()))
        insert_run(store.connection, "a" * 32)
        applied = store.serve(request)
        assert applied["ok"]
        assert applied["commit_seq"] == project["commit_seq"] + 1
        before = counts(store.connection)
        assert store.serve(request) == applied
        assert counts(store.connection) == before


def test_mid_handler_failure_rolls_back_rows_events_actor_and_sequence(tmp_path, monkeypatch):
    with Store(tmp_path / "store") as store:
        request = make_request("project.register", register_args())
        real_handler = WRITE_HANDLERS["project.register"]

        def fail_after_change(ctx, args):
            real_handler(ctx, args)
            ctx.event(kind="test.mid-handler", detail={"changed": True})
            raise KeyError("missing internal field")

        with monkeypatch.context() as patcher:
            patcher.setitem(WRITE_HANDLERS, "project.register", fail_after_change)
            failed = store.serve(request)
        assert failed["error"]["code"] == "internal"
        assert "commit_seq" not in failed
        for table in ("requests", "events", "actors", "projects", "clients"):
            assert store.connection.execute("SELECT COUNT(*) FROM {}".format(table)).fetchone()[0] == 0

        applied = store.serve(request)
        assert applied["commit_seq"] == 1
        later = store.serve(
            make_request(
                "project.register",
                register_args(project_id="b" * 32, key="beta"),
            )
        )
        assert later["commit_seq"] == 2


def test_unexpected_read_handler_key_error_is_internal(tmp_path, monkeypatch):
    with Store(tmp_path / "store") as store:

        def fail_read(_ctx, _args):
            raise KeyError("missing internal field")

        with monkeypatch.context() as patcher:
            patcher.setitem(READ_HANDLERS, "kinds.effective", fail_read)
            reply = store.serve(make_request("kinds.effective", {}))
        assert reply["error"]["code"] == "internal"
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0


def test_commit_sequences_include_applied_and_rejected_writes_only(tmp_path):
    with Store(tmp_path / "store") as store:
        first = store.serve(make_request("project.register", register_args()))
        rejected = store.serve(make_request("project.register", register_args(project_id="b" * 32)))
        repeated_pair = store.serve(make_request("project.register", register_args()))
        read = store.serve(make_request("store.hello", {}))
        assert [first["commit_seq"], rejected["commit_seq"], repeated_pair["commit_seq"]] == [
            1,
            2,
            3,
        ]
        assert "commit_seq" not in read
        assert [row[0] for row in store.connection.execute("SELECT commit_seq FROM requests ORDER BY commit_seq")] == [
            1,
            2,
            3,
        ]


def test_replay_sequence_is_honored_without_duplicate_events(tmp_path):
    with Store(tmp_path / "store") as store:
        source = tmp_path / "restored.sqlite3"
        with closing(sqlite3.connect(source)) as destination:
            store.connection.backup(destination)
        request = make_request("project.register", register_args())
        first = store.serve(request)
        retried_as_replay = dict(request, replay={"commit_seq": first["commit_seq"]})

        install_database(store, source)
        replayed_first = store.serve(retried_as_replay)
        assert replayed_first == first
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1

        replayed_new = store.serve(
            make_request(
                "project.register",
                register_args(project_id="b" * 32, key="beta"),
                replay=2,
            )
        )
        assert replayed_new["commit_seq"] == 2
        assert (
            store.connection.execute(
                "SELECT replayed FROM requests WHERE request_id = ?",
                (replayed_new["request_id"],),
            ).fetchone()[0]
            == 1
        )
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 2


def test_protocol_mismatch_and_malformed_requests_are_not_stored(tmp_path):
    with Store(tmp_path / "store") as store:
        mismatch = store.serve(make_request("project.register", register_args(), protocol=2))
        assert mismatch["error"]["code"] == "protocol_mismatch"
        assert mismatch["error"]["fix"] == "upgrade rrun so both ends speak the same protocol"
        unknown = store.serve(make_request("not.registered", {}))
        malformed = store.serve({"request_id": "nope"})
        assert unknown["error"]["code"] == "bad_request"
        assert malformed["error"]["code"] == "bad_request"
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0


def test_hello_lists_operations_and_kind_read_has_no_commit_sequence(tmp_path):
    with Store(tmp_path / "store") as store:
        hello = store.serve(make_request("store.hello", {}))
        assert hello["result"]["operations"] == operation_list()
        assert {"name": "run.resolve", "kind": "read", "version": 1} in hello["result"]["operations"]
        assert {"name": "run.report", "kind": "read", "version": 1} in hello["result"]["operations"]
        for op, kind in (("clean.context", "read"), ("clean.begin", "write"), ("clean.finish", "write")):
            assert {"name": op, "kind": kind, "version": 1} in hello["result"]["operations"]
        for op, kind in (
            ("transfer.open", "read"),
            ("transfer.request", "write"),
            ("transfer.attempt", "write"),
            ("transfer.final", "write"),
            ("transfer.takeover", "write"),
        ):
            assert {"name": op, "kind": kind, "version": 1} in hello["result"]["operations"]
        assert hello["result"]["store_id"] == store.store_id
        policy = store.serve(make_request("kinds.effective", {"kind": "production"}))
        assert policy["result"] == {
            "kind": "production",
            "expect_required": True,
            "suggest_clean_after_days": 14,
            "record_days": None,
        }
        assert "commit_seq" not in hello
        assert "commit_seq" not in policy
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0


def test_project_registration_key_conflict_and_same_id_are_idempotent(tmp_path):
    with Store(tmp_path / "store") as store:
        first = store.serve(make_request("project.register", register_args()))
        same = store.serve(make_request("project.register", register_args()))
        conflict = store.serve(make_request("project.register", register_args(project_id="b" * 32)))
        assert first["result"]["created"] is True
        assert same["result"]["created"] is False
        assert conflict["error"]["code"] == "project_key_taken"
        assert store.connection.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


def test_agent_model_fills_only_when_first_reported(tmp_path):
    with Store(tmp_path / "store") as store:
        first_actor = {
            "kind": "agent",
            "user": "alice",
            "tool": "new-tool-name",
            "session": "session-1",
        }
        store.serve(make_request("project.register", register_args(), actor=first_actor))
        store.serve(
            make_request(
                "project.register",
                register_args(project_id="b" * 32, key="beta"),
                actor={**first_actor, "model": "model-one"},
            )
        )
        store.serve(
            make_request(
                "project.register",
                register_args(project_id="c" * 32, key="gamma"),
                actor={**first_actor, "model": "model-two"},
            )
        )
        row = store.connection.execute("SELECT kind, tool, model FROM actors").fetchone()
        assert tuple(row) == ("agent", "new-tool-name", "model-one")
        assert store.connection.execute("SELECT COUNT(*) FROM actors").fetchone()[0] == 1


def test_unidentified_actor_defaults_to_script_for_client_host(tmp_path):
    with Store(tmp_path / "store") as store:
        store.serve(make_request("project.register", register_args(), actor={}))
        row = store.connection.execute("SELECT kind, host FROM actors").fetchone()
        assert tuple(row) == ("script", "workstation-one")


def test_unreadable_host_identity_is_stored_as_local_identity(tmp_path):
    with Store(tmp_path / "store") as store:
        store.serve(
            make_request(
                "project.register",
                register_args(),
                client={"client_id": "client-local", "host_id": None},
                actor={},
            )
        )
        client = store.connection.execute("SELECT host_id FROM clients WHERE client_id = 'client-local'").fetchone()
        actor = store.connection.execute("SELECT kind, host FROM actors").fetchone()
        assert client["host_id"] is None
        assert tuple(actor) == ("script", None)
        store.serve(
            make_request(
                "project.register",
                register_args(project_id="b" * 32, key="beta"),
                client={"client_id": "client-local", "host_id": "workstation-one"},
                actor={},
            )
        )
        client = store.connection.execute("SELECT host_id FROM clients WHERE client_id = 'client-local'").fetchone()
        assert client["host_id"] == "workstation-one"


def test_manifest_put_writes_codec_bytes_and_is_idempotent(tmp_path):
    entries = [
        {"path": "output", "type": "dir"},
        {
            "path": "output/result.csv",
            "type": "file",
            "size": 3,
            "sha256": "a" * 64,
            "exec": False,
        },
    ]
    compressed = endpoint_manifest.encode_manifest(entries)
    digest = manifest_digest(entries)
    args = {
        "digest": digest,
        "file_count": 2,
        "byte_total": 3,
        "role": "seal",
        "manifest_b64": base64.b64encode(compressed).decode("ascii"),
    }
    with Store(tmp_path / "store") as store:
        request = make_request("manifest.put", args)
        first = store.serve(request)
        assert first["ok"]
        stored = store.manifest_dir / digest[:2] / (digest + ".jsonl.gz")
        assert stored.read_bytes() == compressed
        assert store.connection.execute("PRAGMA foreign_key_check").fetchall() == []
        before = counts(store.connection)
        assert store.serve(request) == first
        assert counts(store.connection) == before
        second = store.serve(make_request("manifest.put", args))
        assert second["result"]["created"] is False
        assert store.connection.execute("SELECT COUNT(*) FROM manifests").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


@pytest.mark.parametrize("reuse", [False, True])
def test_manifest_write_syncs_directory_entries(tmp_path, monkeypatch, reuse):
    root = tmp_path / "manifests"
    root.mkdir()
    digest = manifest_digest([])
    encoded = endpoint_manifest.encode_manifest([])
    if reuse:
        write_manifest_file(root, digest, encoded)
    synced = []
    fsync = os.fsync

    def record_fsync(fd):
        synced.append(os.fstat(fd))
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record_fsync)
    destination = write_manifest_file(root, digest, encoded)

    assert any(os.path.samestat(destination.parent.stat(), info) for info in synced)
    if not reuse:
        assert any(os.path.samestat(root.stat(), info) for info in synced)


def test_manifest_digest_mismatch_is_a_stored_rejection(tmp_path):
    compressed = endpoint_manifest.encode_manifest([])
    request = make_request(
        "manifest.put",
        {
            "digest": "f" * 64,
            "file_count": 0,
            "byte_total": 0,
            "role": "snapshot",
            "manifest_b64": base64.b64encode(compressed).decode("ascii"),
        },
    )
    with Store(tmp_path / "store") as store:
        rejected = store.serve(request)
        assert rejected["error"]["code"] == "manifest_digest_mismatch"
        assert rejected["commit_seq"] == 1
        assert store.connection.execute("SELECT outcome FROM requests").fetchone()[0] == "rejected"
        assert store.connection.execute("SELECT COUNT(*) FROM manifests").fetchone()[0] == 0
        assert store.serve(request) == rejected


def test_same_manifest_can_serve_snapshot_and_seal_roles(tmp_path):
    compressed = endpoint_manifest.encode_manifest([])
    digest = manifest_digest([])
    common = {
        "digest": digest,
        "file_count": 0,
        "byte_total": 0,
        "manifest_b64": base64.b64encode(compressed).decode("ascii"),
    }
    with Store(tmp_path / "store") as store:
        store.serve(make_request("manifest.put", {**common, "role": "snapshot"}))
        store.serve(make_request("manifest.put", {**common, "role": "seal"}))
        roles = store.connection.execute(
            "SELECT role FROM manifest_roles WHERE digest = ? ORDER BY role", (digest,)
        ).fetchall()
        assert [row[0] for row in roles] == ["seal", "snapshot"]


def test_store_stats_read_operation(tmp_path):
    with Store(tmp_path / "store") as store:
        assert store.serve(make_request("project.register", register_args()))["ok"]
        reply = store.serve(make_request("store.stats", {}))
        assert reply["ok"]
        assert reply["result"]["tables"]["projects"] == 1
        assert reply["result"]["database_bytes"] > 0
        assert reply["result"]["manifest_files"] == 0
        assert reply["result"]["manifest_bytes"] == 0
        assert store.serve(make_request("store.stats", {"bad": True}))["error"]["code"] == "bad_request"


def test_store_stats_counts_a_single_read_snapshot(tmp_path):
    path = tmp_path / "store"
    with Store(path) as reader, Store(path) as writer:
        commits = []

        def commit_between_counts(statement):
            if statement == 'SELECT COUNT(*) FROM "projects"':
                commits.append(writer.serve(make_request("project.register", register_args())))

        reader.connection.set_trace_callback(commit_between_counts)
        reply = reader.serve(make_request("store.stats", {}))
        reader.connection.set_trace_callback(None)

        assert len(commits) == 1 and commits[0]["ok"]
        assert reply["ok"]
        assert reply["result"]["tables"]["actors"] == reply["result"]["tables"]["projects"] == 0
        assert reader.connection.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 1
        assert not reader.connection.in_transaction


def test_project_get_returns_registration_and_actor_or_not_found(tmp_path):
    with Store(tmp_path / "store") as store:
        request = make_request("project.register", register_args())
        assert store.serve(request)["ok"]
        result = store.serve(make_request("project.get", {"project_id": "a" * 32}))["result"]
        assert result == {
            "project_id": "a" * 32,
            "key": "alpha",
            "registered_at": request["observed_at"],
            "actor": {
                "kind": "person",
                "user": "alice",
                "host": "workstation-one",
                "tool": None,
                "session": None,
                "model": None,
            },
        }
        assert (
            store.serve(make_request("project.get", {"project_id": "b" * 32}))["error"]["code"] == "project_not_found"
        )
        assert store.serve(make_request("project.get", {}))["error"]["code"] == "bad_request"
        assert store.serve(make_request("store.stats", {"project_id": "a" * 32}))["error"]["code"] == "bad_request"
