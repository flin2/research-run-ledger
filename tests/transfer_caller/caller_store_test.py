# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Transfer request transactions and client ownership."""

import uuid

import pytest

from rrun.store import Store
from rrun.store.schema import format_time


def req(op, args, client="one", host="host-one"):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": client, "host_id": host},
        "actor": {"kind": "person", "user": "tester"},
        "observed_at": format_time(),
        "args": args,
    }


@pytest.fixture
def store(tmp_path):
    with Store(tmp_path / "store") as db:
        assert db.serve(req("project.register", {"project_id": "a" * 32, "key": "alpha"}))["ok"]
        conn = db.connection
        actor = conn.execute("SELECT registered_by FROM projects").fetchone()[0]
        at = format_time()
        conn.execute(
            "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
            "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
            "VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
            ("alpha/run", "a" * 32, "run", at, actor, at, at, at, at, at),
        )
        yield db


def args():
    return {
        "run_id": "alpha/run",
        "purpose": "snapshot",
        "seal_number": None,
        "selection_digest": None,
        "source_path": "local:/source",
        "destination_path": "remote:/dest",
        "transfer_request_id": str(uuid.uuid4()),
    }


def test_reuse_refuse_and_takeover(store):
    first = args()
    created = store.serve(req("transfer.request", first))
    assert created["ok"], created
    reused = store.serve(req("transfer.request", args()))
    assert reused["result"]["request"]["transfer_request_id"] == first["transfer_request_id"]
    assert not reused["result"]["created"]
    attempt = store.serve(
        req("transfer.attempt", {"transfer_request_id": first["transfer_request_id"], "attempt_id": "attempt-1"})
    )
    assert attempt["ok"], attempt
    for host in ("host-one", "host-two"):
        refused = store.serve(req("transfer.request", args(), client="two-" + host, host=host))
        assert refused["error"]["code"] == "transfer_elsewhere"
        assert refused["error"]["details"] == {
            "host_id": "host-one",
            "client_id": "one",
            "transfer_request_id": first["transfer_request_id"],
            "attempt_id": "attempt-1",
        }
    second = args()
    taken = store.serve(req("transfer.takeover", {**second, "reason": "workstation unavailable"}, client="two"))
    assert taken["ok"], taken
    assert taken["result"]["superseded"] == first["transfer_request_id"]
    found = store.serve(
        req("transfer.open", {k: second[k] for k in ("run_id", "purpose", "seal_number", "selection_digest")})
    )
    assert found["result"]["request"]["transfer_request_id"] == second["transfer_request_id"]
    event = store.connection.execute("SELECT detail_json FROM events WHERE kind='transfer.takeover'").fetchone()
    assert "workstation unavailable" in event[0]
    done = store.serve(
        req(
            "transfer.final",
            {"transfer_request_id": second["transfer_request_id"], "outcome": "published"},
            client="two",
        )
    )
    assert done["result"]["request"]["final_at"] is not None
    assert store.serve(req("transfer.request", args(), client="two"))["result"]["created"]


def test_retrieval_seal_and_selection_identify_requests(store):
    conn = store.connection
    digest = "a" * 64
    at = format_time()
    conn.execute("INSERT INTO manifests VALUES (?, 0, 0, 0, ?)", (digest, at))
    for number in (1, 2):
        conn.execute(
            "INSERT INTO seals (run_id, seal_number, manifest_digest, sealed_at, file_count, byte_total, "
            "expectations_result) VALUES (?, ?, ?, ?, 0, 0, 'none')",
            ("alpha/run", number, digest, at),
        )
    keys = [(1, None), (1, "b" * 64), (1, "c" * 64), (2, None)]
    for seal, selection in keys:
        data = {**args(), "purpose": "retrieval", "seal_number": seal, "selection_digest": selection}
        reply = store.serve(req("transfer.request", data))
        assert reply["ok"] and reply["result"]["created"], reply
        same = store.serve(req("transfer.request", {**data, "transfer_request_id": str(uuid.uuid4())}))
        assert same["result"]["request"]["transfer_request_id"] == data["transfer_request_id"]
    assert conn.execute("SELECT count(*) FROM transfer_requests").fetchone()[0] == len(keys)


def test_unacknowledged_register_is_never_spooled(tmp_path):
    from rrun.client.client import Client
    from rrun.client.transport import Unreachable
    from rrun.codes import LedgerError

    class Offline:
        def send(self, request):
            raise Unreachable("offline")

    client = Client(tmp_path / "client", Offline(), {"kind": "person", "user": "tester"})
    for op in ("transfer.request", "transfer.attempt", "transfer.final", "transfer.takeover"):
        with pytest.raises(LedgerError) as error:
            client.write(op, {})
        assert error.value.code == "store_unreachable"
    assert client.spool.pending() == []


def test_stale_takeover_cannot_supersede_a_new_owner(store):
    first, second, stale = args(), args(), args()
    assert store.serve(req("transfer.request", first))["ok"]
    reason = {"reason": "first client unavailable", "expected_request_id": first["transfer_request_id"]}
    assert store.serve(req("transfer.takeover", {**second, **reason}, client="two"))["ok"]
    rejected = store.serve(req("transfer.takeover", {**stale, **reason}, client="three"))
    assert rejected["error"]["code"] == "transfer_elsewhere"
    assert rejected["error"]["details"]["transfer_request_id"] == second["transfer_request_id"]
    assert store.connection.execute("SELECT COUNT(*) FROM transfer_requests").fetchone()[0] == 2


def test_repeat_attempt_record_after_final(store):
    first = args()
    assert store.serve(req("transfer.request", first))["ok"]
    attempt = {"transfer_request_id": first["transfer_request_id"], "attempt_id": "attempt-1"}
    assert store.serve(req("transfer.attempt", attempt))["ok"]
    assert store.serve(
        req("transfer.final", {"transfer_request_id": first["transfer_request_id"], "outcome": "published"})
    )["ok"]
    assert store.serve(req("transfer.attempt", attempt))["ok"]
    assert not store.serve(req("transfer.attempt", {**attempt, "attempt_id": "attempt-2"}))["ok"]
