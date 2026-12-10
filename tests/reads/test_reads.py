# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Saved-state inspection contracts."""

from datetime import datetime, timedelta, timezone
import uuid

import pytest

from rrun.store import Store
from rrun.store.schema import format_time


def request(operation, args):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": operation,
        "client": {"client_id": "test", "host_id": "test"},
        "actor": {"kind": "person", "user": "alice"},
        "observed_at": format_time(),
        "args": args,
    }


def query(store, operation, args):
    reply = store.serve(request(operation, args))
    assert reply["ok"], reply
    return reply["result"]


@pytest.fixture
def seeded(tmp_path):
    with Store(tmp_path / "store") as store:
        db = store.connection
        actor = db.execute("INSERT INTO actors (kind,user) VALUES ('person','alice')").lastrowid
        project = "a" * 32
        now = datetime.now(timezone.utc).replace(microsecond=0)
        db.execute("INSERT INTO projects VALUES (?, 'alpha', ?, ?)", (project, format_time(now), actor))
        for i in range(5):
            at = format_time(now - timedelta(days=i))
            run = "alpha/20260101T0000Z-{:06x}".format(i)
            db.execute(
                "INSERT INTO runs (run_id,project_id,runname,kind,label,registered_at,submitted_by,site_key,"
                "launch_state,jobs_state,launch_changed_at,jobs_changed_at,outputs_changed_at,"
                "retrieval_changed_at,site_data_changed_at) VALUES (?,?,?,'probe',?,?,?,?,'submitted',?,?,?,?,?,?)",
                (
                    run,
                    project,
                    run.split("/")[1],
                    "label" + str(i),
                    at,
                    actor,
                    "site" + str(i % 2),
                    "running" if i % 2 else "unknown",
                    at,
                    at,
                    at,
                    at,
                    at,
                ),
            )
            db.execute(
                "INSERT INTO jobs (run_id,job_name,ordinal,role,outcome,first_unknown_at,observed_at) "
                "VALUES (?,'job',0,'payload',?,?,?)",
                (
                    run,
                    "unknown" if i % 2 == 0 else "running",
                    format_time(now - timedelta(days=20)) if i % 2 == 0 else None,
                    at,
                ),
            )
        db.commit()
        yield store


def test_filters_and_summary(seeded):
    assert len(query(seeded, "runs.list", {"all": True})["items"]) == 5
    for filters, expected in [
        ({"site": "site1"}, 2),
        ({"project": "alpha"}, 5),
        ({"state": "running"}, 2),
        ({"kind": "probe"}, 5),
        ({"label": "label0"}, 1),
        ({"mine": "alice"}, 5),
        ({"mine": "bob"}, 0),
        ({"stuck": True}, 3),
    ]:
        assert len(query(seeded, "runs.list", {"all": True, **filters})["items"]) == expected
    result = query(seeded, "runs.summary", {})
    assert result["headlines"] == {"unknown": 3, "running": 2}
    assert result["attention"]["unknown"] == 3
    assert result["attention"]["stuck_jobs"] == 3


def test_stable_paging_with_insert(seeded):
    first = query(seeded, "runs.list", {"all": True, "limit": 2})
    db = seeded.connection
    original = db.execute("SELECT * FROM runs ORDER BY registered_at DESC LIMIT 1").fetchone()
    columns = list(original.keys())
    values = list(original)
    values[columns.index("run_id")] = "alpha/20260101T0000Z-fffffe"
    values[columns.index("runname")] = "20260101T0000Z-fffffe"
    db.execute("INSERT INTO runs (" + ",".join(columns) + ") VALUES (" + ",".join("?" for _ in columns) + ")", values)
    db.commit()
    ids = [x["run_id"] for x in first["items"]]
    cursor = first["cursor"]
    while cursor:
        page = query(seeded, "runs.list", {"all": True, "limit": 2, "cursor": cursor})
        ids.extend(x["run_id"] for x in page["items"])
        cursor = page["cursor"]
    assert len(ids) == len(set(ids)) == 5


def test_show_contract_and_paged_evidence(seeded):
    handle = "alpha/20260101T0000Z-000000"
    result = query(seeded, "run.show", {"handle": handle})
    # Commands/Reads and Records and States: five facts, headline and evidence.
    assert {"run", "facts", "headline", "headline_reason", "resources", "evidence"} <= result.keys()
    assert set(result["facts"]) == {"launch", "jobs", "outputs", "retrieval", "site_data"}
    assert result["evidence"] == {"jobs_count": 1, "tasks_count": 0, "events_count": 0}
    # Commands/Reads, Moving Files, Store, Backup and Removal, People, Scripts and Agents.
    assert {
        "retrieval_location",
        "mover",
        "transfer_attempt_ids",
        "cleanup_blockers",
        "pin",
        "notes",
        "next",
    } <= result.keys()
    assert result["retrieval_location"] is None
    assert set(result["mover"]) == {"snapshot", "retrieval"}
    assert set(result["transfer_attempt_ids"]) == {"snapshot", "retrieval", "all"}
    assert result["resources"] == []
    assert set(result["facts"]["outputs"]) == {"state", "digest", "expectations"}
    assert set(result["facts"]["retrieval"]) == {"state", "seal_digest"}
    assert len(query(seeded, "run.jobs", {"handle": handle})["items"]) == 1
    assert query(seeded, "run.events", {"handle": handle})["items"] == []
    assert query(seeded, "run.manifest", {"handle": handle})["items"] == []


def test_reads_never_open_site_session(seeded, monkeypatch):
    from rrun.common.session import Session

    def forbidden(*args, **kwargs):
        raise AssertionError("read opened a site session")

    monkeypatch.setattr(Session, "open", forbidden)
    handle = "alpha/20260101T0000Z-000000"
    for op, args in (
        ("runs.list", {}),
        ("runs.summary", {}),
        ("run.show", {"handle": handle}),
        ("run.jobs", {"handle": handle}),
        ("run.events", {"handle": handle}),
        ("run.manifest", {"handle": handle}),
    ):
        query(seeded, op, args)


def test_recent_finished_and_since(seeded):
    at = format_time(datetime.now(timezone.utc) - timedelta(days=20))
    seeded.connection.execute(
        "UPDATE runs SET jobs_state='failed', registered_at=?, jobs_changed_at=?, outputs_changed_at=?, "
        "launch_changed_at=? WHERE label='label0'",
        (at, at, at, at),
    )
    seeded.connection.commit()
    assert len(query(seeded, "runs.list", {})["items"]) == 4
    assert len(query(seeded, "runs.list", {"all": True})["items"]) == 5
    since = format_time(datetime.now(timezone.utc) - timedelta(days=2, hours=12))
    assert len(query(seeded, "runs.list", {"all": True, "since": since})["items"]) == 2


def test_paged_manifest_and_jobs(seeded):
    from rrun.endpoint.manifest import encode_manifest, manifest_digest
    from rrun.store.manifests import write_manifest_file

    db = seeded.connection
    run = "alpha/20260101T0000Z-000000"
    items = [{"path": "a", "type": "dir"}, {"path": "b", "type": "dir"}]
    digest = manifest_digest(items)
    compressed = encode_manifest(items)
    write_manifest_file(seeded.manifest_dir, digest, compressed)
    now = format_time()
    db.execute("INSERT INTO manifests VALUES (?,?,?,?,?)", (digest, 2, 0, len(compressed), now))
    db.execute(
        "INSERT INTO seals (run_id,seal_number,manifest_digest,sealed_at,file_count,byte_total,expectations_result) "
        "VALUES (?,1,?,?,2,0,'none')",
        (run, digest, now),
    )
    db.execute(
        "UPDATE runs SET outputs_state='sealed',current_seal_number=1,current_seal_digest=?,"
        "expectations_state='none',retrieval_seal_number=1,retrieval_seal_digest=? WHERE run_id=?",
        (digest, digest, run),
    )
    db.execute("INSERT INTO jobs (run_id,job_name,ordinal,role) VALUES (?,'second',1,'payload')", (run,))
    db.commit()
    for view in ("manifest", "jobs"):
        first = query(seeded, "run." + view, {"handle": run, "limit": 1})
        second = query(seeded, "run." + view, {"handle": run, "limit": 1, "cursor": first["cursor"]})
        assert len(first["items"]) == len(second["items"]) == 1
        assert first["items"] != second["items"]
        assert second["cursor"] is None


def test_command_does_not_flush_or_create_client_state(seeded, monkeypatch):
    from types import SimpleNamespace
    from rrun.client.client import Client
    from rrun.commands import reads

    def forbidden(*args, **kwargs):
        raise AssertionError("read constructed or flushed a durable client")

    monkeypatch.setattr(Client, "__init__", forbidden)
    monkeypatch.setattr(Client, "flush", forbidden)
    config = SimpleNamespace(values={"store": {"home": "local"}, "observe": {"unknown_poll_days": 14}})
    monkeypatch.setattr(reads, "load_ledger_config", lambda: config)
    monkeypatch.setattr(reads, "expanded_store_path", lambda _: seeded.path)
    monkeypatch.setattr(reads, "store_config", lambda _: None)
    before = seeded.connection.total_changes
    args = SimpleNamespace(
        **{
            "actor": None,
            "project": None,
            "site": None,
            "state": None,
            "kind": None,
            "label": None,
            "since": None,
            "stuck": False,
            "all": False,
            "limit": 50,
            "cursor": None,
            "mine": False,
        }
    )
    assert len(reads.ls(args)["items"]) == 5
    assert seeded.connection.total_changes == before


def test_array_evidence_is_paged_with_jobs(seeded):
    db = seeded.connection
    run = "alpha/20260101T0000Z-000000"
    for index in range(8):
        db.execute("INSERT INTO tasks (run_id,job_name,task_index,outcome) VALUES (?,'job',?,'running')", (run, index))
    db.commit()
    records = []
    cursor = None
    while True:
        page = query(seeded, "run.jobs", {"handle": run, "limit": 2, "cursor": cursor})
        assert len(page["items"]) <= 2
        records.extend(page["items"])
        cursor = page["cursor"]
        if cursor is None:
            break
    assert [(record["record_type"], record["task_index"]) for record in records] == [("job", -1)] + [
        ("task", i) for i in range(8)
    ]


def test_cleanup_blocker_state(seeded):
    run = "alpha/20260101T0000Z-000000"
    blockers = query(seeded, "run.show", {"handle": run})["cleanup_blockers"]
    assert "writers_not_stopped" in blockers
    assert "retrieval_incomplete" in blockers
    assert {
        "blocker": "manifest_off_disk_unconfirmed",
        "state": None,
        "note": "not evaluated until store-ops (R3)",
    } in blockers


def test_list_and_evidence_keyset_queries_are_bounded(seeded, monkeypatch):
    import rrun.store.handlers.reads as reads

    def forbidden(*args, **kwargs):
        raise AssertionError("paged view materialized all runs")

    monkeypatch.setattr(reads, "saved_runs", forbidden)
    statements = []
    seeded.connection.set_trace_callback(statements.append)
    try:
        for op, args in [
            ("runs.list", {"all": True}),
            ("run.jobs", {"handle": "alpha/20260101T0000Z-000000"}),
            ("run.events", {"handle": "alpha/20260101T0000Z-000000"}),
        ]:
            query(seeded, op, {**args, "limit": 1})
    finally:
        seeded.connection.set_trace_callback(None)
    assert sum("LIMIT 2" in statement for statement in statements) >= 3


def test_events_keyset_with_inserts(seeded):
    db = seeded.connection
    run = "alpha/20260101T0000Z-000000"
    req = request("project.register", {"project_id": "b" * 32, "key": "beta"})
    assert seeded.serve(req)["ok"]
    actor = db.execute("SELECT submitted_by FROM runs WHERE run_id=?", (run,)).fetchone()[0]
    for _ in range(4):
        db.execute(
            "INSERT INTO events (event_id,request_id,run_id,at,actor_id,kind) VALUES (?,?,?,?,?,?)",
            (str(uuid.uuid4()), req["request_id"], run, format_time(), actor, "test"),
        )
    db.commit()
    first = query(seeded, "run.events", {"handle": run, "limit": 2})
    db.execute(
        "INSERT INTO events (event_id,request_id,run_id,at,actor_id,kind) VALUES (?,?,?,?,?,?)",
        (str(uuid.uuid4()), req["request_id"], run, format_time(), actor, "test"),
    )
    db.commit()
    cursors = [item["cursor"] for item in first["items"]]
    cursor = first["cursor"]
    while cursor:
        page = query(seeded, "run.events", {"handle": run, "limit": 2, "cursor": cursor})
        cursors.extend(item["cursor"] for item in page["items"])
        cursor = page["cursor"]
    assert len(cursors) == len(set(cursors)) == 5
    assert cursors == sorted(cursors)


def test_manifest_pages_do_not_decode_entire_file(seeded, monkeypatch):
    import rrun.endpoint.manifest as codec
    from rrun.store.manifests import write_manifest_file

    db = seeded.connection
    run = "alpha/20260101T0000Z-000000"
    entries = [{"path": "dir{:05d}".format(i), "type": "dir"} for i in range(1200)]
    digest = codec.manifest_digest(entries)
    encoded = codec.encode_manifest(entries)
    write_manifest_file(seeded.manifest_dir, digest, encoded)
    now = format_time()
    db.execute("INSERT INTO manifests VALUES (?,?,?,?,?)", (digest, len(entries), 0, len(encoded), now))
    db.execute(
        "INSERT INTO seals (run_id,seal_number,manifest_digest,sealed_at,file_count,byte_total,expectations_result) "
        "VALUES (?,1,?,?,?,0,'none')",
        (run, digest, now, len(entries)),
    )
    db.execute(
        "UPDATE runs SET outputs_state='sealed',current_seal_number=1,current_seal_digest=?,"
        "expectations_state='none',retrieval_seal_number=1,retrieval_seal_digest=? WHERE run_id=?",
        (digest, digest, run),
    )
    db.commit()

    def forbidden(*args, **kwargs):
        raise AssertionError("decoded the entire manifest")

    monkeypatch.setattr(codec, "decode_manifest", forbidden)
    page = query(seeded, "run.manifest", {"handle": run, "limit": 3})
    assert [row["path"] for row in page["items"]] == ["dir00000", "dir00001", "dir00002"]
    next_page = query(seeded, "run.manifest", {"handle": run, "limit": 3, "cursor": page["cursor"]})
    assert next_page["items"][0]["path"] == "dir00003"


def test_jobs_keyset_with_inserts(seeded):
    db = seeded.connection
    run = "alpha/20260101T0000Z-000000"
    for index in range(4):
        db.execute("INSERT INTO tasks (run_id,job_name,task_index,outcome) VALUES (?,'job',?,'running')", (run, index))
    db.commit()
    first = query(seeded, "run.jobs", {"handle": run, "limit": 2})
    db.execute("INSERT INTO tasks (run_id,job_name,task_index,outcome) VALUES (?,'job',4,'running')", (run,))
    db.commit()
    rows = first["items"]
    cursor = first["cursor"]
    while cursor:
        page = query(seeded, "run.jobs", {"handle": run, "limit": 2, "cursor": cursor})
        rows.extend(page["items"])
        cursor = page["cursor"]
    assert [(row["record_type"], row["task_index"]) for row in rows] == [("job", -1)] + [("task", i) for i in range(5)]


def test_sql_headline_matches_all_valid_facts(seeded):
    from itertools import product

    from rrun.model.facts import (
        JOB_STATES,
        LAUNCH_STATES,
        SITE_DATA_STATES,
        OutputsFact,
        RetrievalFact,
        RunFacts,
        headline,
    )
    from rrun.store.queries import inspection_runs_page

    db = seeded.connection
    run = "alpha/20260101T0000Z-000000"
    digest = "b" * 64
    at = format_time()
    db.execute("INSERT INTO manifests VALUES (?, 0, 0, 20, ?)", (digest, at))
    db.execute("INSERT INTO manifest_roles VALUES (?, 'seal')", (digest,))
    db.execute(
        "INSERT INTO seals (run_id, seal_number, manifest_digest, sealed_at, file_count, "
        "byte_total, expectations_result) VALUES (?, 1, ?, ?, 0, 0, 'met')",
        (run, digest, at),
    )
    db.commit()
    db.execute("BEGIN")
    outputs = [("open", None, None, "none")] + [
        ("sealed", digest, expectation, retrieval)
        for expectation in ("met", "unmet", "none")
        for retrieval in ("none", "partial", "complete", "not_needed")
    ]
    for launch, jobs, site, (output, seal, expectation, retrieval) in product(
        LAUNCH_STATES, JOB_STATES, SITE_DATA_STATES, outputs
    ):
        db.execute(
            "UPDATE runs SET launch_state=?, abandon_reason=?, jobs_state=?, site_data_state=?, outputs_state=?, "
            "current_seal_number=?, current_seal_digest=?, expectations_state=?, retrieval_state=?, "
            "retrieval_seal_number=?, retrieval_seal_digest=? WHERE run_id=?",
            (
                launch,
                "reason" if launch == "abandoned" else None,
                jobs,
                site,
                output,
                1 if seal else None,
                seal,
                expectation,
                retrieval,
                1 if seal else None,
                seal,
                run,
            ),
        )
        facts = RunFacts(launch, jobs, OutputsFact(output, seal, expectation), RetrievalFact(retrieval, seal), site)
        result = inspection_runs_page(db, {"all": True, "label": "label0"}, at, at, None, 1)
        assert result[0]["headline"] == headline(facts)[0], facts
    db.rollback()


def test_resolve_last_is_store_wide_and_filterable(seeded):
    from rrun.store.queries import inspection_run, resolve_run

    db = seeded.connection
    first = inspection_run(db, "@last")
    actor = first["submitted_by"]
    other = "b" * 32
    at = "9999-01-01T00:00:00.000000Z"
    db.execute("INSERT INTO projects VALUES (?, 'beta', ?, ?)", (other, at, actor))
    original = db.execute("SELECT * FROM runs WHERE run_id=?", (first["run_id"],)).fetchone()
    columns = list(original.keys())
    values = list(original)
    for key, value in {
        "run_id": "beta/20260101T0000Z-ffffff",
        "project_id": other,
        "runname": "20260101T0000Z-ffffff",
        "registered_at": at,
    }.items():
        values[columns.index(key)] = value
    db.execute("INSERT INTO runs (" + ",".join(columns) + ") VALUES (" + ",".join("?" for _ in columns) + ")", values)
    db.commit()
    assert (
        resolve_run(db, "@last", None)["run"]["run_id"]
        == inspection_run(db, "@last")["run_id"]
        == values[columns.index("run_id")]
    )
    assert resolve_run(db, "@last", "a" * 32)["run"]["run_id"] == first["run_id"]
