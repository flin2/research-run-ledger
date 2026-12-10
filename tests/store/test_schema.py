# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Frozen schema, store initialization, and configuration tests."""

from concurrent.futures import ThreadPoolExecutor
import re
import sqlite3
from threading import Barrier

import pytest

from rrun.codes import LedgerError
from rrun.model import facts
import rrun.store as store_module
from rrun.store import KindPolicy, Store, StoreConfig
from rrun.store.protocol import PROTOCOL_VERSION, operation_list
from rrun.store.queries import latest_commit_sequence, next_commit_sequence
from rrun.store.schema import SCHEMA_VERSION, format_time, parse_time, user_tables


EXPECTED_TABLES = {
    "meta",
    "clients",
    "actors",
    "requests",
    "projects",
    "runs",
    "run_repositories",
    "run_hostnames",
    "run_storage_places",
    "run_expectations",
    "run_specs",
    "jobs",
    "job_dependencies",
    "job_resources",
    "tasks",
    "snapshots",
    "snapshot_repositories",
    "snapshot_placements",
    "seals",
    "seal_unmet_patterns",
    "manifests",
    "manifest_roles",
    "manifest_copies",
    "retrievals",
    "retrieval_problems",
    "clean_targets",
    "clean_attestations",
    "checkpoint_deps",
    "payload_checks",
    "pins",
    "notes",
    "takeovers",
    "events",
    "notification_deliveries",
    "backups",
    "transfer_requests",
    "site_observations",
    "locks",
    "run_root_claims",
    "replay_window",
    "replay_window_skipped",
}


def test_schema_has_every_record_as_a_strict_table(tmp_path):
    with Store(tmp_path / "store") as store:
        tables = set(user_tables(store.connection))
        assert tables == EXPECTED_TABLES
        strict = {
            row["name"]: row["strict"]
            for row in store.connection.execute("SELECT name, strict FROM pragma_table_list")
            if row["name"] in tables
        }
        assert strict == {table: 1 for table in tables}
        assert store.connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert store.connection.execute("PRAGMA foreign_key_check").fetchall() == []


def test_schema_enumerations_match_frozen_model_words(tmp_path):
    expected = {
        "launch_state": facts.LAUNCH_STATES,
        "jobs_state": facts.JOB_STATES,
        "outputs_state": facts.OUTPUT_STATES,
        "expectations_state": facts.EXPECTATION_STATES,
        "retrieval_state": facts.RETRIEVAL_STATES,
        "site_data_state": facts.SITE_DATA_STATES,
    }
    with Store(tmp_path / "store") as store:
        sql = store.connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'runs'"
        ).fetchone()[0]
        for column, words in expected.items():
            match = re.search(r"\b{}\s+IN\s+\(([^)]*)\)".format(column), sql)
            assert match is not None, column
            actual = set(re.findall(r"'([^']+)'", match.group(1)))
            assert actual == set(words), column


def test_json_text_columns_are_only_opaque_or_cache_content(tmp_path):
    allowed = {
        "reply_json",
        "detail_json",
        "transfer_receipt_json",
        "last_good_answer_json",
    }
    with Store(tmp_path / "store") as store:
        found = set()
        for table in user_tables(store.connection):
            for column in store.connection.execute("PRAGMA table_info({})".format(table)):
                name = column["name"]
                if column["type"].upper() == "TEXT" and "json" in name.lower():
                    found.add(name)
        assert found == allowed


def test_evidence_run_and_event_columns_match_the_model(tmp_path):
    with Store(tmp_path / "store") as store:
        connection = store.connection
        for table in ("jobs", "tasks"):
            columns = {row["name"]: row for row in connection.execute("PRAGMA table_info({})".format(table))}
            assert columns["exit_signal"]["type"] == "INTEGER"
            assert columns["exit_receipt"]["type"] == "INTEGER"
            assert columns["restart_number"]["type"] == "INTEGER"
            assert columns["restart_number"]["notnull"] == 0
            assert columns["restart_number"]["dflt_value"] is None
            assert columns["deleted"]["type"] == "INTEGER"
            assert columns["deleted"]["notnull"] == 1
            assert columns["deleted"]["dflt_value"] == "0"

        run_columns = {row["name"] for row in connection.execute("PRAGMA table_info(runs)")}
        assert {"scratch_place", "host_seen"} <= run_columns
        assert "submitted_host_id" not in run_columns

        manifest_columns = {row["name"] for row in connection.execute("PRAGMA table_info(manifests)")}
        assert "role" not in manifest_columns
        role_columns = {row["name"] for row in connection.execute("PRAGMA table_info(manifest_roles)")}
        assert role_columns == {"digest", "role"}

        transfer_columns = {row["name"]: row for row in connection.execute("PRAGMA table_info(transfer_requests)")}
        assert transfer_columns["host_id"]["notnull"] == 0

        event_columns = {row["name"]: row for row in connection.execute("PRAGMA table_info(events)")}
        assert event_columns["cursor"]["type"] == "INTEGER"
        assert event_columns["cursor"]["pk"] == 1
        assert event_columns["event_id"]["notnull"] == 1


def test_store_pragmas_metadata_and_versions(tmp_path):
    store_path = tmp_path / "store"
    store = Store(store_path)
    connection = store.connection
    assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert connection.execute("PRAGMA synchronous").fetchone()[0] == 2
    assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    meta = connection.execute("SELECT * FROM meta").fetchone()
    assert meta["schema_version"] == SCHEMA_VERSION
    assert len(meta["store_id"]) == 32
    assert store.store_id == meta["store_id"]
    reopened = Store(store_path)
    assert reopened.store_id == store.store_id
    reopened.close()
    store.close()

    with pytest.raises(LedgerError) as newer:
        with Store(store_path) as opened:
            opened.connection.execute("UPDATE meta SET schema_version = ? WHERE singleton = 1", (SCHEMA_VERSION + 1,))
        Store(store_path)
    assert newer.value.code == "store_schema_newer"


def test_older_store_is_refused_without_migration(tmp_path):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        store.connection.execute("UPDATE meta SET schema_version = 0 WHERE singleton = 1")
    with pytest.raises(LedgerError) as older:
        Store(store_path)
    assert older.value.code == "store_schema_older"
    assert "no migrations" in older.value.message


def test_concurrent_first_open_uses_one_store_id(tmp_path, monkeypatch):
    connected = Barrier(2, timeout=10)
    checked = Barrier(2, timeout=10)
    connect = Store._connect

    def connect_together(store, **kwargs):
        connection = connect(store, **kwargs)
        connected.wait()
        return connection

    def check_tables(connection):
        tables = user_tables(connection)
        # Give both openers the same empty view if discovery is outside the write transaction.
        if not connection.in_transaction:
            checked.wait()
        return tables

    def open_store(_):
        with Store(tmp_path / "store") as store:
            return store.store_id

    monkeypatch.setattr(Store, "_connect", connect_together)
    monkeypatch.setattr(store_module, "user_tables", check_tables)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first, second = executor.map(open_store, range(2))
    assert first == second


def test_time_format_is_fixed_width_utc_and_orderable():
    first = "2026-12-05T12:00:00.000001Z"
    second = "2026-12-05T12:00:00.000002Z"
    assert format_time(parse_time(first)) == first
    assert first < second
    with pytest.raises(ValueError):
        parse_time("2026-12-05T12:00:00Z")


def test_default_and_configured_kind_policies():
    config = StoreConfig(
        {
            "production": {"expect_required": False, "suggest_clean_after_days": 20},
            "custom": KindPolicy(True, 3, 90),
        }
    )
    assert config.effective_kinds()["production"] == {
        "expect_required": False,
        "suggest_clean_after_days": 20,
        "record_days": None,
    }
    assert config.effective_kinds()["validation"] == {
        "expect_required": False,
        "suggest_clean_after_days": 7,
        "record_days": None,
    }
    assert config.effective_kinds()["custom"]["record_days"] == 90


def test_operation_list_advertises_all_frozen_operations():
    assert PROTOCOL_VERSION == 1
    assert operation_list() == [
        {"name": "store.hello", "kind": "read", "version": 1},
        {"name": "transfer.open", "kind": "read", "version": 1},
        {"name": "notify.pending", "kind": "read", "version": 1},
        {"name": "run.resolve", "kind": "read", "version": 1},
        {"name": "run.submission", "kind": "read", "version": 1},
        {"name": "runs.list", "kind": "read", "version": 1},
        {"name": "run.show", "kind": "read", "version": 1},
        {"name": "run.report", "kind": "read", "version": 1},
        {"name": "run.jobs", "kind": "read", "version": 1},
        {"name": "run.events", "kind": "read", "version": 1},
        {"name": "events.since", "kind": "read", "version": 1},
        {"name": "run.manifest", "kind": "read", "version": 1},
        {"name": "runs.summary", "kind": "read", "version": 1},
        {"name": "observe.last", "kind": "read", "version": 1},
        {"name": "observe.jobs", "kind": "read", "version": 1},
        {"name": "reconcile.runs", "kind": "read", "version": 1},
        {"name": "reconcile.receipt_status", "kind": "read", "version": 1},
        {"name": "clean.context", "kind": "read", "version": 1},
        {"name": "clean.check", "kind": "read", "version": 1},
        {"name": "store.stats", "kind": "read", "version": 1},
        {"name": "project.get", "kind": "read", "version": 1},
        {"name": "kinds.effective", "kind": "read", "version": 1},
        {"name": "replay.status", "kind": "read", "version": 1},
        {"name": "manifest.release_check", "kind": "read", "version": 1},
        {"name": "observe.lock", "kind": "lease", "version": 1},
        {"name": "transfer.request", "kind": "write", "version": 1},
        {"name": "transfer.attempt", "kind": "write", "version": 1},
        {"name": "transfer.final", "kind": "write", "version": 1},
        {"name": "transfer.takeover", "kind": "write", "version": 1},
        {"name": "notify.claim", "kind": "write", "version": 1},
        {"name": "notify.record", "kind": "write", "version": 1},
        {"name": "observe.apply", "kind": "write", "version": 1},
        {"name": "project.register", "kind": "write", "version": 1},
        {"name": "manifest.put", "kind": "write", "version": 1},
        {"name": "manifest.release", "kind": "write", "version": 1},
        {"name": "seal.record", "kind": "write", "version": 1},
        {"name": "retrieval.record", "kind": "write", "version": 1},
        {"name": "reconcile.seal", "kind": "write", "version": 1},
        {"name": "reconcile.seal_job", "kind": "write", "version": 1},
        {"name": "reconcile.cleanup", "kind": "write", "version": 1},
        {"name": "clean.begin", "kind": "write", "version": 1},
        {"name": "clean.verify", "kind": "write", "version": 1},
        {"name": "clean.finish", "kind": "write", "version": 1},
        {"name": "replay.close", "kind": "write", "version": 1},
        {"name": "replay.offer", "kind": "write", "version": 1},
        {"name": "run.takeover", "kind": "write", "version": 1},
        {"name": "run.require_owner", "kind": "write", "version": 1},
        {"name": "run.note", "kind": "write", "version": 1},
        {"name": "run.pin", "kind": "write", "version": 1},
        {"name": "run.unpin", "kind": "write", "version": 1},
        {"name": "run.abandon", "kind": "write", "version": 1},
        {"name": "run.not_needed", "kind": "write", "version": 1},
        {"name": "run.cancel", "kind": "write", "version": 1},
        {"name": "run.alter", "kind": "write", "version": 1},
        {"name": "run.register", "kind": "write", "version": 1},
        {"name": "run.staged", "kind": "write", "version": 1},
        {"name": "run.placed", "kind": "write", "version": 1},
        {"name": "run.rundir", "kind": "write", "version": 1},
        {"name": "run.submitted", "kind": "write", "version": 1},
        {"name": "run.submit_unknown", "kind": "write", "version": 1},
        {"name": "resubmit.register", "kind": "write", "version": 1},
        {"name": "resubmit.record", "kind": "write", "version": 1},
    ]


def test_commit_sequence_query_is_next_after_stored_writes(tmp_path):
    with Store(tmp_path / "store") as store:
        assert latest_commit_sequence(store.connection) == 0
        assert next_commit_sequence(store.connection) == 1


@pytest.fixture
def sealed_run(tmp_path):
    with Store(tmp_path / "store") as store:
        connection = store.connection
        at = "2026-12-05T12:00:00.000000Z"
        project_id = "a" * 32
        digest = "b" * 64
        run_id = "alpha/20261205T1200Z-abcdef"
        connection.execute("BEGIN IMMEDIATE")
        actor_id = connection.execute(
            "INSERT INTO actors (kind, user, host) VALUES ('person', 'alice', 'host-one')"
        ).lastrowid
        connection.execute(
            "INSERT INTO projects (project_id, key, registered_at, registered_by) VALUES (?, 'alpha', ?, ?)",
            (project_id, at, actor_id),
        )
        connection.execute(
            "INSERT INTO manifests "
            "(digest, file_count, byte_total, compressed_size, arrival_at) "
            "VALUES (?, 0, 0, 20, ?)",
            (digest, at),
        )
        connection.execute("INSERT INTO manifest_roles (digest, role) VALUES (?, 'seal')", (digest,))
        connection.execute(
            "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
            "outputs_state, current_seal_number, current_seal_digest, expectations_state, "
            "retrieval_state, retrieval_seal_number, retrieval_seal_digest, launch_changed_at, "
            "jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
            "VALUES (?, ?, '20261205T1200Z-abcdef', 'validation', ?, ?, 'sealed', 1, ?, "
            "'none', 'none', 1, ?, ?, ?, ?, ?, ?)",
            (run_id, project_id, at, actor_id, digest, digest, at, at, at, at, at),
        )
        connection.execute(
            "INSERT INTO seals (run_id, seal_number, manifest_digest, sealed_at, file_count, "
            "byte_total, expectations_result) VALUES (?, 1, ?, ?, 0, 0, 'none')",
            (run_id, digest, at),
        )
        connection.execute("COMMIT")
        yield connection, run_id, project_id, digest, actor_id, at


def test_current_seal_and_retrieval_reference_the_same_ordered_seal(sealed_run):
    connection, run_id, *_ = sealed_run
    assert connection.execute("PRAGMA foreign_key_check").fetchall() == []

    connection.execute("BEGIN IMMEDIATE")
    connection.execute(
        "UPDATE runs SET current_seal_number = 2, retrieval_seal_number = 2 WHERE run_id = ?",
        (run_id,),
    )
    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("COMMIT")
    connection.execute("ROLLBACK")


@pytest.mark.parametrize("selection_digest", [None, "c" * 64])
def test_failed_retrieval_keeps_problem_paths_and_preserves_run_fact(sealed_run, selection_digest):
    connection, run_id, _, _, actor_id, at = sealed_run
    retrieval_fact = (
        "SELECT retrieval_state, retrieval_seal_number, retrieval_seal_digest, "
        "retrieval_changed_at FROM runs WHERE run_id = ?"
    )
    before = connection.execute(retrieval_fact, (run_id,)).fetchone()
    retrieval_id = connection.execute(
        "INSERT INTO retrievals (run_id, seal_number, kind, host_id, selection_digest, at, "
        "actor_id) VALUES (?, 1, 'failed', 'workstation-one', ?, ?, ?)",
        (run_id, selection_digest, at, actor_id),
    ).lastrowid
    problems = [("logs/job.log", "missing"), ("output/result.csv", "mismatched")]
    connection.executemany(
        "INSERT INTO retrieval_problems (retrieval_id, path, problem) VALUES (?, ?, ?)",
        [(retrieval_id, *problem) for problem in problems],
    )
    recorded = connection.execute(
        "SELECT path, problem FROM retrieval_problems WHERE retrieval_id = ? ORDER BY path",
        (retrieval_id,),
    )
    assert [tuple(row) for row in recorded] == problems
    assert connection.execute(retrieval_fact, (run_id,)).fetchone() == before
    assert connection.execute("PRAGMA foreign_key_check").fetchall() == []


def test_runs_with_one_snapshot_keep_independent_repository_commits(sealed_run):
    connection, first_run, project_id, digest, actor_id, at = sealed_run
    first_commit, second_commit = "a" * 40, "c" * 64
    first_directory = first_commit[:12] + "-" + digest[:12]
    connection.execute(
        "INSERT INTO snapshots (project_id, manifest_digest, directory_name, anchor_commit, "
        "file_count, byte_total, created_at) VALUES (?, ?, ?, ?, 0, 0, ?)",
        (project_id, digest, first_directory, first_commit, at),
    )
    connection.execute("UPDATE runs SET snapshot_digest = ? WHERE run_id = ?", (digest, first_run))
    second_run = "alpha/20261205T1200Z-fedcba"
    connection.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
        "snapshot_digest, launch_changed_at, jobs_changed_at, outputs_changed_at, "
        "retrieval_changed_at, site_data_changed_at) "
        "VALUES (?, ?, '20261205T1200Z-fedcba', 'validation', ?, ?, ?, ?, ?, ?, ?, ?)",
        (second_run, project_id, at, actor_id, digest, at, at, at, at, at),
    )
    connection.executemany(
        "INSERT INTO run_repositories (run_id, layout_path, commit_id) VALUES (?, 'anchor', ?)",
        [(first_run, first_commit), (second_run, second_commit)],
    )
    rows = connection.execute(
        "SELECT r.run_id, s.directory_name, repo.commit_id FROM runs r "
        "JOIN snapshots s ON s.project_id = r.project_id AND s.manifest_digest = r.snapshot_digest "
        "JOIN run_repositories repo ON repo.run_id = r.run_id "
        "WHERE repo.layout_path = 'anchor' ORDER BY r.run_id"
    )
    assert [tuple(row) for row in rows] == [
        (first_run, first_directory, first_commit),
        (second_run, first_directory, second_commit),
    ]


def test_transfer_requests_record_snapshot_and_selected_retrieval_scope(sealed_run):
    connection, run_id, _, _, _, at = sealed_run
    connection.execute(
        "INSERT INTO clients (client_id, first_seen_at, last_seen_at) VALUES ('client-1', ?, ?)",
        (at, at),
    )
    scopes = [
        ("snapshot", None, None, "/local/snapshot", "/remote/snapshot"),
        ("retrieval", 1, "c" * 64, "/remote/run", "/local/run.only-cccccccc"),
    ]
    connection.executemany(
        "INSERT INTO transfer_requests (transfer_request_id, run_id, purpose, seal_number, "
        "selection_digest, source_path, destination_path, issuing_client_id, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 'client-1', ?)",
        [(str(index), run_id, *scope, at) for index, scope in enumerate(scopes)],
    )
    rows = connection.execute(
        "SELECT purpose, seal_number, selection_digest, source_path, destination_path "
        "FROM transfer_requests WHERE run_id = ? ORDER BY transfer_request_id",
        (run_id,),
    )
    assert [tuple(row) for row in rows] == scopes
    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("UPDATE transfer_requests SET seal_number = 2 WHERE purpose = 'retrieval'")
