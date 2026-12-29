# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Cleanup eligibility against the real store schema."""

import sqlite3

import pytest

from rrun.store import StoreConfig
from rrun.store.offdisk import qualifying_copies
from rrun.store.handlers import clean
from rrun.store.schema import create_schema

AT = "2026-12-06T00:00:00.000000Z"
DIGEST = "a" * 64


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr("rrun.store.offdisk.host_identity", lambda: "store-host")
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    create_schema(db, store_id="a" * 32, created_at=AT)
    db.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
        "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at, "
        "outputs_state, current_seal_number, current_seal_digest, expectations_state, retrieval_state, "
        "retrieval_seal_number, retrieval_seal_digest, site_data_state) "
        "VALUES ('r', 'p', 'r', 'k', ?, 1, ?, ?, ?, ?, ?, 'sealed', 1, ?, 'none', 'complete', 1, ?, 'present')",
        (AT, AT, AT, AT, AT, AT, DIGEST, DIGEST),
    )
    db.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome, scheduler_job_id) "
        "VALUES ('r', 'job', 0, 'payload', 'succeeded', '42')"
    )
    db.execute(
        "INSERT INTO manifest_copies (digest, location_kind, location, host_id) VALUES (?, 'fetched', '/x', 'remote')",
        (DIGEST,),
    )
    yield db
    db.close()


def codes(db, **overrides):
    kwargs = dict(
        actor_id=1,
        takeover=None,
        attest_required=False,
        attestation=None,
        observation={
            "observed_at": AT,
            "site": None,
            "scheduler": "slurm",
            "complete": True,
            "job_ids": [["job", "42"]],
            "executions": [],
        },
        scratch_issues=[],
        now=AT,
    )
    kwargs.update(overrides)
    return {item["code"] for item in clean.blockers(db, "r", **kwargs)}


def test_safe_baseline_and_evidence(db):
    assert codes(db) == set()
    assert codes(db, observation=None) == {"clean_writers_active"}
    assert codes(db, scratch_issues=["scratch is pending"]) == {"clean_writers_active"}
    db.execute("UPDATE jobs SET outcome = 'running'")
    assert codes(db) == {"clean_writers_active"}
    # An attestation never overrides a job that stored facts still show active.
    assert codes(db, attest_required=True, attestation="stopped") == {"clean_writers_active"}
    assert codes(db, attestation="stopped") == {"clean_attestation_unavailable", "clean_writers_active"}
    db.execute("UPDATE jobs SET outcome = 'succeeded'")
    assert codes(db, attest_required=True, attestation="stopped", observation=None) == set()


def test_attestation_covers_only_unconfirmed_scheduler_recovery(db):
    options = {"attest_required": True, "attestation": "checked writers", "observation": None}
    recovery = "42.r0: scheduler cannot confirm scratch recovery"
    assert codes(db, scratch_issues=[recovery], **options) == set()
    assert codes(db, attest_required=True, observation=None, scratch_issues=[recovery]) == {"clean_writers_active"}
    for issue in ("outside scratch owner record differs", "scratch contains a symlink or mount", "owner is missing"):
        assert codes(db, scratch_issues=[recovery, f"42.r0: {issue}"], **options) == {"clean_writers_active"}
    db.execute("UPDATE jobs SET outcome='running'")
    assert codes(db, scratch_issues=[recovery], **options) == {"clean_writers_active"}


def test_retrieval_and_partial(db):
    db.execute("UPDATE runs SET retrieval_state = 'none'")
    assert codes(db) == {"clean_not_retrieved"}
    db.execute("UPDATE runs SET retrieval_state = 'partial'")
    assert codes(db) == {"clean_not_retrieved"}
    db.execute(
        "INSERT INTO retrievals (run_id, seal_number, kind, selection_digest, at, actor_id, rest_disposition) "
        "VALUES ('r', 1, 'partial', ?, ?, 1, 'not_needed')",
        (DIGEST, AT),
    )
    assert codes(db) == set()


def test_rejected_array_without_scheduler_id_does_not_block_cleanup(db):
    db.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome, retry_of_job_name, array_spec, evidence_note) "
        "VALUES ('r', 'retry', 1, 'retry', 'cancelled', 'job', '1,2', 'scheduler rejected the resource request')"
    )
    observation = {
        "observed_at": AT,
        "site": None,
        "scheduler": "slurm",
        "complete": True,
        "job_ids": [["job", "42"], ["retry", None]],
        "executions": [],
    }
    assert codes(db, observation=observation) == set()
    db.execute("UPDATE jobs SET evidence_note=NULL WHERE job_name='retry'")
    assert codes(db, observation=observation) == {"clean_writers_active"}


def test_off_disk_copy_rules(db, monkeypatch):
    assert qualifying_copies(db, StoreConfig(), DIGEST)
    db.execute("UPDATE manifest_copies SET host_id = 'store-host'")
    assert codes(db) == {"clean_manifest_on_store"}
    db.execute("UPDATE manifest_copies SET host_id = NULL")
    assert not qualifying_copies(db, StoreConfig(), DIGEST)
    db.execute("UPDATE manifest_copies SET host_id = 'remote', released_at = ?", (AT,))
    assert not qualifying_copies(db, StoreConfig(), DIGEST)
    db.execute("UPDATE manifest_copies SET released_at = NULL, location_kind = 'backup_target'")
    assert not qualifying_copies(db, StoreConfig(), DIGEST)
    db.execute("UPDATE manifest_copies SET location_kind = 'client_retained', verified_at = ?", (AT,))
    assert qualifying_copies(db, StoreConfig(), DIGEST)
    monkeypatch.setattr("rrun.store.offdisk.host_identity", lambda: None)
    assert not qualifying_copies(db, StoreConfig(), DIGEST)


def test_pin_and_site_and_owner(db):
    db.execute("INSERT INTO pins VALUES ('r', 1, ?, 'test')", (AT,))
    assert codes(db) == {"clean_pinned"}
    db.execute("DELETE FROM pins")
    db.execute("UPDATE runs SET site_data_state = 'missing'")
    assert codes(db) == {"clean_site_data_unavailable"}
    db.execute("UPDATE runs SET site_data_state = 'present'")
    assert codes(db, actor_id=2) == {"takeover_required"}
    assert codes(db, actor_id=2, takeover="reason") == set()


def test_open_outputs(db):
    db.execute(
        "UPDATE runs SET outputs_state='open', current_seal_number=NULL, current_seal_digest=NULL, "
        "expectations_state=NULL, retrieval_state='none', retrieval_seal_number=NULL, retrieval_seal_digest=NULL"
    )
    assert codes(db) == {"clean_outputs_open"}


def test_checkpoint_hold(db):
    db.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
        "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
        "VALUES ('reader', 'p', 'reader', 'k', ?, 1, ?, ?, ?, ?, ?)",
        (AT, AT, AT, AT, AT, AT),
    )
    db.execute("INSERT INTO checkpoint_deps VALUES ('reader', 'r', ?)", (AT,))
    assert codes(db) == {"clean_checkpoint_held"}
    db.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, outcome) "
        "VALUES ('reader', 'job', 0, 'payload', 'succeeded')"
    )
    assert codes(db) == set()
    db.execute("UPDATE jobs SET outcome = 'running' WHERE run_id = 'reader'")
    shown = {"released": ["reader"], "held": {}}
    # What the site showed counts for an abandoned run only.
    assert codes(db, readers=shown) == {"clean_checkpoint_held"}
    db.execute("UPDATE runs SET launch_state = 'abandoned', abandon_reason = 'test' WHERE run_id = 'reader'")
    assert codes(db) == {"clean_checkpoint_held"}
    assert codes(db, readers=shown) == set()
    (held,) = clean.blockers(
        db,
        "r",
        actor_id=1,
        takeover=None,
        attest_required=True,
        attestation="stopped",
        observation=None,
        scratch_issues=[],
        now=AT,
        readers={"released": [], "held": {"reader": "job job is in the queue as 7"}},
    )
    assert held["message"] == "checkpoint is held by: reader (abandoned: job job is in the queue as 7)"
    # Its own cleanup releases it too, and so do finished jobs.
    db.execute("UPDATE runs SET site_data_state = 'cleaned' WHERE run_id = 'reader'")
    assert codes(db) == set()
    db.execute("UPDATE runs SET site_data_state = 'present' WHERE run_id = 'reader'")
    db.execute("UPDATE jobs SET outcome = 'cancelled' WHERE run_id = 'reader'")
    assert codes(db) == set()


def test_observation_binds_exact_jobs_site_and_time(db):
    running = {
        "observed_at": AT,
        "site": None,
        "scheduler": "slurm",
        "complete": True,
        "job_ids": [["job", "42"]],
        "executions": [{"job_id": "42", "index": 2, "state": "running"}],
    }
    assert codes(db, observation=running) == {"clean_writers_active"}
    running["executions"].clear()
    assert codes(db, observation=running) == set()
    assert codes(db, observation=running, now="2026-12-06T00:03:00.000000Z") == {"clean_writers_active"}
    assert codes(db, observation={**running, "site": "elsewhere"}) == {"clean_writers_active"}
    db.execute("UPDATE jobs SET scheduler_job_id = '43'")
    assert codes(db, observation=running) == {"clean_writers_active"}
