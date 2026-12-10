# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Frozen SQLite schema for the ledger store."""

from datetime import datetime, timezone
import re
import sqlite3


SCHEMA_VERSION = 1
PROTOCOL_VERSION = 1
BUSY_TIMEOUT_MS = 5000


SCHEMA_SQL = r"""
-- Store, Backup and Removal: one store identity and its schema version.
CREATE TABLE meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    store_id TEXT NOT NULL CHECK (
        length(store_id) = 32 AND store_id NOT GLOB '*[^0-9a-f]*'
    ),
    created_at TEXT NOT NULL
) STRICT;

-- People, Scripts and Agents: state-directory clients and their machine identity.
CREATE TABLE clients (
    client_id TEXT PRIMARY KEY,
    -- Plan Decision 4: null means identity could not be read and counts as the store host.
    host_id TEXT,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL
) STRICT;

-- People, Scripts and Agents: one actor identity per kind, user, host, tool and session.
CREATE TABLE actors (
    actor_id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('person', 'agent', 'script', 'system')),
    user TEXT,
    host TEXT,
    tool TEXT,
    session TEXT,
    -- People, Scripts and Agents: a missing agent model can be filled later per session.
    model TEXT
) STRICT;
CREATE UNIQUE INDEX actors_identity ON actors (
    kind, COALESCE(user, ''), COALESCE(host, ''), COALESCE(tool, ''), COALESCE(session, '')
);

-- Store, Backup and Removal; rule 7: write acknowledgements and exact replay replies.
CREATE TABLE requests (
    request_id TEXT PRIMARY KEY,
    client_id TEXT NOT NULL REFERENCES clients(client_id),
    operation TEXT NOT NULL,
    -- Store, Backup and Removal: protocol version is stored separately from schema version.
    protocol_version INTEGER NOT NULL,
    received_at TEXT NOT NULL,
    -- Rule 7: preserve the client's observation time separately from store receipt time.
    client_observed_at TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('applied', 'rejected')),
    -- Store, Backup and Removal: retention may clear the exact reply without clearing identity.
    reply_json TEXT,
    -- Store, Backup and Removal; Gap 1: acknowledgement order survives restore and replay.
    commit_seq INTEGER NOT NULL UNIQUE CHECK (commit_seq > 0),
    -- Gap 1: replayed writes keep their old sequence instead of consuming a new one.
    replayed INTEGER NOT NULL DEFAULT 0 CHECK (replayed IN (0, 1))
) STRICT;

-- Identifiers and Site Layout: project identity is stable across clones and worktrees.
CREATE TABLE projects (
    project_id TEXT PRIMARY KEY CHECK (
        length(project_id) = 32 AND project_id NOT GLOB '*[^0-9a-f]*'
    ),
    key TEXT NOT NULL UNIQUE CHECK (
        length(key) BETWEEN 2 AND 40
        AND substr(key, 1, 1) GLOB '[a-z]'
        AND key NOT GLOB '*[^a-z0-9-]*'
        AND substr(key, -1, 1) <> '-'
        AND instr(key, '--') = 0
    ),
    registered_at TEXT NOT NULL,
    registered_by INTEGER NOT NULL REFERENCES actors(actor_id)
) STRICT;

-- Sealing Outputs; Store, Backup and Removal: immutable manifest bytes and measured totals.
CREATE TABLE manifests (
    digest TEXT PRIMARY KEY CHECK (
        length(digest) = 64 AND digest NOT GLOB '*[^0-9a-f]*'
    ),
    file_count INTEGER NOT NULL CHECK (file_count >= 0),
    byte_total INTEGER NOT NULL CHECK (byte_total >= 0),
    compressed_size INTEGER NOT NULL CHECK (compressed_size >= 0),
    arrival_at TEXT NOT NULL
) STRICT;

-- Sealing Outputs: one manifest can have both roles when identical content is sealed twice.
CREATE TABLE manifest_roles (
    digest TEXT NOT NULL REFERENCES manifests(digest),
    role TEXT NOT NULL CHECK (role IN ('snapshot', 'seal')),
    PRIMARY KEY (digest, role)
) STRICT;

-- Store, Backup and Removal: copies used to prove a manifest survives off the store disk.
CREATE TABLE manifest_copies (
    copy_id INTEGER PRIMARY KEY,
    digest TEXT NOT NULL REFERENCES manifests(digest),
    location_kind TEXT NOT NULL CHECK (
        location_kind IN ('backup_target', 'client_retained', 'fetched')
    ),
    location TEXT NOT NULL,
    host_id TEXT,
    client_id TEXT REFERENCES clients(client_id),
    verified_at TEXT,
    released_at TEXT,
    UNIQUE (digest, location_kind, location, host_id, client_id)
) STRICT;
CREATE INDEX manifest_copies_digest ON manifest_copies (digest, released_at);

-- Moving Files; Identifiers and Site Layout: a project snapshot is named by manifest digest.
CREATE TABLE snapshots (
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    manifest_digest TEXT NOT NULL REFERENCES manifests(digest),
    directory_name TEXT NOT NULL,
    anchor_commit TEXT NOT NULL,
    file_count INTEGER NOT NULL CHECK (file_count >= 0),
    byte_total INTEGER NOT NULL CHECK (byte_total >= 0),
    created_at TEXT NOT NULL,
    PRIMARY KEY (project_id, manifest_digest),
    UNIQUE (project_id, directory_name)
) STRICT;

-- Gap 5; Moving Files: each committed repository keeps its relative anchor layout.
CREATE TABLE snapshot_repositories (
    project_id TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    layout_path TEXT NOT NULL,
    commit_id TEXT NOT NULL CHECK (
        length(commit_id) IN (40, 64) AND commit_id NOT GLOB '*[^0-9a-f]*'
    ),
    PRIMARY KEY (project_id, manifest_digest, layout_path),
    FOREIGN KEY (project_id, manifest_digest)
        REFERENCES snapshots(project_id, manifest_digest)
) STRICT;

-- Moving Files; Identifiers and Site Layout: a verified placement or its removal tombstone.
CREATE TABLE snapshot_placements (
    project_id TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    site_key TEXT NOT NULL,
    run_root TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('present', 'tombstoned', 'removed')),
    mover TEXT,
    transfer_attempt_id TEXT,
    placed_at TEXT,
    verified_at TEXT,
    PRIMARY KEY (project_id, manifest_digest, site_key, run_root),
    FOREIGN KEY (project_id, manifest_digest)
        REFERENCES snapshots(project_id, manifest_digest)
) STRICT;
CREATE INDEX snapshot_placements_site ON snapshot_placements (site_key, run_root, state);

-- Records and States; Submission: run facts and frozen choices remain queryable columns.
CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    runname TEXT NOT NULL,
    label TEXT,
    kind TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    submitted_by INTEGER NOT NULL REFERENCES actors(actor_id),
    -- Submission: site identity and absolute paths are frozen for replay.
    site_key TEXT,
    account TEXT,
    -- Sites and Configuration: hostname -f observed on the site at submission.
    host_seen TEXT,
    -- Submission: named scratch choice; its absolute path is in run_storage_places.
    scratch_place TEXT,
    run_root TEXT,
    run_directory TEXT,
    entrypoint TEXT,
    snapshot_digest TEXT REFERENCES manifests(digest),
    -- Gap 6; Submission: effective policy follows the run despite later config edits.
    expect_required INTEGER CHECK (expect_required IN (0, 1)),
    suggest_clean_after_days INTEGER CHECK (suggest_clean_after_days >= 0),
    record_days INTEGER CHECK (record_days >= 0),
    snapshot_mover TEXT,
    intent_token_id TEXT,
    -- Records and States: launch, jobs, outputs, retrieval and site-data facts are authority.
    launch_state TEXT NOT NULL DEFAULT 'registered' CHECK (
        launch_state IN ('registered', 'staged', 'submitted', 'submit_unknown', 'abandoned')
    ),
    jobs_state TEXT NOT NULL DEFAULT 'pending' CHECK (
        jobs_state IN ('pending', 'running', 'succeeded', 'failed', 'cancelled', 'unknown')
    ),
    outputs_state TEXT NOT NULL DEFAULT 'open' CHECK (outputs_state IN ('open', 'sealed')),
    current_seal_number INTEGER,
    current_seal_digest TEXT REFERENCES manifests(digest),
    expectations_state TEXT CHECK (expectations_state IN ('met', 'unmet', 'none')),
    retrieval_state TEXT NOT NULL DEFAULT 'none' CHECK (
        retrieval_state IN ('none', 'partial', 'complete', 'not_needed')
    ),
    -- Records and States: retrieval is bound to the current ordered seal.
    retrieval_seal_number INTEGER,
    retrieval_seal_digest TEXT REFERENCES manifests(digest),
    site_data_state TEXT NOT NULL DEFAULT 'absent' CHECK (
        site_data_state IN ('absent', 'present', 'cleaning', 'cleaned', 'missing')
    ),
    abandon_reason TEXT,
    -- Records and States: last-change times support time-ordered inspection.
    launch_changed_at TEXT NOT NULL,
    jobs_changed_at TEXT NOT NULL,
    outputs_changed_at TEXT NOT NULL,
    retrieval_changed_at TEXT NOT NULL,
    site_data_changed_at TEXT NOT NULL,
    FOREIGN KEY (project_id, snapshot_digest)
        REFERENCES snapshots(project_id, manifest_digest),
    FOREIGN KEY (run_id, current_seal_number, current_seal_digest, expectations_state)
        REFERENCES seals(run_id, seal_number, manifest_digest, expectations_result)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (run_id, retrieval_seal_number, retrieval_seal_digest)
        REFERENCES seals(run_id, seal_number, manifest_digest)
        DEFERRABLE INITIALLY DEFERRED,
    CHECK (
        (launch_state = 'abandoned' AND abandon_reason IS NOT NULL)
        OR (launch_state <> 'abandoned' AND abandon_reason IS NULL)
    ),
    CHECK (
        (outputs_state = 'open' AND current_seal_number IS NULL
            AND current_seal_digest IS NULL AND expectations_state IS NULL
            AND retrieval_state = 'none' AND retrieval_seal_number IS NULL
            AND retrieval_seal_digest IS NULL)
        OR (outputs_state = 'sealed' AND current_seal_number IS NOT NULL
            AND current_seal_digest IS NOT NULL
            AND expectations_state IN ('met', 'unmet', 'none')
            AND retrieval_seal_number = current_seal_number
            AND retrieval_seal_digest = current_seal_digest)
    )
) STRICT;

-- Submission; Gap 5: each run keeps the commits it resolved, even when it reuses a snapshot.
CREATE TABLE run_repositories (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    -- Paths are relative to the anchor's parent, with the anchor named by the project key.
    layout_path TEXT NOT NULL,
    commit_id TEXT NOT NULL CHECK (
        length(commit_id) IN (40, 64) AND commit_id NOT GLOB '*[^0-9a-f]*'
    ),
    PRIMARY KEY (run_id, layout_path)
) STRICT;

-- Submission: host patterns are frozen in order with each run.
CREATE TABLE run_hostnames (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    pattern TEXT NOT NULL,
    PRIMARY KEY (run_id, ordinal)
) STRICT;

-- Submission: resolved storage places are absolute paths frozen in order by place name.
CREATE TABLE run_storage_places (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    name TEXT NOT NULL,
    absolute_path TEXT NOT NULL,
    PRIMARY KEY (run_id, name)
) STRICT;

-- Submission: expected output globs are frozen in their submitted order.
CREATE TABLE run_expectations (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    pattern TEXT NOT NULL,
    PRIMARY KEY (run_id, ordinal)
) STRICT;

-- Submission: the original submitted spec is immutable text, not queryable state.
CREATE TABLE run_specs (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
    spec_text TEXT NOT NULL
) STRICT;

-- Submission; Observation, Waiting and Notification: planned jobs and current evidence.
CREATE TABLE jobs (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    job_name TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    role TEXT NOT NULL CHECK (role IN ('payload', 'seal', 'retry')),
    -- Submission: retries name the planned job whose attempt they repeat.
    retry_of_job_name TEXT,
    array_spec TEXT,
    scheduler_visible_id TEXT,
    scheduler_job_id TEXT,
    submitted_at TEXT,
    -- Rule 4; Observation: state_word is scheduler evidence; outcome is a ledger job fact.
    state_word TEXT,
    exit_status INTEGER,
    exit_signal INTEGER,
    exit_receipt INTEGER,
    restart_number INTEGER CHECK (restart_number >= 0),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    started_at TEXT,
    ended_at TEXT,
    observed_at TEXT,
    -- Rule 4: the highest restart and its unknown interval are current evidence.
    outcome TEXT CHECK (
        outcome IN ('pending', 'running', 'succeeded', 'failed', 'cancelled', 'unknown')
    ),
    first_unknown_at TEXT,
    evidence_note TEXT,
    PRIMARY KEY (run_id, job_name),
    UNIQUE (run_id, ordinal),
    FOREIGN KEY (run_id, retry_of_job_name) REFERENCES jobs(run_id, job_name),
    CHECK (
        (role = 'retry' AND retry_of_job_name IS NOT NULL)
        OR (role <> 'retry' AND retry_of_job_name IS NULL)
    )
) STRICT;
CREATE INDEX jobs_scheduler_id ON jobs (scheduler_job_id);
CREATE INDEX jobs_run_outcome ON jobs (run_id, outcome);

-- Submission: dependency edges and scheduler completion condition.
CREATE TABLE job_dependencies (
    run_id TEXT NOT NULL,
    job_name TEXT NOT NULL,
    after_job_name TEXT NOT NULL,
    condition TEXT NOT NULL CHECK (condition IN ('ok', 'any')),
    PRIMARY KEY (run_id, job_name, after_job_name),
    FOREIGN KEY (run_id, job_name) REFERENCES jobs(run_id, job_name),
    FOREIGN KEY (run_id, after_job_name) REFERENCES jobs(run_id, job_name)
) STRICT;

-- Submission: canonical resource keys and requested versus scheduler-accepted values.
CREATE TABLE job_resources (
    run_id TEXT NOT NULL,
    job_name TEXT NOT NULL,
    canonical_key TEXT NOT NULL,
    requested_value TEXT NOT NULL,
    accepted_value TEXT,
    PRIMARY KEY (run_id, job_name, canonical_key),
    FOREIGN KEY (run_id, job_name) REFERENCES jobs(run_id, job_name)
) STRICT;

-- Rule 4; Observation, Waiting and Notification: one row per array task, highest restart only.
CREATE TABLE tasks (
    run_id TEXT NOT NULL,
    job_name TEXT NOT NULL,
    task_index INTEGER NOT NULL CHECK (task_index >= 0),
    state_word TEXT,
    exit_status INTEGER,
    exit_signal INTEGER,
    exit_receipt INTEGER,
    restart_number INTEGER CHECK (restart_number >= 0),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    started_at TEXT,
    ended_at TEXT,
    observed_at TEXT,
    outcome TEXT CHECK (
        outcome IN ('pending', 'running', 'succeeded', 'failed', 'cancelled', 'unknown')
    ),
    first_unknown_at TEXT,
    evidence_note TEXT,
    PRIMARY KEY (run_id, job_name, task_index),
    FOREIGN KEY (run_id, job_name) REFERENCES jobs(run_id, job_name)
) STRICT;
CREATE INDEX tasks_run_outcome ON tasks (run_id, outcome);

-- Sealing Outputs: ordered seals retain superseded output contracts.
CREATE TABLE seals (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    seal_number INTEGER NOT NULL CHECK (seal_number > 0),
    manifest_digest TEXT NOT NULL REFERENCES manifests(digest),
    sealed_at TEXT NOT NULL,
    file_count INTEGER NOT NULL CHECK (file_count >= 0),
    byte_total INTEGER NOT NULL CHECK (byte_total >= 0),
    expectations_result TEXT NOT NULL CHECK (
        expectations_result IN ('met', 'unmet', 'none')
    ),
    seal_job_name TEXT,
    -- Sealing Outputs: each earlier seal points to the seal that superseded it.
    superseded_by INTEGER,
    PRIMARY KEY (run_id, seal_number),
    UNIQUE (run_id, seal_number, manifest_digest),
    UNIQUE (run_id, seal_number, manifest_digest, expectations_result),
    FOREIGN KEY (run_id, seal_job_name) REFERENCES jobs(run_id, job_name),
    FOREIGN KEY (run_id, superseded_by) REFERENCES seals(run_id, seal_number),
    CHECK (superseded_by IS NULL OR superseded_by <> seal_number)
) STRICT;
CREATE INDEX seals_run_time ON seals (run_id, sealed_at);

-- Sealing Outputs: failed expectation patterns are recorded with their seal.
CREATE TABLE seal_unmet_patterns (
    run_id TEXT NOT NULL,
    seal_number INTEGER NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    pattern TEXT NOT NULL,
    PRIMARY KEY (run_id, seal_number, ordinal),
    FOREIGN KEY (run_id, seal_number) REFERENCES seals(run_id, seal_number)
) STRICT;

-- Retrieval; Gap 13: every attempt belongs to one seal and keeps its exact receipt.
CREATE TABLE retrievals (
    retrieval_id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    seal_number INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('complete', 'partial', 'not_needed', 'failed')),
    host_id TEXT,
    client_id TEXT REFERENCES clients(client_id),
    destination_path TEXT,
    -- Gap 13: identifies the selected paths for an --only retrieval, including a failed attempt.
    selection_digest TEXT CHECK (
        selection_digest IS NULL OR
        (length(selection_digest) = 64 AND selection_digest NOT GLOB '*[^0-9a-f]*')
    ),
    at TEXT NOT NULL,
    actor_id INTEGER NOT NULL REFERENCES actors(actor_id),
    mover TEXT,
    transfer_attempt_id TEXT,
    -- Moving Files: preserve the mover's opaque receipt for this retrieval attempt.
    transfer_receipt_json TEXT,
    not_needed_reason TEXT,
    rest_disposition TEXT,
    FOREIGN KEY (run_id, seal_number) REFERENCES seals(run_id, seal_number),
    CHECK (
        (kind = 'not_needed' AND not_needed_reason IS NOT NULL)
        OR (kind <> 'not_needed' AND not_needed_reason IS NULL)
    ),
    CHECK (
        (kind = 'partial' AND selection_digest IS NOT NULL AND rest_disposition IS NOT NULL)
        OR kind = 'failed'
        OR (kind IN ('complete', 'not_needed') AND selection_digest IS NULL)
    )
) STRICT;
CREATE INDEX retrievals_run_seal ON retrievals (run_id, seal_number, at);

-- Retrieval: missing and mismatched paths explain an incomplete comparison.
CREATE TABLE retrieval_problems (
    retrieval_id INTEGER NOT NULL REFERENCES retrievals(retrieval_id),
    path TEXT NOT NULL,
    problem TEXT NOT NULL CHECK (problem IN ('missing', 'mismatched')),
    PRIMARY KEY (retrieval_id, path, problem)
) STRICT;

-- Observation: cached scheduler answers and separate failed-observation diagnostics.
CREATE TABLE site_observations (
    site_key TEXT PRIMARY KEY,
    last_good_answer_json TEXT,
    last_good_at TEXT,
    last_failed_at TEXT,
    last_failed_code TEXT,
    last_failed_message TEXT,
    CHECK (
        (last_good_answer_json IS NULL AND last_good_at IS NULL)
        OR (last_good_answer_json IS NOT NULL AND last_good_at IS NOT NULL)
    ),
    CHECK (
        (last_failed_at IS NULL AND last_failed_code IS NULL AND last_failed_message IS NULL)
        OR (last_failed_at IS NOT NULL AND last_failed_code IS NOT NULL
            AND last_failed_message IS NOT NULL)
    )
) STRICT;

-- Store, Backup and Removal: planned, removed and verified cleanup targets.
CREATE TABLE clean_targets (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    target_id INTEGER NOT NULL,
    target_kind TEXT NOT NULL CHECK (
        target_kind IN ('run_directory', 'scratch_place', 'node_local_scratch', 'snapshot')
    ),
    path TEXT NOT NULL,
    size INTEGER CHECK (size >= 0),
    -- Store, Backup and Removal: verification follows a recorded removal state.
    state TEXT NOT NULL CHECK (state IN ('planned', 'removed', 'verified')),
    planned_at TEXT NOT NULL,
    removed_at TEXT,
    verified_at TEXT,
    PRIMARY KEY (run_id, target_id),
    CHECK (
        (state = 'planned' AND removed_at IS NULL AND verified_at IS NULL)
        OR (state = 'removed' AND removed_at IS NOT NULL AND verified_at IS NULL)
        OR (state = 'verified' AND removed_at IS NOT NULL AND verified_at IS NOT NULL)
    )
) STRICT;

-- Store, Backup and Removal: user attestations remain attributable and time-stamped.
CREATE TABLE clean_attestations (
    attestation_id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    actor_id INTEGER NOT NULL REFERENCES actors(actor_id),
    text TEXT NOT NULL,
    at TEXT NOT NULL
) STRICT;

-- Submission; Store, Backup and Removal: checkpoint dependencies hold source cleanup.
CREATE TABLE checkpoint_deps (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    checkpoint_run_id TEXT NOT NULL REFERENCES runs(run_id),
    at TEXT NOT NULL,
    PRIMARY KEY (run_id, checkpoint_run_id),
    CHECK (run_id <> checkpoint_run_id)
) STRICT;
CREATE INDEX checkpoint_deps_source ON checkpoint_deps (checkpoint_run_id);

-- Submission: named scanner findings and attributed waivers.
CREATE TABLE payload_checks (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    check_name TEXT NOT NULL,
    finding TEXT NOT NULL,
    path TEXT NOT NULL DEFAULT '',
    -- Gap 4; Submission: every waiver keeps its reason and author.
    waived INTEGER NOT NULL DEFAULT 0 CHECK (waived IN (0, 1)),
    waiver_reason TEXT,
    waiver_actor_id INTEGER REFERENCES actors(actor_id),
    PRIMARY KEY (run_id, check_name, path),
    CHECK (
        (waived = 0 AND waiver_reason IS NULL AND waiver_actor_id IS NULL)
        OR (waived = 1 AND waiver_reason IS NOT NULL AND waiver_actor_id IS NOT NULL)
    )
) STRICT;

-- People, Scripts and Agents: the current pin and its reason.
CREATE TABLE pins (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
    actor_id INTEGER NOT NULL REFERENCES actors(actor_id),
    at TEXT NOT NULL,
    reason TEXT NOT NULL
) STRICT;

-- People, Scripts and Agents: append-only run notes.
CREATE TABLE notes (
    note_id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    actor_id INTEGER NOT NULL REFERENCES actors(actor_id),
    at TEXT NOT NULL,
    text TEXT NOT NULL
) STRICT;
CREATE INDEX notes_run_time ON notes (run_id, at);

-- People, Scripts and Agents: explicit ownership changes.
CREATE TABLE takeovers (
    takeover_id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    actor_id INTEGER NOT NULL REFERENCES actors(actor_id),
    -- People, Scripts and Agents: ownership history identifies the prior owner.
    previous_actor_id INTEGER REFERENCES actors(actor_id),
    reason TEXT NOT NULL,
    at TEXT NOT NULL
) STRICT;
CREATE INDEX takeovers_run_time ON takeovers (run_id, at);

-- Store, Backup and Removal; rule 7: request-derived event identity and cursor paging.
CREATE TABLE events (
    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    request_id TEXT NOT NULL REFERENCES requests(request_id) DEFERRABLE INITIALLY DEFERRED,
    run_id TEXT REFERENCES runs(run_id),
    at TEXT NOT NULL,
    actor_id INTEGER NOT NULL REFERENCES actors(actor_id),
    kind TEXT NOT NULL,
    field TEXT,
    old_value TEXT,
    new_value TEXT,
    detail_json TEXT
) STRICT;
CREATE INDEX events_run_cursor ON events (run_id, cursor);

-- Observation, Waiting and Notification: delivery claims are independent of verdict events.
CREATE TABLE notification_deliveries (
    event_id TEXT NOT NULL REFERENCES events(event_id),
    hook_event_name TEXT NOT NULL,
    claiming_client_id TEXT NOT NULL REFERENCES clients(client_id),
    claimed_at TEXT NOT NULL,
    delivered_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT,
    PRIMARY KEY (event_id, hook_event_name)
) STRICT;

-- Store, Backup and Removal: verified plain SQLite backups and their retained status.
CREATE TABLE backups (
    target TEXT NOT NULL,
    name TEXT NOT NULL,
    commit_seq INTEGER NOT NULL CHECK (commit_seq >= 0),
    created_at TEXT NOT NULL,
    size INTEGER NOT NULL CHECK (size >= 0),
    verified_at TEXT,
    pruned_at TEXT,
    PRIMARY KEY (target, name)
) STRICT;
CREATE INDEX backups_commit_seq ON backups (commit_seq, created_at);

-- Moving Files; Plan Decision 9: a transfer request stays with its issuing client.
CREATE TABLE transfer_requests (
    transfer_request_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    purpose TEXT NOT NULL CHECK (purpose IN ('snapshot', 'retrieval')),
    -- Moving Files; Gap 13: retrievals name a seal and optionally a selection of paths.
    seal_number INTEGER,
    selection_digest TEXT CHECK (
        selection_digest IS NULL OR
        (length(selection_digest) = 64 AND selection_digest NOT GLOB '*[^0-9a-f]*')
    ),
    -- Plan Decision 9: retries use the exact source and destination of the first attempt.
    source_path TEXT NOT NULL,
    destination_path TEXT NOT NULL,
    issuing_client_id TEXT NOT NULL REFERENCES clients(client_id),
    host_id TEXT,
    created_at TEXT NOT NULL,
    attempt_id TEXT,
    outcome TEXT,
    final_at TEXT,
    -- Plan Decision 9: takeover creates a new transfer request and supersedes this one.
    superseded_by TEXT REFERENCES transfer_requests(transfer_request_id),
    FOREIGN KEY (run_id, seal_number) REFERENCES seals(run_id, seal_number),
    CHECK (
        (purpose = 'snapshot' AND seal_number IS NULL AND selection_digest IS NULL)
        OR (purpose = 'retrieval' AND seal_number IS NOT NULL)
    )
) STRICT;
CREATE INDEX transfer_requests_run ON transfer_requests (run_id, created_at);

-- Store, Backup and Removal; Gap 1: one active window and its replay-order high-water mark.
CREATE TABLE replay_window (
    replay_window_id INTEGER PRIMARY KEY AUTOINCREMENT,
    opened_at TEXT NOT NULL,
    -- Gap 1: restore point and offered high-water mark bound ordered replay.
    restored_commit_seq INTEGER NOT NULL CHECK (restored_commit_seq >= 0),
    highest_offered_commit_seq INTEGER NOT NULL CHECK (highest_offered_commit_seq >= 0),
    closed_at TEXT,
    close_reason TEXT,
    actor_id INTEGER REFERENCES actors(actor_id),
    CHECK (
        (closed_at IS NULL AND close_reason IS NULL)
        OR (closed_at IS NOT NULL AND close_reason IS NOT NULL)
    ),
    CHECK (highest_offered_commit_seq >= restored_commit_seq)
) STRICT;
CREATE UNIQUE INDEX replay_window_one_open ON replay_window ((closed_at IS NULL))
    WHERE closed_at IS NULL;
CREATE INDEX replay_window_next_commit ON replay_window (
    closed_at, restored_commit_seq, highest_offered_commit_seq
);

-- Store, Backup and Removal; Gap 1: explicitly closed gaps are never replayed later.
CREATE TABLE replay_window_skipped (
    replay_window_id INTEGER NOT NULL REFERENCES replay_window(replay_window_id),
    commit_seq INTEGER NOT NULL CHECK (commit_seq > 0),
    PRIMARY KEY (replay_window_id, commit_seq)
) STRICT;

-- Store, Backup and Removal: store-issued leases, including site reconcile locks.
CREATE TABLE locks (
    name TEXT PRIMARY KEY,
    holder TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    -- Observation: lease end allows another reconciler to recover an abandoned lock.
    lease_ends_at TEXT NOT NULL
) STRICT;

-- Identifiers and Site Layout: one store claims a site account's absolute run root.
CREATE TABLE run_root_claims (
    site_key TEXT NOT NULL,
    account TEXT NOT NULL,
    run_root TEXT NOT NULL,
    claimed_at TEXT NOT NULL,
    -- Identifiers and Site Layout: marker ID binds this root to its store.
    store_id TEXT NOT NULL,
    PRIMARY KEY (site_key, account, run_root)
) STRICT;

-- Store, Backup and Removal; Observation and rule 7: indexed filters for bounded run reads.
CREATE INDEX runs_project_time ON runs (project_id, registered_at DESC);
CREATE INDEX runs_site_time ON runs (site_key, registered_at DESC);
CREATE INDEX runs_kind_time ON runs (kind, registered_at DESC);
CREATE INDEX runs_label ON runs (label, registered_at DESC);
CREATE INDEX runs_time ON runs (registered_at DESC);
CREATE INDEX runs_launch_state ON runs (launch_state, registered_at DESC);
CREATE INDEX runs_jobs_state ON runs (jobs_state, registered_at DESC);
CREATE INDEX runs_outputs_state ON runs (outputs_state, registered_at DESC);
CREATE INDEX runs_retrieval_state ON runs (retrieval_state, registered_at DESC);
CREATE INDEX runs_site_data_state ON runs (site_data_state, registered_at DESC);
"""


def format_time(value: datetime | None = None) -> str:
    """Format an aware time as fixed-width UTC text with six fractional digits."""
    moment = datetime.now(timezone.utc) if value is None else value
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("store time must be timezone-aware")
    moment = moment.astimezone(timezone.utc)
    return "{:04d}-{:02d}-{:02d}T{:02d}:{:02d}:{:02d}.{:06d}Z".format(
        moment.year,
        moment.month,
        moment.day,
        moment.hour,
        moment.minute,
        moment.second,
        moment.microsecond,
    )


def parse_time(value: str) -> datetime:
    """Parse only the fixed-width UTC text form used by the store."""
    if not isinstance(value, str) or re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", value) is None:
        raise ValueError("time must have form YYYY-MM-DDTHH:MM:SS.ffffffZ")
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError("invalid store time {!r}".format(value)) from exc
    if format_time(parsed) != value:
        raise ValueError("time is not in canonical store form")
    return parsed


def create_schema(connection: sqlite3.Connection, *, store_id: str, created_at: str) -> None:
    """Create schema version 1 and its initial metadata in the caller's transaction."""
    if re.fullmatch(r"[0-9a-f]{32}", store_id) is None:
        raise ValueError("store_id must be 32 lowercase hexadecimal characters")
    parse_time(created_at)
    # executescript would implicitly commit the transaction before running the DDL.
    statement = ""
    for line in SCHEMA_SQL.splitlines(keepends=True):
        statement += line
        if sqlite3.complete_statement(statement):
            connection.execute(statement)
            statement = ""
    connection.execute(
        "INSERT INTO meta (singleton, schema_version, store_id, created_at) VALUES (1, ?, ?, ?)",
        (SCHEMA_VERSION, store_id, created_at),
    )


def user_tables(connection: sqlite3.Connection) -> list[str]:
    """Return non-internal table names in stable order."""
    return [
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
    ]
