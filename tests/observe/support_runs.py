# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Seed submitted runs until the submission stage exists."""

from rrun.store.schema import format_time


def seed(store, root, job_id="37", *, name="payload", tasks=()):
    now = format_time()
    root.mkdir(parents=True, exist_ok=True)
    directory = root / "runs" / "20260101T0000Z-abcdef"
    (directory / "state").mkdir(parents=True, exist_ok=True)
    db = store.connection
    actor = db.execute("INSERT INTO actors (kind, user) VALUES ('script', 'test')").lastrowid
    project = "a" * 32
    run = "example/20260101T0000Z-abcdef"
    db.execute("INSERT INTO projects VALUES (?, 'example', ?, ?)", (project, now, actor))
    db.execute(
        "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, site_key, run_root, "
        "run_directory, launch_state, launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
        "site_data_changed_at) VALUES (?, ?, ?, 'test', ?, ?, 'cluster1', ?, ?, 'submitted', ?, ?, ?, ?, ?)",
        (run, project, run.split("/")[1], now, actor, str(root), str(directory), now, now, now, now, now),
    )
    db.execute(
        "INSERT INTO jobs (run_id, job_name, ordinal, role, scheduler_job_id, submitted_at, outcome) "
        "VALUES (?, ?, 0, 'payload', ?, ?, 'pending')",
        (run, name, job_id, now),
    )
    for index in tasks:
        db.execute(
            "INSERT INTO tasks (run_id, job_name, task_index, outcome) VALUES (?, ?, ?, 'pending')", (run, name, index)
        )
    return run, directory
