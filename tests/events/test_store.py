# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store event feed contracts."""

import uuid

from reads.test_reads import query, request, seeded  # noqa: F401
from rrun.common.output import encode_cursor
from rrun.store.schema import format_time


def test_events_paging_and_resume(seeded):  # noqa: F811
    for i in range(5):
        assert seeded.serve(request("project.register", {"project_id": str(i) * 32, "key": "p" + str(i)}))["ok"]
    cursor = None
    events = []
    for _ in range(4):
        page = query(seeded, "events.since", {"cursor": cursor, "limit": 2})
        events.extend(page["items"])
        cursor = page["next_cursor"]
    expected = [row[0] for row in seeded.connection.execute("SELECT event_id FROM events ORDER BY cursor")]
    assert [event["event_id"] for event in events] == expected
    assert len(events) == 5
    assert len({event["event_id"] for event in events}) == 5
    assert cursor == events[-1]["cursor"]
    assert query(seeded, "events.since", {"cursor": cursor}) == {"items": [], "next_cursor": cursor}
    assert events[0]["actor"]["kind"] == "person"
    assert events[0]["detail"] is not None


def test_invalid_cursor_rejected(seeded):  # noqa: F811
    for cursor in (
        "bad!",
        encode_cursor({"tag": "events.since", "after": -1}),
        encode_cursor({"tag": "other", "after": 1}),
    ):
        reply = seeded.serve(request("events.since", {"cursor": cursor}))
        assert not reply["ok"]
        assert reply["error"]["code"] == "bad_request"


def test_fact_events_follow_all_headlines_in_one_observation(seeded):  # noqa: F811
    db = seeded.connection
    runs = [row["run_id"] for row in db.execute("SELECT run_id FROM runs WHERE site_key='site0' ORDER BY run_id")]
    job_ids = [str(i) for i in range(1, len(runs) + 1)]
    db.executemany("UPDATE jobs SET scheduler_job_id=? WHERE run_id=?", zip(job_ids, runs))
    db.commit()
    lease = {"site": "site0", "holder": "observer"}
    query(seeded, "observe.lock", lease)
    observation = {
        "scheduler": "slurm",
        "observed_at": format_time(),
        "complete": True,
        "covered": [[run, "job"] for run in runs],
        "executions": [
            {
                "job_id": job_id,
                "index": None,
                "restart": 0,
                "state": "running",
                "evidence": {"scheduler_state": "RUNNING"},
            }
            for job_id in job_ids
        ],
    }
    write = request("observe.apply", {**lease, "observation": observation})
    assert seeded.serve(write)["ok"]
    events = query(seeded, "events.since", {})["items"]
    count = len(runs)
    assert [event["kind"] for event in events] == (
        ["observe.evidence"] * count + ["run.headline"] * count + ["run.fact"] * count
    )
    assert [event["event_id"] for event in events[: 2 * count]] == [
        str(uuid.uuid5(uuid.UUID(write["request_id"]), "event-{}".format(i))) for i in range(1, 2 * count + 1)
    ]
    assert [(event["run_id"], event["field"], event["old"], event["new"]) for event in events[2 * count :]] == [
        (run, "jobs", "unknown", "running") for run in runs
    ]
