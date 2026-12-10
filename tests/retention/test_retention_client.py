# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
from datetime import datetime, timezone
import json
import os

from rrun.client.retention import apply, plan
from rrun.client.spool import spool_name


def test_acknowledged_only_and_spooled_entries_stay(tmp_path):
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    old = datetime(2020, 1, 1, tzinfo=timezone.utc)
    for directory in ("journal", "spool", "register"):
        (tmp_path / directory).mkdir()
    names = []
    for i in range(3):
        rid = f"00000000-0000-0000-0000-{i:012d}"
        name = spool_name(rid, old)
        entry = {
            "request": {"request_id": rid},
            "reply": {"request_id": rid, "commit_seq": i + 1, "ok": True},
            "commit_seq": i + 1,
            "acknowledged_at": "2020-01-01T00:00:00.000000Z",
        }
        if i == 2:
            entry.pop("commit_seq")
        (tmp_path / "journal" / name).write_text(json.dumps(entry))
        names.append(name)
    (tmp_path / "spool" / names[1]).write_text("{}")
    expected = plan(tmp_path, 1, None, now=now, backed_up_through=3)
    assert [item["name"] for item in expected["journal"]] == [names[0]]
    assert not plan(tmp_path, 1, None, replay_open=True, now=now, backed_up_through=3)["journal"]
    assert apply(tmp_path, 1, None, now=now, backed_up_through=3) == expected
    assert sorted(p.name for p in (tmp_path / "journal").iterdir()) == names[1:]


def test_watch_log_requires_ended_record(tmp_path):
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    watches = tmp_path / "watches"
    watches.mkdir()
    watch = "a" * 32
    log = watches / (watch + ".log")
    log.write_text("log")
    os.utime(log, (1, 1))
    record = watches / (watch + ".json")
    record.write_text(json.dumps({"verdict": None, "pid": 99999999}))
    assert not plan(tmp_path, None, 1, now=now)["watch_logs"]
    record.write_text(json.dumps({"verdict": "done", "pid": 99999999}))
    assert len(apply(tmp_path, None, 1, now=now)["watch_logs"]) == 1
    assert record.exists() and not log.exists()
