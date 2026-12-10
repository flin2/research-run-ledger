# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Follow a stand-in run from submission through cleanup."""

import json
import os
import signal
import sqlite3
import subprocess
import sys
import time

from gate.test_r2_loop import loop, site
from submit.test_integration import prepared  # noqa: F401


def test_follow_submit_to_clean(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    site(tool_env, base, "slurm")
    output = base / "feed.jsonl"
    with output.open("w") as stream:
        proc = subprocess.Popen(
            [sys.executable, "-m", "rrun", "events", "--follow", "--interval", "0.05"],
            cwd=repo,
            stdout=stream,
            stderr=subprocess.PIPE,
            text=True,
            env=os.environ.copy(),
        )
        try:
            loop(prepared, capsys, monkeypatch, driver="slurm")
            with sqlite3.connect(base / "store" / "store.sqlite3") as db:
                expected = [row[0] for row in db.execute("SELECT event_id FROM events ORDER BY cursor")]
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                lines = output.read_text().splitlines()
                if len(lines) >= len(expected):
                    break
                assert proc.poll() is None
                time.sleep(0.05)
            proc.send_signal(signal.SIGTERM)
            _, errors = proc.communicate(timeout=10)
            assert proc.returncode == 143, errors
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    result = [json.loads(line) for line in output.read_text().splitlines()]
    assert [item["event_id"] for item in result[:-1]] == expected
    assert result[-1]["result"]["next_cursor"] == result[-2]["cursor"]
