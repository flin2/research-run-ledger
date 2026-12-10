# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise generic framed queries and scheduler endpoint failures."""

from pathlib import Path
import sys
from threading import Event
from time import monotonic

import pytest

from rrun.endpoint.observe import run_commands, scheduler
from test_observe import open_session


def test_run_commands_orders_queries_and_reports_missing_receipt(tmp_path):
    log = tmp_path / "argv"
    append = (
        "import os, sys; assert sys.stdin.read() == ''; "
        f"log = open({str(log)!r}, 'a'); "
        "log.write(sys.argv[1] + '\\n'); "
        "print(os.environ.get('SCHED_FORMAT', 'default'))"
    )
    missing = str(tmp_path / "missing")
    commands = [
        {"argv": [sys.executable, "-c", append, "a ; literal"], "env": {"SCHED_FORMAT": "compact"}},
        {"argv": [sys.executable, "-c", append + "; sys.stderr.write('!' * 9000 + 'end'); sys.exit(3)", "b"]},
    ]
    with open_session(tmp_path) as session:
        result = session.request(
            "run_commands",
            {"commands": commands, "receipts": [{"job_id": "37.server", "path": missing}], "timeout": 5},
            timeout=5,
        )
    assert log.read_text().splitlines() == ["a ; literal", "b"]
    assert result["commands"] == [
        {"status": 0, "stdout": "compact\n", "stderr": ""},
        {"status": 3, "stdout": "default\n", "stderr": "!" * 8189 + "end"},
    ]
    assert result["receipts"] == [{"job_id": "37.server", "path": missing, "present": False, "content": None}]


def test_run_commands_refuses_shell_strings():
    with pytest.raises(ValueError, match="argv"):
        run_commands({"commands": [{"argv": "myqueue --user alice"}], "timeout": 5}, None)


def test_run_commands_budgets_the_full_batch(tmp_path):
    marker = tmp_path / "second-command"
    results = run_commands(
        {
            "commands": [
                {"argv": [sys.executable, "-c", "import time; time.sleep(2)"]},
                {"argv": [sys.executable, "-c", f"from pathlib import Path; Path({str(marker)!r}).touch()"]},
            ],
            "receipts": [{"job_id": "37", "path": str(marker)}],
            "timeout": 0.2,
        },
        None,
    )
    assert [result["status"] for result in results["commands"]] == [None, None]
    assert "timed out" in results["commands"][0]["stderr"] and "budget" in results["commands"][1]["stderr"]
    assert results["receipts"][0]["present"] is None and "budget" in results["receipts"][0]["error"]
    assert not marker.exists()


def test_run_commands_bounds_blocked_receipt_read(tmp_path, monkeypatch):
    receipt = tmp_path / "exit_status.37.r0"
    receipt.touch()
    started = Event()
    unblock = Event()

    def wait_for_unblock(*args, **kwargs):
        started.set()
        unblock.wait()
        return "0"

    monkeypatch.setattr(Path, "read_text", wait_for_unblock)
    before = monotonic()
    try:
        result = run_commands(
            {"commands": [], "receipts": [{"job_id": "37", "path": str(receipt)}], "timeout": 0.2}, None
        )
        assert started.is_set()
        assert monotonic() - before < 1.5
        assert result["receipts"][0]["present"] is None and "budget" in result["receipts"][0]["error"]
    finally:
        unblock.set()


def test_failed_command_is_reported(tmp_path):
    result = scheduler({"scheduler": "torque", "commands": {"qstat": str(tmp_path / "missing")}}, None)
    assert result["commands"]["qstat"]["status"] is None
    assert result["commands"]["qstat"]["stderr"]


def test_shared_receipt_directory_reads_each_file_once(tmp_path, monkeypatch):
    from collections import Counter

    files = {"37[2].server": tmp_path / "exit_status.37.2.r0", "toy-38": tmp_path / "exit_status.38.r0"}
    for file in files.values():
        file.write_text("0\n")
    (tmp_path / "exit_status.37.3.r0").write_text("1\n")
    (tmp_path / "exit_status.42.r0").write_text("1\n")
    reads = Counter()
    read_text = Path.read_text

    def tracked_read(path, *args, **kwargs):
        reads[path] += 1
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", tracked_read)
    alias = tmp_path / "receipt-alias"
    alias.symlink_to(files["37[2].server"])
    sources = [
        {"job_id": "37[2].server", "path": str(tmp_path)},
        {"job_id": "toy-38", "path": str(tmp_path), "receipt_key": "38"},
        {"job_id": "37[2].server", "path": str(files["37[2].server"])},
        {"job_id": "37[2].server", "path": str(alias)},
    ]
    reply = run_commands({"commands": [], "receipts": sources, "timeout": 2}, None)
    assert reads == Counter(files.values())
    assert sorted((r["job_id"], r["path"]) for r in reply["receipts"]) == sorted(
        [*((job, str(file)) for job, file in files.items()), ("37[2].server", str(alias))]
    )


def test_many_jobs_sharing_receipts_fit_one_frame(tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    jobs = range(1000, 2000)
    for job in jobs:
        (state / f"exit_status.{job}.r0").write_text("0\n")
    sources = [{"job_id": f"{job}.server", "path": str(state)} for job in jobs]
    with open_session(tmp_path) as session:
        result = session.request("run_commands", {"commands": [], "receipts": sources, "timeout": 3}, timeout=5)
    assert len(result["receipts"]) == len(sources)
    assert {r["job_id"] for r in result["receipts"] if r["present"]} == {s["job_id"] for s in sources}


def test_scheduler_formats_accounting_start_in_site_local_time(monkeypatch):
    import time
    from rrun.endpoint import observe

    captured = {}

    def run(args, ctx):
        captured.update(args)
        return {"commands": [{"status": 0, "stdout": "", "stderr": ""}] * len(args["commands"]), "receipts": []}

    monkeypatch.setattr(observe, "run_commands", run)
    observe.scheduler({"scheduler": "slurm", "user": "alice", "since": 1767225600}, None)
    accounting = captured["commands"][1]["argv"]
    assert accounting[accounting.index("-S") + 1] == time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(1767225600))
