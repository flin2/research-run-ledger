# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R4 gate: program surfaces agree with the stored run."""

import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time

from gate.test_r2_loop import call, fetch, loop, record_seal_end, shape, site
from submit.test_integration import prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import write_config


def test_follow_reconstructs_show(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _scheduler, base = prepared
    site(tool_env, base, "slurm")
    output = base / "feed.jsonl"
    with output.open("w") as stream:
        proc = subprocess.Popen(
            [sys.executable, "-m", "rrun", "events", "--follow", "--interval", "0.05"],
            cwd=repo,
            stdout=stream,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            loop(prepared, capsys, monkeypatch, driver="slurm")
            shown = call(capsys, 0, "show", "@last")["result"]
            with sqlite3.connect(base / "store/store.sqlite3") as db:
                expected = [row[0] for row in db.execute("SELECT event_id FROM events ORDER BY cursor")]
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if len(output.read_text().splitlines()) >= len(expected):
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
    records = [json.loads(line) for line in output.read_text().splitlines()]
    events = records[:-1]
    assert [event["event_id"] for event in events] == expected
    assert records[-1]["result"]["next_cursor"] == events[-1]["cursor"]
    view = {"facts": {"outputs": {}, "retrieval": {}}}
    for event in events:
        if event["run_id"] != shown["run"]["run_id"]:
            continue
        if event["kind"] == "run.registered":
            view["headline"] = "queued"
        elif event["kind"] == "run.headline":
            assert view["headline"] == event["old"]
            view["headline"] = event["new"]
        elif event["kind"] == "run.fact":
            path = event["field"].split(".")
            target = view["facts"]
            for part in path[:-1]:
                target = target[part]
            assert target.get(path[-1]) == event["old"]
            target[path[-1]] = event["new"]
    assert view == {"headline": shown["headline"], "facts": shown["facts"]}


def test_mcp_submit_to_clean_matches_show(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site(tool_env, base, "slurm")
    shape(repo)
    env = os.environ.copy()
    env["XDG_STATE_HOME"] = str(base / "mcp-state")
    launcher = Path(__file__).resolve().parents[1] / "support/launcher.py"
    proc = subprocess.Popen(
        [sys.executable, str(launcher), "rrun", "mcp"],
        cwd=repo,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def rpc(request):
        proc.stdin.write(json.dumps(request) + "\n")
        proc.stdin.flush()
        line = proc.stdout.readline()
        assert line, proc.stderr.read()
        reply = json.loads(line)
        assert "error" not in reply, reply
        return reply["result"]

    def invoke(name, arguments):
        result = rpc(
            {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        )
        assert not result.get("isError"), result
        return result["structuredContent"]

    try:
        rpc(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"clientInfo": {"name": "test", "version": "1"}},
            }
        )
        submitted = invoke("submit", {"spec": "submit.toml"})
        run = submitted["run_id"]
        assert invoke("wait", {"items": [run], "poll": 0.5, "timeout": 45})["verdict"] == "done"
        invoke("fetch", {"run": run})
        fetch(repo, run, "other-host", base / "off-store-state")
        record_seal_end(scheduler, capsys, "slurm", submitted)
        assert invoke("clean", {"runs": [run]})["runs"][0]["cleaned"]
        actual = invoke("get_run", {"run": run})
        shown = call(capsys, 0, "show", run)["result"]
        assert actual == shown
    finally:
        proc.stdin.close()
        proc.wait(timeout=10)
        proc.stdout.close()
        proc.stderr.close()


def test_wait_notification_checkpoint(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site(tool_env, base, "slurm")
    target = base / "notifications.jsonl"
    program = "import sys; open(sys.argv[1], 'a').write(sys.stdin.read()+'\\n')"
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={
            "store": {"home": "local", "path": str(base / "store")},
            "notify": {"run": {"finished": [sys.executable, "-c", program, str(target)]}},
        },
    )
    shape(repo)
    run = call(capsys, 0, "submit", "submit.toml")["result"]["run_id"]
    stopped = run_launched(
        "rrun",
        ["wait", run, "--poll", "0.5", "--deadline", "45s", "--json"],
        env={"RRUN_TEST": "checkpoint=notify.saved"},
        cwd=repo,
    )
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    shown = call(capsys, 0, "show", run)["result"]
    assert shown["headline"] == "succeeded"
    assert shown["facts"]["jobs"] == "succeeded" and shown["facts"]["outputs"]["state"] == "sealed"
    assert not target.exists()
    with sqlite3.connect(base / "store/store.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM notification_deliveries").fetchone()[0] == 0
    assert call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
    call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")
    payloads = [json.loads(line) for line in target.read_text().splitlines()]
    assert len(payloads) == 1 and payloads[0]["hook_event"] == "run.finished"
    with sqlite3.connect(base / "store/store.sqlite3") as db:
        assert (
            db.execute("SELECT COUNT(*) FROM notification_deliveries WHERE delivered_at IS NOT NULL").fetchone()[0] == 1
        )
        assert db.execute("SELECT COUNT(*) FROM notification_deliveries").fetchone()[0] == 1
