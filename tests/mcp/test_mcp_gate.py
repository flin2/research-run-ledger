# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the MCP transport against the scheduler stand-in."""

import json
import socket
import subprocess
import sys

from gate.test_r2_loop import call, shape, site
from submit.test_integration import prepared  # noqa: F401


def test_standin_client(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site(tool_env, base, "slurm")
    shape(repo)
    run = call(capsys, 0, "submit", "submit.toml")["result"]["run_id"]
    call(capsys, 0, "wait", run, "--poll", "0.2", "--deadline", "45s")
    call(capsys, 0, "fetch", run)
    cli_run = call(capsys, 0, "show", run)["result"]
    cli_fetch = call(capsys, 0, "fetch", run)["result"]
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"clientInfo": {"name": "test", "version": "1"}}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "get_run", "arguments": {"run": run}}},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "fetch", "arguments": {"run": run}}},
    ]
    proc = subprocess.run(
        [sys.executable, "-m", "rrun", "mcp"],
        input="\n".join(map(json.dumps, requests)) + "\n",
        text=True,
        capture_output=True,
        check=True,
    )
    replies = list(map(json.loads, proc.stdout.splitlines()))
    assert len(replies[1]["result"]["tools"]) == 16
    assert replies[2]["result"]["structuredContent"] == cli_run
    fetched = replies[3]["result"]["structuredContent"]
    assert fetched.pop("observed_at")
    assert cli_fetch.pop("observed_at")
    assert fetched == cli_fetch
