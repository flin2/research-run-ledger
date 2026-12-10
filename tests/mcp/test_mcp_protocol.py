# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import subprocess
import sys


def test_protocol_subprocess():
    requests = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"clientInfo": {"name": "client", "version": "1"}},
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "ping"},
        {"jsonrpc": "2.0", "id": 4, "method": "unknown"},
    ]
    proc = subprocess.run(
        [sys.executable, "-m", "rrun", "mcp"],
        input="\n".join(map(json.dumps, requests)) + "\n",
        text=True,
        capture_output=True,
        check=True,
    )
    replies = list(map(json.loads, proc.stdout.splitlines()))
    assert [item["id"] for item in replies] == [1, 2, 3, 4]
    assert replies[0]["result"]["protocolVersion"] == "2025-06-18"
    assert "tools" in replies[1]["result"]
    assert replies[2]["result"] == {}
    assert replies[3]["error"]["code"] == -32601
