# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Report command with a stand-in run."""

import json
import socket

from gate.test_r2_loop import call, fetch, shape, site
from submit.test_integration import prepared  # noqa: F401
from rrun.cli import main
from rrun.commands.report import _all_pages


def test_pages_are_all_read(monkeypatch):
    def query(args, operation, values):
        assert operation == "run.events"
        return {"items": [values["cursor"] or "first"], "cursor": "next" if values["cursor"] is None else None}

    monkeypatch.setattr("rrun.commands.report._query", query)
    assert _all_pages(None, "run.events", "id") == ["first", "next"]


def test_report_standin(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site(tool_env, base, "slurm")
    shape(repo)
    run = call(capsys, 0, "submit", "submit.toml")["result"]["run_id"]
    call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")
    fetched = fetch(repo, run, "other-host", base / "other-host")
    assert main(["report", run, "--html"]) == 0
    page = capsys.readouterr().out
    assert "succeeded" in page and "Current seal" in page
    assert fetched["destination"] in page
    assert "output/result" in page or "met" in page
    output = base / "report.html"
    result = call(capsys, 0, "report", run, "--html", "--output", str(output))["result"]
    assert result == {"path": str(output), "bytes": len(output.read_bytes())}
    assert output.read_text() == page
    assert main(["report", run, "--html", "--output", str(output), "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "report_output_exists"
    assert output.read_text() == page
    assert main(["report", run, "--html", "--json"]) == 2
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "usage"
