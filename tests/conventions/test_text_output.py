# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Human-readable output leaves structured JSON results intact."""

from io import StringIO
import json

from rrun.common.output import render_result
from rrun.common.runner import run
from rrun.common.tool import COMMAND


def test_nested_text_output():
    assert render_result(["a", "b"]) == "a, b"
    assert render_result({"nested": {"answer": 42}, "names": ["a", "b"], "items": [{"id": 1}]}) == (
        "nested:\n  answer: 42\nnames: a, b\nitems:\n  -\n    id: 1"
    )


def test_show_text_and_json():
    result = {
        "run": {"run_id": "example/123", "label": "hello", "site_key": "cluster", "host_id": "private"},
        "headline": "running",
        "headline_reason": "job running",
        "facts": {"jobs": "running"},
        "evidence": {"jobs_count": 1},
        "resources": [{"job_name": "main", "canonical_key": "cpus", "requested_value": "2"}],
        "retrieval_location": None,
        "next": f"{COMMAND} reconcile example/123",
    }
    text = render_result(result)
    assert "Run: example/123" in text and "main: cpus: 2" in text
    assert "private" not in text and f"  Next:      {COMMAND} reconcile example/123" in text
    out = StringIO()
    assert run(lambda: result, json_output=True, stdout=out) == 0
    assert json.loads(out.getvalue())["result"] == result


def test_site_check_and_command_text():
    result = {
        "site": "cluster",
        "checks": [
            {"name": "identity", "ok": True, "value": {"host": "login"}, "fix": None},
            {"name": "storage", "ok": False, "value": "missing", "fix": "check path"},
        ],
    }
    assert render_result(result) == (
        "Site check: cluster\n  identity: ok - host=login\n  storage:  FAIL - missing; fix: check path"
    )
    examples = [
        ({"run_id": "r", "wait_command": f"{COMMAND} wait r", "jobs": [{"name": "main"}]}, "Submission"),
        ({"run_id": "r", "destination": "/results", "card_path": "/results/card", "seal_number": 1}, "Retrieval"),
        ({"watch_id": "w", "verdict": "success", "items": [{"id": "r"}]}, "Wait"),
        ({"targets": [{"target": "dir:/backup"}], "rclone_manifests": "copied"}, "Backup created"),
    ]
    for value, heading in examples:
        rendered = render_result(value)
        assert rendered.startswith(heading + "\n")
        assert '{"' not in rendered
