# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Test recorder argument parsing and comparison without invoking real HopCopy."""

import json

import pytest

from .hopcopy.record import FIXTURES, compare_fixtures, parse_args


def fixture(name):
    return json.loads((FIXTURES / f"{name}.json").read_text())


def test_recorder_arguments(tmp_path):
    flags = ["hopcopy", "config-dir", "state-dir", "source-dir", "destination-dir", "output-dir"]
    argv = [value for flag in flags for value in (f"--{flag}", str(tmp_path / flag))]
    args = parse_args([*argv, "--compare"])
    for flag in flags:
        assert getattr(args, flag.replace("-", "_")) == tmp_path / flag
    assert args.compare
    with pytest.raises(SystemExit) as exc:
        parse_args(argv[:-2])
    assert exc.value.code == 2


def test_comparison_accepts_run_specific_metadata():
    expected = fixture("copy_progress")
    recorded = fixture("copy_progress")
    recorded["argv"] = [
        "copy",
        "some-site:/source",
        "/destination",
        "--run",
        "other-run",
        "--project",
        "other-project",
        "--request-id",
        "other-request",
        "--json",
    ]
    *events, envelope = map(json.loads, recorded["stdout_lines"])
    event = next(event for event in events if event["event"] == "transfer")
    event.update(attempt="other-attempt", time="2026-02-03T00:00:00Z", bytes_done=1)
    result = envelope["result"]
    result.update(attempt="other-attempt", request_id="other-request")
    result["source"].update(site="some-site", path="/source")
    result["destination"].update(path="/destination")
    compact = result["receipt"]
    compact.update(attempt="other-attempt", verified_at="2026-02-03T00:00:00Z", manifest_sha256="b" * 64)
    for side in ("source", "destination"):
        compact[side].update(result[side], account="other-user", host="other-host")
    compact["origin"]["actor"].update(login="other-user", host="other-host")
    compact["origin"]["workstation"] = "other-host"
    recorded["stdout_lines"] = [
        *(json.dumps(item) for item in events),
        json.dumps(dict(event, bytes_done=3)),
        json.dumps(envelope),
    ]
    assert compare_fixtures(expected, recorded) == []


def test_comparison_detects_receipt_and_exit_drift():
    expected = fixture("receipt_files")
    recorded = fixture("receipt_files")
    envelope = json.loads(recorded["stdout_lines"][-1])
    envelope["result"]["files"].reverse()
    recorded["stdout_lines"] = [json.dumps(envelope)]
    assert compare_fixtures(expected, recorded) == []
    for file in envelope["result"]["files"]:
        if file["type"] == "file":
            file["sha256"] = "f" * 64
    recorded["exit"] = 1
    recorded["stdout_lines"] = [json.dumps(envelope)]
    differences = compare_fixtures(expected, recorded)
    assert [difference.split(":")[0] for difference in differences] == ["exit", "envelope"]
    assert "sha256" in differences[1]


def test_comparison_keeps_fix_command_and_flags():
    expected = fixture("copy_publication_uncertain")
    recorded = fixture("copy_publication_uncertain")
    envelope = json.loads(recorded["stdout_lines"][-1])
    envelope["result"]["attempt"] = "other-attempt"
    envelope["result"]["next"] = "hopcopy resume other-attempt"
    envelope["error"].update(message="another message", fix="hopcopy resume other-attempt")
    recorded["stdout_lines"] = [json.dumps(envelope)]
    assert compare_fixtures(expected, recorded) == []
    envelope["error"]["fix"] = "hopcopy inspect other-attempt --json"
    recorded["stdout_lines"] = [json.dumps(envelope)]
    recorded["argv"].append("--yes-large")
    differences = compare_fixtures(expected, recorded)
    assert [difference.split(":")[0] for difference in differences] == ["argv", "envelope"]


def test_comparison_for_subset_uses_only_selected_entries_and_ancestors():
    expected = fixture("receipt_subset")
    recorded = fixture("receipt_subset")
    envelope = json.loads(recorded["stdout_lines"][-1])
    entries = envelope["result"]["files"]
    assert [entry["path"] for entry in entries] == [".", "bin", "bin/run"]
    entries.pop(1)
    recorded["stdout_lines"] = [json.dumps(envelope)]
    assert compare_fixtures(expected, recorded)
