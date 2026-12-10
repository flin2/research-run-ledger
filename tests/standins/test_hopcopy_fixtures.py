# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Validate recorded command fixtures against the accepted caller contract."""

import json
import os
from pathlib import Path
import re

import pytest

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/hopcopy"
CONTRACT = json.loads((FIXTURES / "caller_contract.json").read_text())
CONVENTIONS = json.loads((ROOT / "tests/conventions/conventions.json").read_text())
CASES = sorted(p for p in FIXTURES.glob("*.json") if p.name != "caller_contract.json")


def check_type(value, spec):
    if isinstance(spec, str):
        for variant in spec.split("|"):
            types = {"string": str, "integer": int, "boolean": bool, "null": type(None)}
            if type(value) is types[variant]:
                return
        pytest.fail(f"{value!r} does not match {spec}")
    if value is None:
        assert spec["nullable"]
    elif spec["type"] == "object":
        assert isinstance(value, dict)
        assert value.keys() == spec["fields"].keys()
        for name, field in spec["fields"].items():
            check_type(value[name], field)
    elif spec["type"] == "array":
        assert isinstance(value, list)
        for item in value:
            check_type(item, spec["items"])
    elif spec["type"] == "tagged_union":
        check_type(value, spec["variants"][value[spec["tag"]]])
    else:
        pytest.fail(f"Unknown contract type: {spec!r}")


@pytest.mark.parametrize("path", CASES, ids=lambda p: p.stem)
def test_fixture_contract(path):
    fixture = json.loads(path.read_text())
    assert set(fixture) == {"argv", "stdout_lines", "exit"}
    assert fixture["argv"] and all(isinstance(arg, str) for arg in fixture["argv"])
    check_output(fixture["argv"], fixture["stdout_lines"], fixture["exit"])


def check_output(argv, stdout_lines, exit_code):
    lines = [json.loads(line) for line in stdout_lines]
    assert lines
    for event in lines[:-1]:
        rules = CONVENTIONS["event"]
        assert set(rules["required"]) <= event.keys()
        assert not set(rules["forbidden"]) & event.keys()
        assert event["schema"] == 1
        assert re.fullmatch(rules["name_pattern"], event["event"])
        progress = CONTRACT["events"]["progress"]
        assert event["event"] in progress["values"]
        check_type(event, progress["schema"])
    envelope = lines[-1]
    rules = CONVENTIONS["envelope"]
    assert list(envelope) == rules["keys"]
    assert type(envelope["schema"]) is int and envelope["schema"] == rules["schema"]
    assert type(envelope["ok"]) is bool and envelope["ok"] == (envelope["error"] is None)
    command = argv[0]
    if command == "receipt" and "--files" in argv:
        command += " --files"
    if envelope["ok"] or envelope["result"] is not None:
        result_spec = CONTRACT["commands"][command]["result"]
        check_type(envelope["result"], {"type": "object", "fields": result_spec, "nullable": False})
    classes = {row["code"]: row["class"] for row in CONVENTIONS["exit_codes"]}
    if envelope["ok"]:
        assert exit_code == 0
    else:
        error = envelope["error"]
        assert list(error) == rules["error_keys"]
        assert re.fullmatch(rules["code_pattern"], error["code"])
        assert isinstance(error["message"], str) and type(error["retry"]) is bool
        assert error["fix"] is None or isinstance(error["fix"], str)
        assert classes[exit_code] == CONTRACT["errors"][error["code"]]
    return envelope


def test_snapshot_matches_gate_source_if_available():
    source = os.environ.get("RRUN_GATE_HOPCOPY")
    if not source:
        pytest.skip("set RRUN_GATE_HOPCOPY to a HopCopy source tree")
    contract = Path(source) / "tests/contract/caller_contract.json"
    assert json.loads(contract.read_text()) == CONTRACT
