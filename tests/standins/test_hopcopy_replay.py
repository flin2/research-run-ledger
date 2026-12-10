# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Replay every fixture through the executable stand-in."""

import json
import os
from pathlib import Path
import string
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
CASES = sorted(p for p in (ROOT / "tests/fixtures/hopcopy").glob("*.json") if p.name != "caller_contract.json")
COMMAND = ROOT / "tests/standins/hopcopy/hopcopy"


@pytest.mark.parametrize("path", CASES, ids=lambda p: p.stem)
def test_replay(path):
    case = json.loads(path.read_text())
    names = {name for arg in case["argv"] for _, name, _, _ in string.Formatter().parse(arg) if name}
    values = {name: "value-" + name for name in names}
    env = dict(os.environ, RRUN_HOPCOPY_VALUES=json.dumps(values))
    result = subprocess.run(
        [sys.executable, str(COMMAND), *(arg.format_map(values) for arg in case["argv"])],
        env=env,
        text=True,
        capture_output=True,
    )
    assert result.returncode == case["exit"]
    assert result.stdout.splitlines() == case["stdout_lines"]
    assert not result.stderr


def test_unmatched():
    result = subprocess.run([sys.executable, str(COMMAND), "bad"], text=True, capture_output=True)
    assert result.returncode == 2
    assert json.loads(result.stdout)["error"]["code"] == "usage"
    assert "bad" in json.loads(result.stdout)["error"]["message"]
