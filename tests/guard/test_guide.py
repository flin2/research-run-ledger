# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
import argparse
import re
from pathlib import Path

from rrun.cli import _parser, main

ROOT = Path(__file__).resolve().parents[2]


def test_guide_matches_cli_and_conventions(capsys):
    guide = (ROOT / "docs/agents.md").read_text()
    assert (ROOT / "src/rrun/data/agents.md").read_text() == guide
    parser = _parser()
    subparsers = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    for command in re.findall(r"`rrun ([a-z-]+)(?: ([a-z][a-z-]*))?", guide):
        assert command[0] in subparsers.choices
        if command[1]:
            parent = subparsers.choices[command[0]]
            children = next(a for a in parent._actions if isinstance(a, argparse._SubParsersAction))
            assert command[1] in children.choices
    conventions = (ROOT / "docs/conventions.md").read_text()
    for name in re.findall(r"^- `([a-z]+)` \(", guide, re.MULTILINE):
        assert re.search(r"\| " + name + r" \|", conventions)
    assert main(["guard", "--guide"]) == 0
    assert capsys.readouterr().out == guide
