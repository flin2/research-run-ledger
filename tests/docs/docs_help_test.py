# SPDX-License-Identifier: GPL-3.0-or-later
"""Check help examples for all command paths."""

import argparse

import pytest

from rrun.cli import _parser, main


def command_paths(parser, path=()):
    yield path
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                yield from command_paths(child, (*path, name))


@pytest.mark.parametrize("path", list(command_paths(_parser())), ids=lambda path: " ".join(path) or "rrun")
def test_help_example(path, capsys):
    assert main([*path, "--help"]) == 0
    lines = capsys.readouterr().out.splitlines()
    prefix = " ".join(("rrun", *path))
    assert any(line.startswith("rrun ") and (line == prefix or line.startswith(prefix + " ")) for line in lines)
