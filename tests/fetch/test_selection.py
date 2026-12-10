# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Selection and naming for sealed retrievals."""

import json
from types import SimpleNamespace

import pytest

from rrun.codes import LedgerError
from rrun.commands.fetch import checked_selection, destination, selection
from rrun.common.sites import ABSENT


ENTRIES = [
    {"path": "logs", "type": "dir"},
    {"path": "output", "type": "dir"},
    {"path": "output/a", "type": "dir"},
    {"path": "output/a/x", "type": "file", "size": 7, "sha256": "a" * 64, "exec": False},
    {"path": "output/b", "type": "file", "size": 3, "sha256": "b" * 64, "exec": False},
]


def test_selection_includes_ancestors_and_directory_descendants():
    entries, digest, size = selection(ENTRIES, ["output/a/x"])
    assert [e["path"] for e in entries] == ["output", "output/a", "output/a/x"]
    assert size == 7
    assert selection(ENTRIES, ["output/a"])[1] == digest
    assert selection(ENTRIES, None)[2] == 10
    with pytest.raises(LedgerError, match="no sealed paths"):
        selection(ENTRIES, ["output/missing"])


def test_selection_gate_uses_selected_bytes():
    site = SimpleNamespace(tables={"transfer": {"direct_max_bytes": 8}})
    config = SimpleNamespace(values={"transfer": {"command": ABSENT}})
    assert checked_selection(ENTRIES, ["output/a"], site, config)[-1] == "builtin"
    with pytest.raises(LedgerError) as exc:
        checked_selection(ENTRIES, None, site, config)
    assert exc.value.code == "transfer_needed"


def test_destination_keeps_selections_and_seals_separate(tmp_path):
    digest = "a" * 64
    selected = "b" * 64
    first = destination(tmp_path, "run", 1, digest, selected)
    assert first.name == "run.only-bbbbbbbb"
    first.mkdir()
    (first / "run-card.json").write_text(json.dumps({"seal": {"number": 1, "digest": digest}}))
    assert destination(tmp_path, "run", 1, digest, selected) == first
    assert destination(tmp_path, "run", 2, "c" * 64, selected).name == "run.cccccccccccc.only-bbbbbbbb"
    assert destination(tmp_path, "run", 1, digest, None).name == "run"
