# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Portable run-card reads require no live store or configuration."""

import json

from rrun.cli import main


def test_show_card_without_configuration(tmp_path, monkeypatch, capsys):
    import rrun.commands.reads as reads

    card = {"schema": 1, "run_id": "example/run", "seal": {"number": 1, "digest": "a" * 64}}
    path = tmp_path / "run-card.json"
    path.write_text(json.dumps(card))

    def fail():
        raise AssertionError("configuration must not be read")

    monkeypatch.setattr(reads, "load_ledger_config", fail)
    assert main(["show", "--card", str(path), "--json"]) == 0
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["result"] == card
    assert main(["show", "--card", str(path)]) == 0
    assert "example/run" in capsys.readouterr().out
    assert main(["show", "--card", str(path), "run"]) == 2
    capsys.readouterr()
    path.write_text("{}")
    assert main(["show", "--card", str(path)]) == 2
