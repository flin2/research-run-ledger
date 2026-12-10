# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
import io
import json

from rrun.cli import main


def test_stdin_and_result(monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    monkeypatch.setattr("sys.stdin", io.StringIO("squeue -j 42"))
    assert main(["guard", "--json"]) == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["result"]["verdict"] == "block"
    assert payload["error"]["code"] == "guard_blocked"


def test_argv_config(monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    directory = tmp_path / "rrun"
    directory.mkdir()
    (directory / "config.toml").write_text('[guard]\nsites = ["cluster"]\n[alias]\ncluster = "local"\n')
    assert main(["guard", "--json", "--", "sbatch", "job.sh"]) == 3
    assert json.loads(capsys.readouterr().out)["result"]["classes"][0]["class"] == "raw_submission"
    assert main(["guard", "--json", "--", "echo", "hello"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["verdict"] == "allow"


def test_invalid_shell(monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    assert main(["guard", "--json", "--", "echo 'broken"]) == 2
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "usage"
