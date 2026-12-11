# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import os
import shutil
import subprocess
import sys

import pytest

from rrun.cli import main
from rrun.commands.service import service_print


def test_service_print_json(capsys):
    assert main(["service", "print", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert set(result["units"]) == {
        "rrun-reconcile.service",
        "rrun-reconcile.timer",
        "rrun-backup.service",
        "rrun-backup.timer",
    }
    path = os.path.join(os.path.dirname(os.path.abspath(sys.executable)), "rrun")
    assert f'ExecStart="{path}" reconcile' in result["units"]["rrun-reconcile.service"]
    assert f'ExecStart="{path}" backup create' in result["units"]["rrun-backup.service"]
    assert "system scheduler" in result["note"]


def test_service_print_all_ledgers(capsys):
    assert main(["service", "print", "--all-ledgers", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)["result"]
    plain = service_print(None)
    for name, content in plain["units"].items():
        if name.endswith(".timer"):
            assert result["units"][name] == content
        else:
            assert result["units"][name] == content.removesuffix("\n") + " --all-ledgers\n"
    assert "rrun reconcile --all-ledgers and rrun backup create --all-ledgers" in result["note"]


@pytest.mark.systemd
def test_units_verify(tmp_path):
    if shutil.which("systemd-analyze") is None:
        pytest.skip("requires systemd-analyze")
    units = service_print(None)["units"]
    for name, content in units.items():
        (tmp_path / name).write_text(content)
    subprocess.run(["systemd-analyze", "verify", *(str(tmp_path / name) for name in units)], check=True)
