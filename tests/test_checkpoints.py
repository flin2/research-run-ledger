# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Verify the test-only checkpoint stop switch."""

import os
from pathlib import Path
import subprocess
import sys

from rrun import __version__
from rrun.common.checkpoints import test_items as parsed_test_items
from support.launcher import ROOT, run_launched


def test_named_checkpoint_exits_without_cleanup(tmp_path: Path) -> None:
    after = tmp_path / "after"
    finally_marker = tmp_path / "finally"
    atexit_marker = tmp_path / "atexit"
    result = run_launched(
        "support.launcher:checkpoint_target",
        ["STOP", str(after), str(finally_marker), str(atexit_marker)],
        env={"RRUN_TEST": "checkpoint=STOP"},
    )

    assert result.returncode == 86
    assert not after.exists()
    assert not finally_marker.exists()
    assert not atexit_marker.exists()


def test_other_checkpoint_name_runs_to_completion(tmp_path: Path) -> None:
    after = tmp_path / "after"
    finally_marker = tmp_path / "finally"
    atexit_marker = tmp_path / "atexit"
    result = run_launched(
        "support.launcher:checkpoint_target",
        ["STOP", str(after), str(finally_marker), str(atexit_marker)],
        env={"RRUN_TEST": "checkpoint=OTHER"},
    )

    assert result.returncode == 0
    assert after.read_text(encoding="utf-8") == "continued\n"
    assert finally_marker.read_text(encoding="utf-8") == "finally ran\n"
    assert atexit_marker.read_text(encoding="utf-8") == "atexit ran\n"


def test_launcher_preserves_all_test_items() -> None:
    result = run_launched(
        "support.launcher:checkpoint_items_target",
        env={"RRUN_TEST": "checkpoint=STOP,endpoint=alpha=beta"},
    )

    assert result.returncode == 0
    assert result.stdout == '{"items": {"endpoint": "alpha=beta"}}\n'


def test_invalid_test_items_name_the_offending_item() -> None:
    for item in ("missing_separator", "=empty-name"):
        result = run_launched(
            "support.launcher:checkpoint_items_target",
            env={"RRUN_TEST": item},
        )

        assert result.returncode != 0
        assert item in result.stderr


def test_production_entry_point_ignores_test_variable() -> None:
    env = os.environ.copy()
    env["RRUN_TEST"] = "checkpoint=STOP"
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), str(ROOT)])
    result = subprocess.run(
        [sys.executable, "-m", "rrun", "--version"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert result.stdout == f"rrun {__version__}\n"


def test_no_test_items_without_hook_installation() -> None:
    assert parsed_test_items() == {}
