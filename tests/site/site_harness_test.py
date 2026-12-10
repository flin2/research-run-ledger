# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the real-site harness without reaching a server."""

import json
import os
from pathlib import Path
import pwd
import socket
import subprocess
import sys

import pytest

from support.sites import write_config, write_site


_SITE_KEY = "example-site"


def _pytest_site(tmp_path, *args):
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            "--color=no",
            "--basetemp",
            str(tmp_path / "pytest"),
            str(Path(__file__).with_name("site_runs_test.py")),
            *args,
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=90,
    )


@pytest.fixture
def site_env(monkeypatch):
    for name in ("CONFIG", "DEADLINE", "OLD_JOB", "REPORT"):
        monkeypatch.delenv(f"RRUN_SITE_{name}", raising=False)
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    monkeypatch.setenv("RRUN_SITE_KEYS", _SITE_KEY)


@pytest.mark.parametrize("opt_in", [False, True], ids=["default", "opt-in"])
def test_site_harness_opt_in(tmp_path, site_env, opt_in):
    result = _pytest_site(tmp_path, *(("--run-site",) if opt_in else ()))
    output = result.stdout + result.stderr
    if opt_in:
        assert result.returncode == 1, output
        assert "--run-site requires RRUN_SITE_CONFIG" in output
    else:
        assert result.returncode == 0 and "2 skipped" in output, output


def test_site_harness_with_stand_in(tmp_path, site_env, scheduler, tool_env, monkeypatch):
    backup = tmp_path / "backup"
    backup.mkdir()
    root = tmp_path / "root"
    root.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    user = pwd.getpwuid(os.getuid()).pw_name
    write_site(
        tool_env,
        _SITE_KEY,
        user=user,
        alias="local",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "torque", "poll_min_seconds": 0},
            "storage": {"root": str(root), "scratch": {"default": str(scratch)}},
            "capabilities": {"attest_writers_stopped": True},
        },
    )
    target = f"dir:{backup}"
    write_config(
        tool_env,
        values={
            "store": {"home": "local", "path": "$HOME/site-trial-store"},
            "backup": {"targets": [target], "off_disk": [target]},
        },
    )

    # The stand-in backup models a second filesystem without requiring a mount.
    cli = scheduler.bin / "rrun"
    cli.write_text(
        f"#!{sys.executable}\n"
        "from rrun.store import offdisk\n"
        "from rrun.cli import main\n"
        f"offdisk._directory_on_other_device = lambda connection, location: location == {target!r}\n"
        "raise SystemExit(main())\n",
        encoding="utf-8",
    )
    cli.chmod(0o755)
    report = tmp_path / "report"
    monkeypatch.setenv("RRUN_STANDIN_USER", user)
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    monkeypatch.setenv("RRUN_SITE_CONFIG", tool_env["XDG_CONFIG_HOME"])
    monkeypatch.setenv("RRUN_SITE_REPORT", str(report))
    monkeypatch.setenv("RRUN_SITE_DEADLINE", "30s")

    result = _pytest_site(tmp_path, "--run-site")
    assert result.returncode == 0 and "1 passed" in result.stdout, result.stdout + result.stderr
    (path,) = report.glob("*.json")
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["site_key"] == _SITE_KEY
    assert record["driver"] == record["scheduler_name"] == "torque"
    assert record["scheduler_version"] == "qstat stand-in"
    assert record["python_version"] == sys.version.split()[0]
    assert record["run_id"] == record["show"]["run"]["run_id"]
    assert len(record["job_ids"]) == 1
    assert record["timings_seconds"]["wait"] > 0
    assert record["show"]["facts"]["site_data"] == "cleaned"
    assert (Path(tool_env["HOME"]) / "site-trial-store" / "store.sqlite3").is_file()
    assert not any(path.is_dir() for path in (root / record["run_id"].split("/")[0] / "runs").iterdir())
