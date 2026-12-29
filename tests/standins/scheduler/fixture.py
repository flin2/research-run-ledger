# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Pytest fixture and controls for the local scheduler."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest


class Scheduler:
    """An isolated command environment and state inspection API."""

    def __init__(self, root, monkeypatch):
        root.mkdir()
        self.root = root
        self.state = root / "state"
        self.bin = root / "bin"
        self.bin.mkdir()
        self.monkeypatch = monkeypatch
        implementation = Path(__file__).with_name("standin.py")
        for name in (
            "sbatch",
            "squeue",
            "sacct",
            "sacctmgr",
            "scancel",
            "scontrol",
            "sinfo",
            "srun",
            "qsub",
            "qstat",
            "qdel",
            "qrerun",
            "qhold",
            "qrls",
            "qalter",
            "pbsnodes",
        ):
            wrapper = self.bin / name
            wrapper.write_text(
                f"#!{sys.executable}\nimport os, sys\n"
                f"os.execv(sys.executable, [sys.executable, {str(implementation)!r}, {name!r}, *sys.argv[1:]])\n"
            )
            wrapper.chmod(0o755)
        monkeypatch.setenv("PATH", str(self.bin) + os.pathsep + os.environ.get("PATH", ""))
        monkeypatch.setenv("RRUN_STANDIN_STATE", str(self.state))
        for name in (
            "RRUN_STANDIN_ACCOUNTING",
            "RRUN_STANDIN_SLURM_NO_RESTARTS",
            "RRUN_STANDIN_SLURM_PURGE",
            "RRUN_STANDIN_SLURM_HISTORY",
            "RRUN_STANDIN_TORQUE_PURGE",
            "RRUN_STANDIN_ACCEPTED_JSON",
            "RRUN_STANDIN_CPU_LIMIT",
            "RRUN_STANDIN_NODE",
            "RRUN_STANDIN_NODE_STATE",
        ):
            monkeypatch.delenv(name, raising=False)

    @property
    def env(self):
        return os.environ.copy()

    def command(self, *args, **kwargs):
        return subprocess.run(args, text=True, capture_output=True, check=True, env=self.env, **kwargs)

    def accounting(self, enabled):
        self.monkeypatch.setenv("RRUN_STANDIN_ACCOUNTING", "1" if enabled else "0")

    def slurm_without_restarts(self):
        self.monkeypatch.setenv("RRUN_STANDIN_SLURM_NO_RESTARTS", "1")

    def slurm_history(self, count, ended_at):
        """Add unrelated completed accounting history without spawning jobs."""
        self.monkeypatch.setenv("RRUN_STANDIN_SLURM_HISTORY", f"{count}:{ended_at}")

    def purge_after(self, scheduler, seconds):
        self.monkeypatch.setenv(f"RRUN_STANDIN_{scheduler.upper()}_PURGE", str(seconds))

    def rows(self, scheduler):
        import json
        import fcntl

        directory = self.state / scheduler
        directory.mkdir(parents=True, exist_ok=True)
        with (directory / "lock").open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            return [json.loads(path.read_text()) for path in sorted(directory.glob("job-*.json"))]

    def wait_until(self, predicate, *, timeout=10):
        """Wait for a predicate without fixed delays in a test."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(0.02)
        raise TimeoutError("scheduler condition did not become true")

    def wait(self, scheduler, job, state, *, index=None, restart=None, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            matches = [
                r
                for r in self.rows(scheduler)
                if r["id"] == int(str(job).split(".")[0].split("[")[0])
                and (index is None or r["index"] == index)
                and (restart is None or r["restart"] == restart)
            ]
            if matches and all(r["state"] == state for r in matches):
                return matches
            time.sleep(0.02)
        raise TimeoutError(f"job {job} did not reach {state}: {matches}")

    def kill_walltime(self, job, state="TIMEOUT"):
        """Kill a running allocation and retain its accounting, terminal for the walltime or in another state."""
        import fcntl
        import json

        directory = self.state / "slurm"
        with (directory / "lock").open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            for path in directory.glob("job-*.json"):
                row = json.loads(path.read_text())
                if row["id"] == int(job) and row["state"] == "RUNNING":
                    os.killpg(row["pid"], signal.SIGKILL)
                    row.update(state=state, end=time.time(), sig=signal.SIGKILL)
                    temp = path.with_suffix(".timeout.tmp")
                    temp.write_text(json.dumps(row))
                    os.replace(temp, path)

    def close(self):
        for scheduler in ("slurm", "torque"):
            rows = self.rows(scheduler)
            for row in rows:
                if row["state"] not in {"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT"}:
                    try:
                        self.command("scancel" if scheduler == "slurm" else "qdel", str(row["id"]))
                    except subprocess.CalledProcessError:
                        pass
            for row in self.rows(scheduler):
                if row.get("pid"):
                    try:
                        os.killpg(row["pid"], signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):  # ended; the number may be reused
                        pass
            for row in self.rows(scheduler):
                if row.get("supervisor"):
                    try:
                        os.killpg(row["supervisor"], signal.SIGTERM)
                    except (ProcessLookupError, PermissionError):  # ended; the number may be reused
                        pass


@pytest.fixture
def scheduler(tmp_path, monkeypatch):
    """Install scheduler commands on PATH and stop all test jobs afterward."""
    standin = Scheduler(tmp_path / "scheduler", monkeypatch)
    try:
        yield standin
    finally:
        standin.close()
