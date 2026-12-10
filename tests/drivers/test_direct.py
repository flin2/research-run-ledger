# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Direct observation with recorded systemctl output and an optional user unit."""

import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from rrun.drivers.direct import DirectDriver
from rrun.endpoint.direct import observe_direct

JOB = "direct-012345abcdef"


class LocalSession:
    def request(self, op, args, timeout):
        assert op == "observe_direct"
        return observe_direct(args, None)


@pytest.fixture
def systemctl(tmp_path):
    script = tmp_path / "systemctl"
    script.write_text(
        f"#!{sys.executable}\n"
        "import pathlib, sys\n"
        f"p = pathlib.Path({str(tmp_path)!r})\n"
        "if 'list-units' in sys.argv:\n"
        " print((p / 'list').read_text())\n"
        "else:\n"
        " unit = sys.argv[-1]\n"
        " path = p / unit\n"
        " if path.exists(): print(path.read_text())\n"
        " else: print('LoadState=not-found'); sys.exit(1)\n"
    )
    script.chmod(0o700)
    (tmp_path / "list").write_text("")
    return script


def poll(script, state):
    return DirectDriver("site", commands={"systemctl": str(script)}).observe(
        LocalSession(), user="alice", since=1767225600, receipts=[{"job_id": JOB, "path": str(state)}]
    )


def row(state="active", sub="running", result="success", code="exited", status=0, end=""):
    return (
        f"Id=rrun-{JOB}.service\nActiveState={state}\nSubState={sub}\nResult={result}\n"
        f"ExecMainCode={code}\nExecMainStatus={status}\nExecMainStartTimestamp=100\n"
        f"ExecMainExitTimestamp={end}\nLoadState=loaded\n"
    )


def test_recorded_states_receipts_and_restart(tmp_path, systemctl):
    state = tmp_path / "state"
    state.mkdir()
    unit = tmp_path / f"rrun-{JOB}.service"
    captured = Path("tests/fixtures/scheduler/direct/units-unknown-version.txt").read_text()
    unit.write_text(captured.split("\n\n")[0].replace("job-a.service", f"rrun-{JOB}.service"))
    running = poll(systemctl, state)
    assert running.complete, running.error
    assert running.executions[(JOB, None, 0)].state == "running"
    unit.write_text(captured.split("\n\n")[1].replace("job-b.service", f"rrun-{JOB}.service"))
    assert poll(systemctl, state).executions[(JOB, None, 0)].state == "failed"
    for result, code, value, expected, signal in [
        ("success", "exited", 0, "succeeded", None),
        ("exit-code", "exited", 7, "failed", None),
        ("signal", "killed", 9, "failed", 9),
    ]:
        unit.write_text(row("failed" if result != "success" else "inactive", "dead", result, code, value, "200"))
        execution = poll(systemctl, state).executions[(JOB, None, 0)]
        assert (execution.state, execution.evidence.exit_signal) == (expected, signal)
    unit.unlink()
    assert poll(systemctl, state).executions[(JOB, None, 0)].state == "unknown"
    (state / f"exit_status.{JOB}.r0").write_text("1\n")
    (state / f"exit_status.{JOB}.r1").write_text("0\n")
    observation = poll(systemctl, state)
    assert observation.complete, observation.error
    assert observation.executions[(JOB, None, 0)].state == "failed"
    assert observation.executions[(JOB, None, 1)].state == "succeeded"


def test_unit_listing_and_bad_receipt(tmp_path, systemctl):
    (tmp_path / "list").write_text(f"rrun-{JOB}.service loaded active running example\n")
    (tmp_path / f"rrun-{JOB}.service").write_text(row())
    driver = DirectDriver("site", commands={"systemctl": str(systemctl)})
    result = driver.observe(LocalSession(), user="alice", since=1767225600, receipts=[])
    assert result.complete and result.executions[(JOB, None, 0)].state == "running"
    (tmp_path / f"exit_status.{JOB}.r0").write_text("broken")
    assert not poll(systemctl, tmp_path).complete


@pytest.mark.systemd
def test_real_systemd_unit(tmp_path):
    if shutil.which("systemd-run") is None:
        pytest.skip("requires systemd-run")
    job = "direct-" + uuid.uuid4().hex[:12]
    unit = f"rrun-{job}.service"
    state = tmp_path / "state"
    state.mkdir()
    receipt = state / f"exit_status.{job}.r0"
    command = ["systemd-run", "--user", "--unit", unit, "/bin/sh", "-c", f"sleep 3; echo 0 > {receipt}"]
    try:
        subprocess.run(command, check=True, capture_output=True, timeout=10)
        driver = DirectDriver("site")
        poll_args = {"user": "alice", "since": 1767225600, "receipts": [{"job_id": job, "path": str(state)}]}
        observed = driver.observe(LocalSession(), **poll_args)
        assert observed.complete, observed.error
        assert observed.executions[(job, None, 0)].state == "running"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            observed = driver.observe(LocalSession(), **poll_args)
            assert observed.complete, observed.error
            if observed.executions[(job, None, 0)].state == "succeeded":
                break
            time.sleep(0.2)
        assert observed.executions[(job, None, 0)].state == "succeeded"
    finally:
        subprocess.run(["systemctl", "--user", "stop", unit], capture_output=True, timeout=10)


def test_framed_direct_session_uses_configured_python38(tmp_path, python38):
    import os
    import pwd
    import shlex

    import rrun.endpoint as endpoint
    from rrun.common.session import Session, endpoint_modules
    from rrun.common.transport import LocalProcessTransport

    script = tmp_path / "systemctl"
    script.write_text(
        f"#!/bin/sh\ncase $2 in\n  list-units) exit 0 ;;\n  show) printf '%s\\n' {shlex.quote(row())} ;;\nesac\n"
    )
    script.chmod(0o700)
    state = tmp_path / "state"
    state.mkdir()
    shell_bin = tmp_path / "bin"
    shell_bin.mkdir()
    (shell_bin / "sh").symlink_to("/bin/sh")
    (shell_bin / "id").symlink_to(shutil.which("id"))
    (shell_bin / "hostname").symlink_to(shutil.which("hostname"))
    with Session.open(
        LocalProcessTransport(python38, cwd=tmp_path, env={"PATH": str(shell_bin)}),
        user=pwd.getpwuid(os.getuid()).pw_name,
        hostnames=["*"],
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=["direct"],
    ) as session:
        result = DirectDriver("site", commands={"systemctl": str(script)}).observe(
            session, user="alice", since=1767225600, receipts=[{"job_id": JOB, "path": str(state)}]
        )
    assert result.complete, result.error
    assert result.executions[(JOB, None, 0)].state == "running"


def test_direct_endpoint_bounds_blocked_receipt(tmp_path, systemctl, monkeypatch):
    from threading import Event
    from time import monotonic

    from rrun.model.parsers.direct import SYSTEMCTL_ARGS

    receipt = tmp_path / f"exit_status.{JOB}.r0"
    receipt.touch()
    started, unblock = Event(), Event()

    def wait_for_unblock(*args, **kwargs):
        started.set()
        unblock.wait()
        return "0"

    monkeypatch.setattr(Path, "read_text", wait_for_unblock)
    before = monotonic()
    try:
        with pytest.raises(TimeoutError, match="receipt read budget"):
            observe_direct(
                {
                    "systemctl": str(systemctl),
                    "properties": SYSTEMCTL_ARGS[2].removeprefix("--property=") + ",LoadState",
                    "receipts": [{"job_id": JOB, "path": str(receipt)}],
                    "timeout": 0.2,
                },
                None,
            )
        assert started.is_set()
        assert monotonic() - before < 1.5
    finally:
        unblock.set()
