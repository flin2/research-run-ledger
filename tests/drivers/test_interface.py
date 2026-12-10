# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Conformance checks for shipped and third-party driver classes."""

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
import os
from pathlib import Path
import pwd
import sys

import pytest

import rrun.endpoint as endpoint
from rrun.codes import LedgerError
from rrun.common.session import endpoint_modules, open_site_session
from rrun.common.transport import LocalProcessTransport
from rrun.drivers.base import Accounting, Driver, Execution, Observation, PARTS, load_driver
from rrun.drivers.direct import DirectDriver
from rrun.drivers.slurm import SlurmDriver
from rrun.drivers.torque import TorqueDriver
from rrun.model.evidence import JobEvidence, merge
from rrun.sites.config import load_ledger_config
from rrun.sites.tables import load_site_file

sys.path.insert(0, str(Path(__file__).parent))
from example_driver import ToyDriver  # noqa: E402


@pytest.fixture(params=[SlurmDriver, TorqueDriver, DirectDriver, ToyDriver])
def driver_class(request):
    return request.param


def test_driver_declarations(driver_class):
    assert driver_class.name
    assert isinstance(driver_class.capabilities, frozenset)
    assert driver_class.capabilities <= PARTS
    for part in driver_class.capabilities:
        assert getattr(driver_class, part) is not getattr(Driver, part)


def test_missing_parts_refuse_by_name(driver_class):
    driver = driver_class("cluster1")
    args = {
        "submit": ((), {"session": None, "request": {}}),
        "observe": ((), {"session": None, "user": "alice", "since": 1767225600, "receipts": []}),
        "accounting": ((None,), {}),
        "cancel": ((), {"session": None, "jobs": []}),
        "alter": ((), {"session": None, "jobs": [], "changes": {}}),
        "capacity": ((), {"session": None, "user": "alice"}),
        "exec_in_job": ((), {"session": None, "job": "1", "argv": []}),
    }
    for part in PARTS - driver.capabilities:
        positional, keyword = args[part]
        with pytest.raises(LedgerError) as raised:
            getattr(driver, part)(*positional, **keyword)
        assert raised.value.code == "driver_capability_missing"
        assert part in raised.value.message and driver.name in raised.value.message


@pytest.mark.parametrize(("native_state", "state", "exit_code"), [("DONE", "succeeded", 0), ("ERROR", "failed", 3)])
def test_registry_and_site_file(tmp_path, native_state, state, exit_code):
    directory = tmp_path / "rrun" / "sites"
    directory.mkdir(parents=True)
    source = Path("tests/fixtures/sites/cluster1.toml").read_text()
    user = pwd.getpwuid(os.getuid()).pw_name
    (directory / "cluster1.toml").write_text(
        source.replace('driver = "slurm"', 'driver = "example_driver:ToyDriver"')
        .replace('user = "alice"', f'user = "{user}"')
        .replace('hostnames = ["login*.cluster1.example.edu"]', 'hostnames = ["*"]')
    )
    config = load_ledger_config({"XDG_CONFIG_HOME": str(tmp_path), "HOME": str(tmp_path)})
    site = load_site_file("cluster1", config=config)
    cls = load_driver(site.tables["scheduler"]["driver"])
    assert cls is ToyDriver
    driver = cls(site.key, capabilities=site.tables["capabilities"])
    snapshot = tmp_path / "snapshot.txt"
    script = tmp_path / "toysched"
    script.write_text(
        f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
        f"assert sys.argv[1:] == ['--user', {user!r}]\n"
        f"sys.stdout.write(Path({str(snapshot)!r}).read_text())\n"
    )
    script.chmod(0o700)
    command_path = os.pathsep.join((str(tmp_path), os.environ.get("PATH", os.defpath)))
    transport = LocalProcessTransport(sys.executable, cwd=tmp_path, env={"PATH": command_path})
    receipt = tmp_path / "exit_status.37.r0"
    poll = {
        "user": user,
        "since": 1767225600,
        "receipts": [{"job_id": "37", "path": str(receipt)}],
        "timeout": 5,
    }

    with open_site_session(
        site,
        config,
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=["observe"],
        transport=transport,
    ) as session:
        snapshot.write_text("37 ACTIVE\n")
        running = driver.observe(session, **poll)
        snapshot.write_text(f"37 {native_state}\n")
        receipt.write_text(f"{exit_code}\n")
        terminal = driver.observe(session, **poll)
    for observation, native, canonical in [(running, "ACTIVE", "running"), (terminal, native_state, state)]:
        assert observation.complete, observation.error
        assert observation.site == "cluster1" and observation.scheduler == "toysched"
        assert observation.accounting.status == "not_supported"
        assert observation.observed_at.tzinfo == timezone.utc
        assert set(observation.executions) == {("37", None, 0)}
        execution = observation.executions[("37", None, 0)]
        assert (execution.evidence.scheduler_state, execution.state) == (native, canonical)
    key = ("37", None, 0)
    first, second = running.executions[key], terminal.executions[key]
    assert second.evidence.exit_receipt == exit_code
    result = merge("toysched", first.evidence, second.evidence, old_state=first.state, new_state=second.state)
    assert result.evidence == second.evidence


def test_legacy_slurm_merge_matches_canonical_states():
    old = JobEvidence(scheduler_state="COMPLETED", restart=0)
    new = JobEvidence(scheduler_state="RUNNING", restart=0)
    legacy = merge("slurm", old, new)
    assert legacy.evidence is old
    assert merge("slurm", old, new, old_state="succeeded", new_state="running") == legacy


def test_registry_shipped_and_invalid_specs():
    assert load_driver("slurm") is SlurmDriver
    assert load_driver("torque") is TorqueDriver
    with pytest.raises(LedgerError) as raised:
        load_driver("missing_driver")
    assert raised.value.code == "driver_unknown" and "scheduler.driver" in raised.value.message


def test_records_are_frozen():
    source = {("1", None, 0): Execution(JobEvidence(), "unknown")}
    record = Observation("site", "example", datetime.now(timezone.utc), True, source, Accounting("available"))
    source.clear()
    assert len(record.executions) == 1
    with pytest.raises(TypeError):
        record.executions[("2", None, 0)] = Execution(JobEvidence(), "unknown")
    with pytest.raises(FrozenInstanceError):
        record.complete = False


def test_execution_requires_canonical_state():
    with pytest.raises(TypeError):
        Execution(JobEvidence())
    with pytest.raises(ValueError, match="invalid execution state"):
        Execution(JobEvidence(scheduler_state="ACTIVE"), "ACTIVE")
    execution = Execution(JobEvidence(scheduler_state="ACTIVE"), "running")
    assert (execution.evidence.scheduler_state, execution.state) == ("ACTIVE", "running")
