# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Scratch recovery requires corroborating evidence and refuses unsafe trees."""

import json
from pathlib import Path
import shlex
import socket
import sys

import pytest

from rrun.endpoint import reconcile


# Scratch removal reads /proc and needs cgroups; elsewhere it correctly stays pending.
LINUX_ONLY = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")


def setup_scratch(tmp_path, driver="slurm", *, scratch_parent=None):
    root = tmp_path / "run"
    state = root / "state"
    state.mkdir(parents=True)
    place = (scratch_parent if scratch_parent is not None else tmp_path) / "scratch"
    place.mkdir()
    target = place / "rrun-123"
    target.mkdir()
    job_id = "42" if driver == "slurm" else "direct-0123456789ab"
    attempt = f"{job_id}.r0"
    run_id = "example/run"
    owner = {
        "schema": 1,
        "run_id": run_id,
        "job": job_id,
        "attempt": attempt,
        "host": "node001" if driver == "slurm" else socket.gethostname(),
        "scratch_path": str(target),
    }
    (root / "launch.json").write_text(
        json.dumps(
            {
                "run_id": run_id,
                "dir_run": str(root),
                "driver": driver,
                "scratch_place": str(place),
                "node_scratch": None,
                "process_tracking": "cgroup",
            }
        )
    )
    (state / ("cleanup." + attempt)).write_text(
        json.dumps({"schema": 1, "state": "pending", "scratch_path": str(target)})
    )
    (state / ("scratch_owner." + attempt + ".json")).write_text(json.dumps(owner))
    (state / ("attempt_started." + attempt)).write_text("100\n")
    (target / ".rrun-owner.json").write_text(json.dumps(owner))
    (target / "data").write_text("scratch")
    args = {
        "run_directory": str(root),
        "run_id": run_id,
        "attempt": attempt,
        "expected_root": str(place),
        "job_ids": [{"id": job_id, "array_spec": None}],
        "user": "alice",
        "since": "1970-01-01T00:00:00",
        "commands": {},
    }
    return args, target, state


def commands(*, accounting=True, node="IDLE", track=True):
    def command(argv):
        if argv[0] == "scontrol" and argv[1:] == ["show", "config"]:
            return "ProctrackType = " + ("proctrack/cgroup" if track else "proctrack/linuxproc")
        if argv[0] == "squeue":
            return ""
        if argv[0] == "sacct":
            return "42|42|COMPLETED|0:0|90|99|120|node001|1|20|0\n" if accounting else ""
        if argv[0] == "scontrol":
            return "NodeName=node001 State=" + node + "\n"
        raise AssertionError(argv)

    return command


@LINUX_ONLY
def test_shared_removal_requires_terminal_accounting_and_healthy_node(tmp_path, monkeypatch):
    args, target, state = setup_scratch(tmp_path)
    for fake in (commands(accounting=False), commands(node="DOWN"), commands(track=False)):
        monkeypatch.setattr(reconcile, "_command", fake)
        assert reconcile.recover_shared(args, None)["state"] == "pending"
        assert target.is_dir()
    monkeypatch.setattr(reconcile, "_command", commands())
    result = reconcile.recover_shared(args, None)
    assert result["state"] == "removed", result
    assert not target.exists()
    assert json.loads((state / "cleanup.42.r0").read_text())["state"] == "removed"


@LINUX_ONLY
@pytest.mark.parametrize(
    "load,active,kill,populated,removed",
    [
        ("loaded", "active", "control-group", 1, False),
        ("loaded", "inactive", "control-group", 0, True),
        ("loaded", "inactive", "control-group", 1, False),
        ("loaded", "inactive", "process", 0, False),
        ("loaded", "failed", "control-group", 0, True),
        ("not-found", "inactive", "control-group", None, True),
    ],
)
def test_direct_scratch_needs_stopped_unit_and_empty_cgroup(
    tmp_path, monkeypatch, load, active, kill, populated, removed
):
    args, target, state = setup_scratch(tmp_path, "direct")
    unit = "rrun-direct-0123456789ab.service"
    cgroups = tmp_path / "cgroups"
    monkeypatch.setattr(reconcile, "_CGROUP_ROOT", str(cgroups))
    group = ""
    if populated is not None:
        group = "/app.slice/" + unit
        directory = cgroups / group.lstrip("/")
        directory.mkdir(parents=True)
        (directory / "cgroup.events").write_text(f"populated {populated}\nfrozen 0\n")
    fields = f"LoadState={load}\nActiveState={active}\nKillMode={kill}\nControlGroup={group}"
    systemctl = tmp_path / "systemctl"
    systemctl.write_text(
        '#!/bin/sh\n[ "$1 $2 ${6}" = "--user show ' + unit + '" ] || exit 2\n'
        f"printf '%s\\n' {shlex.quote(fields)}\nexit {int(load == 'not-found')}\n"
    )
    systemctl.chmod(0o755)
    args["commands"]["systemctl"] = str(systemctl)
    result = reconcile.recover_shared(args, None)
    assert result["state"] == ("removed" if removed else "pending"), result
    assert target.exists() is not removed
    receipt = json.loads((state / ("cleanup." + args["attempt"])).read_text())
    if removed:
        assert receipt["evidence"]["unit"] == unit


def test_scratch_symlink_out_is_never_followed(tmp_path, monkeypatch):
    args, target, _ = setup_scratch(tmp_path)
    outside = tmp_path / "outside"
    outside.write_text("keep")
    (target / "link").symlink_to(outside)
    monkeypatch.setattr(reconcile, "_command", commands())
    result = reconcile.recover_shared(args, None)
    assert result["state"] == "pending"
    assert outside.read_text() == "keep" and target.is_dir()


@LINUX_ONLY
def test_recovery_refuses_symlink_below_frozen_root(tmp_path, monkeypatch):
    alias = tmp_path / "alias"
    alias.symlink_to(tmp_path, target_is_directory=True)
    args, target, state = setup_scratch(tmp_path, scratch_parent=alias)
    outside = tmp_path / "outside"
    target.rename(outside)
    target.symlink_to(outside, target_is_directory=True)
    monkeypatch.setattr(reconcile, "_command", commands())
    result = reconcile.recover_shared(args, None)
    assert result["state"] == "pending", result
    assert target.is_symlink()
    assert (outside / "data").read_text() == "scratch"
    assert not (state / "reconcile.cleanup.42.r0.json").exists()


@pytest.mark.parametrize("side", ["inside", "outside"])
def test_mismatching_owner_stays_pending(tmp_path, monkeypatch, side):
    args, target, state = setup_scratch(tmp_path)
    owner = target / ".rrun-owner.json" if side == "inside" else state / "scratch_owner.42.r0.json"
    value = json.loads(owner.read_text())
    value["run_id"] = "other/run"
    owner.write_text(json.dumps(value))
    monkeypatch.setattr(reconcile, "_command", commands())
    assert reconcile.recover_shared(args, None)["state"] == "pending"
    assert target.is_dir()


@LINUX_ONLY
@pytest.mark.parametrize("without_restarts", [False, True])
def test_node_recovery_job_is_pinned_and_can_complete(tmp_path, monkeypatch, python38, without_restarts):
    import os
    import socket
    import subprocess
    from types import SimpleNamespace

    from rrun.endpoint import launcher, submit

    alias = tmp_path / "alias"
    alias.symlink_to(tmp_path, target_is_directory=True)
    args, target, state = setup_scratch(tmp_path, scratch_parent=alias)
    root = state.parent
    launch = json.loads((root / "launch.json").read_text())
    launch["node_scratch"] = launch["scratch_place"]
    launch["scratch_place"] = None
    (root / "launch.json").write_text(json.dumps(launch))
    host = socket.gethostname().split(".", 1)[0]
    for path in (target / ".rrun-owner.json", state / "scratch_owner.42.r0.json"):
        owner = json.loads(path.read_text())
        owner["host"] = host
        path.write_text(json.dumps(owner))
    (root / "launcher.py").write_text(Path(launcher.__file__).read_text())
    bindir = tmp_path / "bin"
    bindir.mkdir()
    row = "42|42|COMPLETED|0:0|90|99|120|" + host + "|1|20"
    accounting = "#!/bin/sh\n"
    if without_restarts:
        accounting += """for arg do
    case "$arg" in
        *,Restarts) echo 'sacct: error: Invalid field requested: "Restarts"' >&2; exit 1 ;;
    esac
done
"""
    else:
        row += "|0"
    accounting += f"echo '{row}'\n"
    for name, text in {
        "scontrol": '#!/bin/sh\nif [ "$1" = show ]; then echo "ProctrackType = proctrack/cgroup"; else echo "NodeName='
        + host
        + ' State=IDLE"; fi\n',
        "squeue": "#!/bin/sh\nexit 0\n",
        "sacct": accounting,
    }.items():
        path = bindir / name
        path.write_text(text)
        path.chmod(0o755)
    args["commands"] = {name: str(bindir / name) for name in ("scontrol", "squeue", "sacct")}
    args["program"] = Path(reconcile.__file__).read_text()
    args["python"] = python38
    submitted = []
    monkeypatch.setattr(submit, "_run", lambda argv: submitted.append(argv) or (0, "85\n", ""))
    context = SimpleNamespace(checkpoint=lambda _: None)
    first = reconcile.submit_node_recovery(args, context)
    assert first["id"] == "85"
    assert "--nodelist=" + host in submitted[0]
    assert reconcile.submit_node_recovery(args, context)["id"] == "85"
    assert len(submitted) == 1
    env = dict(os.environ, SLURM_JOB_ID="85")
    completed = subprocess.run([submitted[0][-1]], env=env, capture_output=True, text=True, timeout=15)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert not target.exists()
    receipt = json.loads((state / "cleanup.42.r0").read_text())
    assert receipt["state"] == "removed"
    assert receipt["scratch_path"] == str(target)


def test_node_recovery_unknown_started_marker_is_never_resubmitted(tmp_path, monkeypatch):
    import sys
    from types import SimpleNamespace
    from rrun.endpoint import submit

    args, target, state = setup_scratch(tmp_path)
    root = state.parent
    launch = json.loads((root / "launch.json").read_text())
    launch["node_scratch"] = launch["scratch_place"]
    launch["scratch_place"] = None
    (root / "launch.json").write_text(json.dumps(launch))
    args["program"] = Path(reconcile.__file__).read_text()
    args["python"] = sys.executable
    monkeypatch.setattr(reconcile, "_command", commands())
    monkeypatch.setattr(submit, "_run", lambda argv: (1, "", "lost reply"))
    monkeypatch.setattr(submit, "_find", lambda *args: (None, "not found"))
    ctx = SimpleNamespace(checkpoint=lambda _: None)
    assert "unknown" in reconcile.submit_node_recovery(args, ctx)["reason"]
    monkeypatch.setattr(submit, "_run", lambda argv: pytest.fail("must not submit twice"))
    assert "unknown" in reconcile.submit_node_recovery(args, ctx)["reason"]
    assert target.exists()


@LINUX_ONLY
def test_shared_scratch_takes_precedence_when_site_also_has_node_scratch(tmp_path, monkeypatch):
    args, target, state = setup_scratch(tmp_path)
    launch_path = state.parent / "launch.json"
    launch = json.loads(launch_path.read_text())
    launch["node_scratch"] = "/node/scratch"
    launch_path.write_text(json.dumps(launch))
    inspection = reconcile.inspect_state({"run_directory": str(state.parent)}, None)
    assert inspection["node_local"] is False
    monkeypatch.setattr(reconcile, "_command", commands())
    assert reconcile.recover_shared(args, None)["state"] == "removed"
    assert not target.exists()


def test_frozen_scratch_root_change_is_pending(tmp_path, monkeypatch):
    args, target, _ = setup_scratch(tmp_path)
    args["expected_root"] = str(tmp_path / "different-place")
    monkeypatch.setattr(reconcile, "_command", commands())
    outcome = reconcile.recover_shared(args, None)
    assert outcome["state"] == "pending" and "root changed" in outcome["reason"]
    assert target.exists()


def test_missing_and_malformed_cleanup_receipts_are_reported_pending(tmp_path):
    args, target, state = setup_scratch(tmp_path)
    (state / "cleanup.42.r0").unlink()
    (state / "cleanup.not-an-attempt").write_text("broken")
    result = reconcile.inspect_state({"run_directory": args["run_directory"]}, None)
    by_attempt = {item["attempt"]: item for item in result["cleanup"]}
    assert by_attempt["42.r0"]["receipt"]["scratch_path"] == str(target)
    assert "missing" in by_attempt["42.r0"]["error"]
    assert "invalid" in by_attempt["not-an-attempt"]["error"]
    assert target.exists()


@pytest.mark.parametrize(
    "case",
    [
        "queue_active",
        "duplicate_accounting",
        "node_failure",
        "wrong_restart",
        "wrong_host",
        "overlapping_restart",
        "missing_start",
        "nested_owner",
    ],
)
def test_unsafe_attempt_evidence_never_removes_scratch(tmp_path, monkeypatch, case):
    args, target, state = setup_scratch(tmp_path)
    normal = commands()
    if case == "overlapping_restart":
        (state / "attempt_started.42.r1").write_text("101\n")
    elif case == "missing_start":
        (state / "attempt_started.42.r0").unlink()
    elif case == "nested_owner":
        child = target / "child"
        child.mkdir()
        (child / ".rrun-owner.json").write_text("{}")

    def evidence(argv):
        result = normal(argv)
        if case == "queue_active" and argv[0] == "squeue":
            return "42|RUNNING|None\n"
        if argv[0] == "sacct":
            if case == "duplicate_accounting":
                return result + result
            if case == "node_failure":
                return result.replace("COMPLETED", "NODE_FAIL")
            if case == "wrong_restart":
                return result.rsplit("|", 1)[0] + "|1\n"
        if case == "wrong_host" and argv[0] == "scontrol" and argv[1] == "-o":
            return "NodeName=node002 State=IDLE\n"
        return result

    monkeypatch.setattr(reconcile, "_command", evidence)
    outcome = reconcile.recover_shared(args, None)
    assert outcome["state"] == "pending", (case, outcome)
    assert target.is_dir()


@LINUX_ONLY
def test_lost_cleanup_receipt_is_recovered_from_durable_marker(tmp_path, monkeypatch):
    from rrun.endpoint import launcher

    args, target, state = setup_scratch(tmp_path)
    monkeypatch.setattr(reconcile, "_command", commands())
    replace = launcher._replace_json

    def lost_reply(path, value):
        raise OSError("simulated receipt write failure")

    monkeypatch.setattr(launcher, "_replace_json", lost_reply)
    first = reconcile.recover_shared(args, None)
    assert first["state"] == "pending" and not target.exists()
    assert (state / "reconcile.cleanup.42.r0.json").exists()
    monkeypatch.setattr(launcher, "_replace_json", replace)
    second = reconcile.recover_shared(args, None)
    assert second["state"] == "removed", second
    assert json.loads((state / "cleanup.42.r0").read_text())["state"] == "removed"


def test_failed_node_recovery_is_reported_without_a_second_submission(tmp_path, monkeypatch):
    import sys
    from types import SimpleNamespace
    from rrun.endpoint import submit

    args, target, state = setup_scratch(tmp_path)
    launch = json.loads((state.parent / "launch.json").read_text())
    launch["node_scratch"] = launch["scratch_place"]
    launch["scratch_place"] = None
    (state.parent / "launch.json").write_text(json.dumps(launch))
    args["program"] = Path(reconcile.__file__).read_text()
    args["python"] = sys.executable
    normal = commands()

    def query(argv):
        output = normal(argv)
        if argv[0] == "sacct":
            output += "85|85|FAILED|1:0|121|122|130|node001|1|8|0\n"
        return output

    monkeypatch.setattr(reconcile, "_command", query)
    calls = []
    monkeypatch.setattr(submit, "_run", lambda argv: calls.append(argv) or (0, "85\n", ""))
    ctx = SimpleNamespace(checkpoint=lambda _: None)
    assert reconcile.submit_node_recovery(args, ctx)["id"] == "85"
    second = reconcile.submit_node_recovery(args, ctx)
    assert "ended FAILED" in second["reason"] and len(calls) == 1
    assert target.is_dir()


@LINUX_ONLY
def test_array_attempt_must_match_registered_task_range(tmp_path, monkeypatch):
    args, target, state = setup_scratch(tmp_path)
    old_attempt, attempt = "42.r0", "42.2.r0"
    for prefix, suffix in (("cleanup.", ""), ("scratch_owner.", ".json"), ("attempt_started.", "")):
        (state / (prefix + old_attempt + suffix)).rename(state / (prefix + attempt + suffix))
    for path in (state / ("scratch_owner." + attempt + ".json"), target / ".rrun-owner.json"):
        owner = json.loads(path.read_text())
        owner["attempt"] = attempt
        path.write_text(json.dumps(owner))
    args["attempt"] = attempt
    normal = commands()

    def query(argv):
        result = normal(argv)
        return result.replace("42|42|", "42_2|42_2|") if argv[0] == "sacct" else result

    monkeypatch.setattr(reconcile, "_command", query)
    assert reconcile.recover_shared(args, None)["state"] == "pending"
    args["job_ids"] = [{"id": "42", "array_spec": "3-5"}]
    assert reconcile.recover_shared(args, None)["state"] == "pending"
    args["job_ids"] = [{"id": "42", "array_spec": "0-4:2%2"}]
    assert reconcile.recover_shared(args, None)["state"] == "removed"
    assert not target.exists()
