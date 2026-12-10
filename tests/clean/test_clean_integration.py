# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Clean planned targets on the local scheduler stand-in."""

import json
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
import socket
import sqlite3
import sys

import pytest

from rrun.cli import main
from rrun.commands.admin import build_client
from rrun.commands.observe import observe_sites
from rrun.commands.reconcile import reconcile_sites
from rrun.sites.config import load_ledger_config
from rrun.client.machine import host_identity
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched


def _invoke(capsys, code, *args):
    status = main([*args, "--json"])
    captured = capsys.readouterr()
    assert status == code, captured.out + captured.err
    return json.loads(captured.out)


def _codes(row):
    return {blocker["code"] for blocker in row["blockers"]}


def _row(reply):
    return reply["result"]["runs"][0]


def _submit(capsys):
    return _invoke(capsys, 0, "submit", "submit.toml")["result"]


def _ready(environment, capsys, monkeypatch):
    _repo, scheduler, _base = environment
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    submitted = _submit(capsys)
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    config = load_ledger_config()
    result = reconcile_sites(build_client(Namespace(actor=None), config), config, recover_scratch=False)
    assert result["sites"]["test"]["checked"], result
    return submitted


def _fetch(repo, run, *, host_id, state_home):
    fetched = run_launched(
        "rrun",
        ["fetch", run, "--json"],
        env={"RRUN_TEST_HOST_ID": host_id, "XDG_STATE_HOME": str(state_home)},
        cwd=repo,
    )
    assert fetched.returncode == 0, fetched.stdout + fetched.stderr


def _paths(base):
    return {path for root in (base / "root", base / "scratch") for path in root.rglob("*")}


def test_clean_follows_symlinked_ancestors_of_configured_roots(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _scheduler, base = prepared
    physical = base / "physical"
    physical.mkdir()
    (base / "scratch").rename(physical / "scratch")
    alias = base / "storage"
    alias.symlink_to(physical, target_is_directory=True)
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    site.write_text(
        site.read_text()
        .replace(str(base / "root"), str(alias / "root"))
        .replace(str(base / "scratch"), str(alias / "scratch"))
    )

    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    assert Path(submitted["run_directory"]).is_relative_to(alias / "root")
    assert _row(_invoke(capsys, 0, "clean", run))["cleaned"]
    assert not (physical / "root" / "proj" / "runs" / run.split("/")[-1]).exists()
    assert not list((physical / "scratch").iterdir())


def test_clean_refuses_symlink_below_configured_root(prepared, capsys, monkeypatch):  # noqa: F811
    repo, _scheduler, base = prepared
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    parent = Path(submitted["run_directory"]).parent
    physical = parent.with_name("moved-runs")
    parent.rename(physical)
    parent.symlink_to(physical, target_is_directory=True)

    refused = _row(_invoke(capsys, 3, "clean", run))
    assert "clean_target_unsafe" in _codes(refused)
    assert (physical / run.split("/")[-1] / "launch.json").is_file()


@pytest.mark.parametrize("stop", ["clean.cleaning", "ep.tombstoned", "clean.removed"])
def test_checkpoints_finish_once_and_only_remove_the_plan(prepared, capsys, monkeypatch, stop):  # noqa: F811
    repo, _scheduler, base = prepared
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    run_dir = Path(submitted["run_directory"])
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    snapshots = base / "root" / "proj" / "snapshots"
    token = "b" * 32
    stage, tree = snapshots / f".staging-{token}", snapshots / f".staging-tree-{token}"
    stage.mkdir()
    tree.mkdir()
    (stage / "owner.json").write_text(json.dumps({"schema": 1, "token": token}))
    (tree / "keep-until-cleaned").write_text("orphan")
    neighbor = base / "root" / "unrelated"
    neighbor.mkdir()
    (neighbor / "keep").write_text("untouched")
    (run_dir / "outside-link").symlink_to(neighbor)
    before = _paths(base)
    db_path = base / "store" / "store.sqlite3"
    with sqlite3.connect(db_path) as db:
        facts = tuple(db.iterdump())
    plan = _row(_invoke(capsys, 0, "clean", run, "--plan"))
    with sqlite3.connect(db_path) as db:
        assert tuple(db.iterdump()) == facts
    assert not plan["blockers"], plan
    assert plan["suggest_clean_after_days"] is not None
    assert plan["observed_at"]
    paths = {Path(target["path"]) for target in plan["targets"]}
    assert {stage, tree, run_dir} <= paths
    assert {target["kind"] for target in plan["targets"]} == {"run_directory", "scratch_place", "snapshot"}
    assert _paths(base) == before

    stopped = run_launched("rrun", ["clean", run, "--json"], env={"RRUN_TEST": "checkpoint=" + stop}, cwd=repo)
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    with sqlite3.connect(db_path) as db:
        assert db.execute("SELECT site_data_state FROM runs WHERE run_id = ?", (run,)).fetchone()[0] == "cleaning"
        wanted_state = "verified" if stop == "clean.removed" else "planned"
        assert db.execute("SELECT DISTINCT state FROM clean_targets").fetchall() == [(wanted_state,)]
    if stop == "clean.cleaning":
        assert run_dir.is_dir()
        assert _invoke(capsys, 3, "pin", run, "--reason", "later")["error"]["code"] == "pin_unavailable"
        replacement = _invoke(capsys, 3, "submit", "submit.toml")
        assert replacement["error"]["code"] == "clean_plan_changed"
        (repo / "submit.toml").write_text(f'kind="validation"\nentrypoint="run.sh"\nresume_from="{run}"\n')
        git(repo, "add", "submit.toml")
        git(repo, "commit", "-qm", "checkpoint dependent")
        refused = _invoke(capsys, 3, "submit", "submit.toml")
        assert refused["error"]["code"] == "checkpoint_unavailable"
    elif stop == "ep.tombstoned":
        assert list(base.glob("*/**/.tombstone-*"))
    else:
        assert all(not path.exists() for path in paths)
    for _ in range(2):
        cleaned = _row(_invoke(capsys, 0, "clean", run))
        assert cleaned["cleaned"] and not cleaned["blockers"]
        assert {target["state"] for target in cleaned["targets"]} == {"verified"}
    with sqlite3.connect(db_path) as db:
        assert db.execute("SELECT COUNT(*) FROM events WHERE kind='clean.cleaned'").fetchone()[0] == 1
        assert db.execute("SELECT state FROM snapshot_placements").fetchone()[0] == "removed"
    assert _paths(base) == {path for path in before if not any(path == p or p in path.parents for p in paths)}
    assert (neighbor / "keep").read_text() == "untouched"


def test_live_pin_hold_and_same_host_blockers(prepared, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, base = prepared
    (repo / "run.sh").write_text('#!/bin/bash\nwhile [ -e "$DIR_RUN/hold-test" ]; do sleep 0.1; done\n')
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "wait on restart")
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    assert "clean_not_retrieved" in _codes(_row(_invoke(capsys, 0, "clean", run, "--plan")))
    _fetch(repo, run, host_id=host_identity(), state_home=base / "second")
    row = _row(_invoke(capsys, 3, "clean", run))
    assert _codes(row) == {"clean_manifest_on_store"}
    _fetch(repo, run, host_id="off-disk", state_home=base / "third")
    _invoke(capsys, 0, "pin", run, "--reason", "keep")
    (repo / "submit.toml").write_text(f'kind="validation"\nentrypoint="run.sh"\nresume_from="{run}"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "checkpoint dependent")
    reader = _submit(capsys)
    scheduler.wait("slurm", reader["jobs"][0]["id"], "COMPLETED")
    # Stored facts still see the checkpoint reader as nonterminal until observation applies.
    blocked = _row(_invoke(capsys, 3, "clean", run))
    assert {"clean_pinned", "clean_checkpoint_held"} <= _codes(blocked)
    _invoke(capsys, 0, "unpin", run)
    # Return the original scheduler ID to the queue while the store still records it as terminal.
    marker = Path(submitted["run_directory"]) / "hold-test"
    marker.touch()
    try:
        scheduler.command("scontrol", "requeue", submitted["jobs"][0]["id"])
        scheduler.wait("slurm", submitted["jobs"][0]["id"], "RUNNING", restart=1)
        assert "clean_writers_active" in _codes(_row(_invoke(capsys, 3, "clean", run)))
        assert Path(submitted["run_directory"]).exists()
    finally:
        marker.unlink()
        scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED", restart=1)


def test_attestation_is_required_by_site_and_saved_with_actor(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _scheduler, base = prepared
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    refused = _row(_invoke(capsys, 3, "clean", run, "--attest-stopped", "checked writers"))
    assert _codes(refused) == {"clean_attestation_unavailable"}
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    site.write_text(site.read_text() + "\n[capabilities]\nattest_writers_stopped=true\n")
    refused = _row(_invoke(capsys, 3, "clean", run))
    assert "clean_writers_active" in _codes(refused)
    assert _row(_invoke(capsys, 0, "clean", run, "--attest-stopped", "checked writers"))["cleaned"]
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        assert (
            db.execute(
                "SELECT COUNT(*) FROM clean_attestations a JOIN runs r USING(run_id) "
                "WHERE a.actor_id=r.submitted_by AND text='checked writers'"
            ).fetchone()[0]
            == 1
        )


def test_attestation_does_not_cover_invalid_scratch(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _scheduler, base = prepared
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    site.write_text(site.read_text() + "\n[capabilities]\nattest_writers_stopped=true\n")
    (owner,) = (Path(submitted["run_directory"]) / "state").glob("scratch_owner.*.json")
    saved = owner.read_text()
    scratch = Path(json.loads(saved)["scratch_path"])
    flag = ("--attest-stopped", "checked writers")

    owner.unlink()
    assert "clean_writers_active" in _codes(_row(_invoke(capsys, 3, "clean", run, *flag)))
    owner.write_text(saved)
    inside = scratch / ".rrun-owner.json"
    inside.write_text("{}")
    assert "clean_writers_active" in _codes(_row(_invoke(capsys, 3, "clean", run, *flag)))
    inside.write_text(saved)
    unsafe = scratch / "unsafe"
    unsafe.symlink_to(base)
    assert "clean_writers_active" in _codes(_row(_invoke(capsys, 3, "clean", run, *flag)))
    unsafe.unlink()
    assert _row(_invoke(capsys, 0, "clean", run, *flag))["cleaned"]


def _observe_finished_run():
    config = load_ledger_config()
    seen = observe_sites(
        build_client(Namespace(actor=None), config), config, ["test"], now=datetime.now(timezone.utc), timeout=10
    )
    assert seen["test"]["status"] == "observed", seen


def test_missing_scratch_place_and_discard_unsealed(prepared, capsys, monkeypatch):  # noqa: F811
    _repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    (base / "scratch").rmdir()
    submitted = _submit(capsys)
    run, run_dir = submitted["run_id"], Path(submitted["run_directory"])
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED")
    _observe_finished_run()

    (receipt,) = (run_dir / "state").glob("cleanup.*")
    assert json.loads(receipt.read_text())["scratch_path"] is None
    (owner,) = (run_dir / "state").glob("scratch_owner.*.json")
    assert not Path(json.loads(owner.read_text())["scratch_path"]).exists()
    flag = ("--discard-unsealed", "scratch setup failed")
    refused = _row(_invoke(capsys, 3, "clean", run, *flag))
    assert "clean_discard_unsealed_unavailable" in _codes(refused)
    _invoke(capsys, 0, "abandon", run, "--reason", "setup failed")
    refused = _row(_invoke(capsys, 3, "clean", run))
    assert _codes(refused) == {"clean_outputs_open"}
    assert "--discard-unsealed REASON" in refused["blockers"][0]["fix"]
    _invoke(capsys, 0, "pin", run, "--reason", "inspect failure")
    assert _codes(_row(_invoke(capsys, 3, "clean", run, *flag))) == {"clean_pinned"}
    _invoke(capsys, 0, "unpin", run)
    result = _row(_invoke(capsys, 0, "clean", run, *flag))
    assert result["cleaned"] and all(target["kind"] != "scratch_place" for target in result["targets"])
    assert not run_dir.exists()
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        (event,) = db.execute(
            "SELECT e.detail_json FROM events e JOIN runs r USING(run_id) "
            "WHERE e.actor_id = r.submitted_by AND e.kind = 'clean.discard_unsealed' AND e.run_id = ?",
            (run,),
        ).fetchall()
        assert json.loads(event[0]) == {"reason": "scratch setup failed"}


@pytest.mark.parametrize("recorded", [True, False])
def test_discard_unsealed_refuses_existing_seal(prepared, capsys, monkeypatch, recorded):  # noqa: F811
    _repo, scheduler, _base = prepared
    if recorded:
        submitted = _ready(prepared, capsys, monkeypatch)
    else:
        submitted = _submit(capsys)
        scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
        _observe_finished_run()
    run = submitted["run_id"]
    _invoke(capsys, 0, "abandon", run, "--reason", "no further use")
    refused = _row(_invoke(capsys, 3, "clean", run, "--discard-unsealed", "finished"))
    assert "clean_discard_unsealed_unavailable" in _codes(refused)
    assert Path(submitted["run_directory"]).exists()


@pytest.mark.parametrize("failure", ["cleanup_write", "interpreter", "missing_receipt_with_owner"])
def test_clean_attempt_without_cleanup_receipt(prepared, capsys, monkeypatch, tool_env, failure):  # noqa: F811
    from rrun.launcher.headers import header

    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    driver = "torque" if failure == "interpreter" else "slurm"
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    config = site.read_text().replace('driver = "slurm"', f'driver = "{driver}"')
    site.write_text(config + "\n[capabilities]\nattest_writers_stopped=true\n")
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.rundir"}, cwd=repo
    )
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    (launch,) = (base / "root/proj/runs").glob("*/launch.json")
    run_dir = launch.parent
    if failure == "cleanup_write":
        path = run_dir / "launcher.py"
        source = path.read_text()
        definition = "def _replace_json(path, value):\n"
        assert definition in source
        path.write_text(source.replace(definition, definition + '    raise OSError("simulated full quota")\n'))
    elif failure == "interpreter":
        (run_dir / "job.main.sh").write_text(
            header(driver, python=str(base / "missing-python"), run_dir=str(run_dir), job_name="main", directives=[])
        )
    submitted = _invoke(capsys, 0, "submit", "--resume", "@last")["result"]
    job_id = submitted["jobs"][0]["id"]
    stem = job_id.split(".")[0] + ".r0"
    run = submitted["run_id"]
    owner = run_dir / "state" / f"scratch_owner.{stem}.json"
    receipt = run_dir / "state" / f"cleanup.{stem}"
    marker = run_dir / "state" / f"attempt_started.{stem}"
    if failure == "missing_receipt_with_owner":
        scheduler.wait(driver, job_id, "COMPLETED")
        assert owner.exists()
        receipt.unlink()
    else:
        scheduler.wait(driver, job_id, "FAILED")
        assert not owner.exists() and not receipt.exists()
        assert not list((base / "scratch").iterdir())
        if failure == "interpreter":
            assert (run_dir / "state" / f"exit_status.{stem}").read_text() == "127\n"
    assert marker.exists()
    config = load_ledger_config()
    result = reconcile_sites(build_client(Namespace(actor=None), config), config, recover_scratch=False)
    assert result["sites"]["test"]["checked"], result
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    if failure == "missing_receipt_with_owner":
        refused = _row(_invoke(capsys, 3, "clean", run, "--attest-stopped", "confirmed stopped"))
        assert "clean_writers_active" in _codes(refused)
        assert run_dir.exists()
    else:
        assert _row(_invoke(capsys, 0, "clean", run, "--attest-stopped", "confirmed stopped"))["cleaned"]
        assert not run_dir.exists()


def test_retry_cannot_use_cleaned_checkpoint(prepared, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, base = prepared
    (repo / "run.sh").write_text(
        '#!/bin/bash\nif [ -z "$DIR_RESUME_CHECKPOINT" ]; then echo saved > "$DIR_RUN/checkpoint/saved"; exit 0; fi\n'
        'test -f "$DIR_RESUME_CHECKPOINT/saved" || exit 2\nexit 1\n'
    )
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "create and read a checkpoint")
    source = _ready(prepared, capsys, monkeypatch)["run_id"]
    _fetch(repo, source, host_id="off-disk", state_home=base / "second")
    (repo / "submit.toml").write_text(f'kind="validation"\nentrypoint="run.sh"\nresume_from="{source}"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resume from checkpoint")
    dependent = _submit(capsys)
    scheduler.wait("slurm", dependent["jobs"][0]["id"], "FAILED")
    receipt = Path(dependent["run_directory"]) / "state" / f"exit_status.{dependent['jobs'][0]['id']}.r0"
    assert receipt.read_text() == "1\n"
    _invoke(capsys, 0, "reconcile", "--site", "test")
    assert _row(_invoke(capsys, 0, "clean", source))["cleaned"]
    refused = _invoke(capsys, 3, "resubmit", dependent["run_id"], "--failed")
    assert refused["error"]["code"] == "checkpoint_unavailable"
    assert len(scheduler.rows("slurm")) == 2


def test_multi_run_proceeds_with_eligible_runs_and_preserves_shared_snapshot(
    prepared,  # noqa: F811
    capsys,
    monkeypatch,
):
    repo, _scheduler, base = prepared
    first = _ready(prepared, capsys, monkeypatch)["run_id"]
    second = _ready(prepared, capsys, monkeypatch)["run_id"]
    for index, run in enumerate((first, second)):
        _fetch(repo, run, host_id="off-disk", state_home=base / f"fetch-{index}")
    snaps = base / "root" / "proj" / "snapshots"
    (snapshot,) = snaps.iterdir()
    _invoke(capsys, 0, "pin", first, "--reason", "keep")
    result = _invoke(capsys, 3, "clean", first, second)["result"]["runs"]
    assert [(row["run_id"], row["cleaned"]) for row in result] == [(first, False), (second, True)]
    assert _codes(result[0]) == {"clean_pinned"}
    assert snapshot.is_dir()
    _invoke(capsys, 0, "unpin", first)
    assert _row(_invoke(capsys, 0, "clean", first))["cleaned"]
    assert not snapshot.exists()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="node scratch recovery reads Linux /proc")
def test_pending_node_scratch_needs_node_recovery_receipt(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    original = site.read_text()
    assert "[storage.scratch]" in original
    site.write_text(
        original.split("[storage.scratch]", 1)[0] + f'\n[capabilities]\nnode_scratch="{base / "scratch"}"\n'
    )
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    refused = _row(_invoke(capsys, 3, "clean", run))
    assert "clean_writers_active" in _codes(refused)
    assert any(t["kind"] == "node_local_scratch" and t["size"] is None for t in refused["targets"])
    _invoke(capsys, 0, "reconcile", "--site", "test")
    node_jobs = [entry for entry in scheduler.rows("slurm") if entry["comment"].startswith(run + ":rrun-clean-")]
    assert len(node_jobs) == 1
    scheduler.wait("slurm", node_jobs[0]["id"], "COMPLETED")
    result = _row(_invoke(capsys, 0, "clean", run))
    assert result["cleaned"]
    (node,) = (target for target in result["targets"] if target["kind"] == "node_local_scratch")
    assert node["state"] == "verified" and not Path(node["path"]).exists()
