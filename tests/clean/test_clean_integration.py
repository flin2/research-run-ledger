# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Clean planned targets on the local scheduler stand-in."""

import json
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import time

import pytest

from rrun.cli import main
from rrun.commands.admin import build_client
from rrun.commands.observe import observe_sites
from rrun.commands.reconcile import reconcile_sites
from rrun.sites.config import load_ledger_config
from rrun.client.machine import host_identity
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import patch_launcher, run_launched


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


def _use_scratch(tool_env, base, kind):
    """Point the fixture's site at one kind of scratch: inside the run directory, a shared place or the node's own."""
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    text = site.read_text()
    if kind == "run":
        text = text.replace(str(base / "scratch"), "$DIR_RUN/scratch/tmp")
    elif kind == "node":
        text = text.split("[storage.scratch]", 1)[0] + f'\n[capabilities]\nnode_scratch="{base / "scratch"}"\n'
    site.write_text(text)


def _submit_patched(repo, scheduler, capsys, base, code):
    """Submit a run whose copy of the launcher has `code` added."""
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.rundir"}, cwd=repo
    )
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    (copied,) = base.glob("root/proj/runs/*/launcher.py")
    patch_launcher(copied, code)
    return _invoke(capsys, 0, "submit", "--resume", "@last")["result"]


def _reconcile(scheduler, capsys, run, ended="COMPLETED"):
    """Reconcile, and let the recovery job that a node's scratch needs finish."""
    _invoke(capsys, 0, "reconcile", "--site", "test")
    for job in scheduler.rows("slurm"):
        if job["comment"].startswith(run + ":rrun-clean-"):
            scheduler.wait("slurm", job["id"], ended)


def _report_mounts(monkeypatch):
    """Let the site see a mount inside every scratch folder, also in a node's recovery job, which gets its own copy."""
    from rrun.common import session
    from rrun.endpoint import launcher

    real = session.endpoint_modules
    check = "lambda path: os.path.exists(os.path.join(path, '.rrun-owner.json'))"

    def sent(package):
        modules = dict(real(package))
        modules["launcher"] += "\n_mounts_inside = " + check + "\n"
        return modules

    monkeypatch.setattr(session, "endpoint_modules", sent)
    # The stand-in's local site runs the endpoint in this process.
    monkeypatch.setattr(launcher, "_mounts_inside", lambda path: (Path(path) / ".rrun-owner.json").exists())


# Where the job dies: after the outside owner record, after mkdir, with part of the inside record written, and after it.
_CUTS = {
    "owner": "_sync = _sync_directory\ndef _sync_directory(path):\n    _sync(path)\n    os._exit(9)",
    "mkdir": "def _json(path, value):\n    os._exit(9)",
    "partial": (
        "def _json(path, value):\n    Path(path).write_text(json.dumps(value, sort_keys=True)[:9])\n    os._exit(9)"
    ),
    "record": (
        "_replaced = _replace_json\ndef _replace_json(path, value):\n"
        "    if value['scratch_path']:\n        os._exit(9)\n    _replaced(path, value)"
    ),
}


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch recovery reads Linux /proc")
@pytest.mark.parametrize("cut", list(_CUTS))
@pytest.mark.parametrize("kind", ["run", "place", "node"])
def test_creation_cut_short_is_recovered(prepared, capsys, monkeypatch, tool_env, kind, cut):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    _use_scratch(tool_env, base, kind)
    submitted = _submit_patched(repo, scheduler, capsys, base, _CUTS[cut])
    run, run_dir = submitted["run_id"], Path(submitted["run_directory"])
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED")
    (receipt,) = (run_dir / "state").glob("cleanup.*")
    (owner,) = (run_dir / "state").glob("scratch_owner.*.json")
    scratch = Path(json.loads(owner.read_text())["scratch_path"])
    assert json.loads(receipt.read_text())["scratch_path"] is None
    assert scratch.exists() == (cut != "owner")

    _reconcile(scheduler, capsys, run)
    assert not scratch.exists()
    assert json.loads(receipt.read_text())["state"] == ("not_created" if cut == "owner" else "removed")
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    assert _row(_invoke(capsys, 0, "clean", run))["cleaned"] and not run_dir.exists()


# Where the job dies in the removal: "earlier" is what launchers up to 0.2.0 could leave, without the owner record.
_REMOVAL_CUTS = {
    "middle": (
        "_unlink = os.unlink\ndef _cut(path, **kwargs):\n    _unlink(path, **kwargs)\n"
        "    if 'dir_fd' in kwargs:\n        os._exit(9)\nos.unlink = _cut"
    ),
    "rmdir": (
        "_rmdir = os.rmdir\ndef _cut(path, **kwargs):\n    if not str(path).endswith('folder'):\n"
        "        os._exit(9)\n    _rmdir(path, **kwargs)\nos.rmdir = _cut"
    ),
    "receipt": (
        "_replaced = _replace_json\ndef _replace_json(path, value):\n"
        "    if value['state'] == 'removed':\n        os._exit(9)\n    _replaced(path, value)"
    ),
    "earlier": (
        "_replaced = _replace_json\ndef _replace_json(path, value):\n    if value['state'] == 'removed':\n"
        "        os.unlink(str(path).replace('cleanup.', 'scratch_owner.') + '.json')\n        os._exit(9)\n"
        "    _replaced(path, value)"
    ),
}


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal reads Linux /proc")
@pytest.mark.parametrize("cut", list(_REMOVAL_CUTS))
@pytest.mark.parametrize(
    ("kind", "remover"), [("run", "reconcile"), ("place", "reconcile"), ("place", "clean"), ("node", "reconcile")]
)
def test_removal_cut_short_is_recovered(prepared, capsys, monkeypatch, tool_env, kind, remover, cut):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    _use_scratch(tool_env, base, kind)
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    tracking = 'process_tracking="cgroup"\n'
    text = site.read_text()
    site.write_text(text + ("" if "[capabilities]" in text else "\n[capabilities]\n") + tracking)
    (repo / "run.sh").write_text(
        '#!/bin/bash\nmkdir "$DIR_SCRATCH/folder"\ntouch "$DIR_SCRATCH/folder/one" "$DIR_SCRATCH/two"\n'
    )
    git(repo, "commit", "-qam", "files in scratch")
    evidence = '_cgroup_evidence = lambda: {"mechanism": "cgroup"}\n'
    submitted = _submit_patched(repo, scheduler, capsys, base, evidence + _REMOVAL_CUTS[cut])
    run, run_dir = submitted["run_id"], Path(submitted["run_directory"])
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED")
    (receipt,) = (run_dir / "state").glob("cleanup.*")
    value = json.loads(receipt.read_text())
    scratch = Path(value["scratch_path"])
    assert value["state"] == "pending" and scratch.exists() == (cut in ("middle", "rmdir"))
    if scratch.exists():
        # What still holds something still says whose it is.
        assert (scratch / ".rrun-owner.json").exists() == bool(list(scratch.iterdir())) == (cut == "middle")
    assert bool(list((run_dir / "state").glob("scratch_owner.*.json"))) == (cut != "earlier")

    if remover == "reconcile":
        _reconcile(scheduler, capsys, run)
        settled = json.loads(receipt.read_text())
        assert settled["state"] == "removed" and settled["evidence"]
        assert ("already gone" in settled["reason"]) == (cut in ("receipt", "earlier"))
    else:
        config = load_ledger_config()
        reconcile_sites(build_client(Namespace(actor=None), config), config, recover_scratch=False)
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    assert _row(_invoke(capsys, 0, "clean", run))["cleaned"]
    assert not run_dir.exists() and not scratch.exists()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch recovery reads Linux /proc")
@pytest.mark.parametrize("kind,state", [("run", "NODE_FAIL"), ("place", "PREEMPTED"), ("node", "NODE_FAIL")])
@pytest.mark.parametrize("by_hand", [False, True])
def test_attempt_that_slurm_ended_and_requeued_is_settled(
    prepared,  # noqa: F811
    capsys,
    monkeypatch,
    tool_env,
    kind,
    state,
    by_hand,
):
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    _use_scratch(tool_env, base, kind)
    (repo / "run.sh").write_text(
        '#!/bin/bash\n[ -e "$DIR_RUN/output/first" ] && exit 0\n'
        'touch "$DIR_SCRATCH/data" "$DIR_RUN/output/first"\nexec sleep 600\n'
    )
    git(repo, "commit", "-qam", "wait for the node to fail")
    submitted = _submit(capsys)
    run, run_dir, job = submitted["run_id"], Path(submitted["run_directory"]), submitted["jobs"][0]["id"]
    scheduler.wait_until((run_dir / "output" / "first").exists)
    scheduler.kill_walltime(job, state)
    (receipt,) = (run_dir / "state").glob("cleanup.*.r0")
    scratch = Path(json.loads(receipt.read_text())["scratch_path"])
    # Accounting has whole seconds, and the second attempt must start in a later one.
    ended = int(scheduler.rows("slurm")[0]["end"])
    scheduler.wait_until(lambda: int(time.time()) > ended)
    scheduler.command("scontrol", "requeue", job)
    scheduler.wait("slurm", job, "COMPLETED", restart=1)
    if by_hand:
        shutil.rmtree(scratch)
    for _ in range(2):
        _reconcile(scheduler, capsys, run)
    assert json.loads(receipt.read_text())["state"] == "removed" and not scratch.exists()
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    assert _row(_invoke(capsys, 0, "clean", run))["cleaned"] and not run_dir.exists()


def test_scratch_removed_by_hand_needs_the_folder_above_it(prepared, capsys, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    text = site.read_text().replace('driver = "slurm"', 'driver = "torque"')
    site.write_text(text + "\n[capabilities]\nattest_writers_stopped=true\n")
    submitted = _submit(capsys)
    run, run_dir = submitted["run_id"], Path(submitted["run_directory"])
    scheduler.wait("torque", submitted["jobs"][0]["id"], "COMPLETED")
    _invoke(capsys, 0, "reconcile", "--site", "test")
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    (receipt,) = (run_dir / "state").glob("cleanup.*")
    scratch = Path(json.loads(receipt.read_text())["scratch_path"])
    flag = ("--attest-stopped", "checked writers")

    # The whole place is out of sight, as when its file system is not mounted.
    (base / "scratch").rename(base / "unmounted")
    refused = _row(_invoke(capsys, 3, "clean", run, *flag))
    assert _codes(refused) == {"clean_writers_active"} and run_dir.exists()
    assert "missing folder: " + str(scratch.parent) in refused["blockers"][0]["message"]
    (base / "unmounted").rename(base / "scratch")
    shutil.rmtree(scratch)
    assert "clean_writers_active" in _codes(_row(_invoke(capsys, 3, "clean", run)))
    assert _row(_invoke(capsys, 0, "clean", run, *flag))["cleaned"] and not run_dir.exists()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal reads Linux /proc")
@pytest.mark.parametrize("remover", ["reconcile", "clean"])
@pytest.mark.parametrize("kind", ["run", "place", "node"])
@pytest.mark.parametrize("mount", [False, True])
def test_links_out_of_scratch_are_left_alone(prepared, capsys, monkeypatch, tool_env, kind, remover, mount):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    _use_scratch(tool_env, base, kind)
    outside = base / "outside"
    outside.mkdir()
    (outside / "keep").write_text("keep")
    # For reconcile the payload kills its launcher, so that nothing has been done about the scratch.
    (repo / "run.sh").write_text(
        "#!/bin/bash\n"
        f'ln -s {outside} "$DIR_SCRATCH/folder"\nln -s {outside}/keep "$DIR_SCRATCH/file"\n'
        # A copy of the read-only snapshot keeps its modes.
        'cp -a "$DIR_SNAPSHOT" "$DIR_SCRATCH/copy"\n' + ("kill -9 $PPID\n" if remover == "reconcile" else "")
    )
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "links out of scratch")
    submitted = _submit(capsys)
    run, run_dir = submitted["run_id"], Path(submitted["run_directory"])
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED" if remover == "reconcile" else "COMPLETED")
    (receipt,) = (run_dir / "state").glob("cleanup.*")
    scratch = Path(json.loads(receipt.read_text())["scratch_path"])
    link = run_dir / "scratch" / "tmp" / receipt.name.split(".", 1)[1]
    assert link.resolve() == scratch and (scratch / "folder" / "keep").is_file()
    assert (scratch / "copy").stat().st_mode & 0o222 == 0

    if mount:
        _report_mounts(monkeypatch)
    # A node's scratch is removed on its node, by reconcile's job; clean then finds it gone.
    if remover == "reconcile" or kind == "node":
        _reconcile(scheduler, capsys, run, "FAILED" if mount else "COMPLETED")
        assert json.loads(receipt.read_text())["state"] == ("pending" if mount else "removed")
    else:
        config = load_ledger_config()
        reconcile_sites(build_client(Namespace(actor=None), config), config, recover_scratch=False)
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    result = _row(_invoke(capsys, 3 if mount else 0, "clean", run))
    assert result["cleaned"] != mount and run_dir.exists() == mount and scratch.exists() == mount
    assert (outside / "keep").read_text() == "keep"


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
    # Only the project's folder, which all its attempts share, stays in the place.
    assert [path.name for path in (physical / "scratch").rglob("*")] == ["proj"]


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
        # Another login node, where the next clean may arrive, can give the same file system another device number.
        saved = db.execute("SELECT detail_json FROM events WHERE kind='clean.cleaning'").fetchone()[0]
        detail = json.loads(saved)
        for target in detail["targets"]:
            if target["identity"] is not None:
                target["identity"][0] += 1
        db.execute("UPDATE events SET detail_json=? WHERE kind='clean.cleaning'", (json.dumps(detail),))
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
    unsafe = scratch / ".xfer-owner"
    unsafe.write_text("a transfer is writing here")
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
    recorded = json.loads(receipt.read_text())
    assert recorded["state"] == "not_created" and recorded["scratch_path"] is None
    assert str(base / "scratch" / "proj") in recorded["reason"]
    assert not list((run_dir / "state").glob("scratch_owner.*.json"))
    (errors,) = (run_dir / "logs").glob("*.err")
    assert recorded["reason"] in errors.read_text()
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


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")
def test_host_patterns_with_capitals_hold_for_the_whole_run(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    host = subprocess.check_output(["hostname", "-f"], text=True).strip()
    site.write_text(site.read_text().replace('hostnames = ["*"]', f'hostnames = ["{host.upper()}"]'))
    # The first attempt fails, so that there is something to resubmit.
    script = '#!/bin/bash\nif [ ! -e "$DIR_RUN/output/tried" ]; then : > "$DIR_RUN/output/tried"; exit 1; fi\n'
    (repo / "run.sh").write_text(script)
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "fail once")
    submitted = _submit_patched(repo, scheduler, capsys, base, "")
    run = submitted["run_id"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED")
    _invoke(capsys, 0, "reconcile", "--site", "test")
    _invoke(capsys, 0, "resubmit", run, "--failed")
    assert _invoke(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    assert _row(_invoke(capsys, 0, "clean", run))["cleaned"]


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


def as_written_by_0_2_0(run_dir, launcher="# an earlier launcher without scratch_location\n"):
    """Rewrite a run's launch file in schema 1 for the same places, beside a launcher that predates schema 2."""
    path = run_dir / "launch.json"
    launch = json.loads(path.read_text())
    scratch = launch.pop("scratch")
    for key in ("env", "dir_cache", "shared_group"):
        del launch[key]
    node = scratch["kind"] == "node"
    launch.update(schema=1, scratch_place=None if node else scratch["parent"])
    launch["node_scratch"] = scratch["parent"] if node else None
    path.write_text(json.dumps(launch))
    if launcher is not None:
        (run_dir / "launcher.py").write_text(launcher)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch recovery reads Linux /proc")
@pytest.mark.parametrize("schema", [1, 2])
@pytest.mark.parametrize("node", [False, True])
def test_pending_scratch_needs_a_recovery_receipt(prepared, capsys, monkeypatch, tool_env, schema, node):  # noqa: F811
    repo, scheduler, base = prepared
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    original = site.read_text()
    assert "[storage.scratch]" in original
    without_places = original.split("[storage.scratch]", 1)[0]
    if node:
        site.write_text(without_places + f'\n[capabilities]\nnode_scratch="{base / "scratch"}"\n')
    submitted = _ready(prepared, capsys, monkeypatch)
    run, run_dir = submitted["run_id"], Path(submitted["run_directory"])
    launch = json.loads((run_dir / "launch.json").read_text())
    assert launch["scratch"]["kind"] == ("node" if node else "place")
    assert launch["scratch"]["parent"] == str(base / "scratch" / "proj")
    if schema == 1:
        as_written_by_0_2_0(run_dir)
    # The site file drops its node scratch, or moves its place, after the run was submitted.
    site.write_text(without_places if node else original.replace(str(base / "scratch"), str(base / "moved")))
    _fetch(repo, run, host_id="off-disk", state_home=base / "second")
    planned = _row(_invoke(capsys, 0, "clean", run, "--plan"))
    assert ("clean_writers_active" in _codes(planned)) == node, planned
    kind = "node_local_scratch" if node else "scratch_place"
    (pending,) = (target for target in planned["targets"] if target["kind"] == kind)
    assert (pending["size"] is None) == node and Path(pending["path"]).is_dir()
    _invoke(capsys, 0, "reconcile", "--site", "test")
    node_jobs = [entry for entry in scheduler.rows("slurm") if entry["comment"].startswith(run + ":rrun-clean-")]
    assert len(node_jobs) == int(node)
    for job in node_jobs:
        scheduler.wait("slurm", job["id"], "COMPLETED")
    result = _row(_invoke(capsys, 0, "clean", run))
    assert result["cleaned"]
    (target,) = (target for target in result["targets"] if target["kind"] == kind)
    assert target["state"] == "verified" and not Path(target["path"]).exists()
    assert not run_dir.exists()
