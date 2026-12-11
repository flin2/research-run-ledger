# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R7 submission, cleanup and recovery on one scheduler account."""

import json
from pathlib import Path
import shutil
import socket

import pytest

from gate.test_r2_loop import call, facts, site
from gate.test_r3_store_ops import run_tables
from gate.test_r7_home_ops import layout
from gate.test_r7_in_project import _commit, _launch, _sql
from submit.test_integration import git, prepared  # noqa: F401


def _manifests(store):
    blobs = {}
    for (digest,) in _sql(store, "SELECT digest FROM manifests"):
        path = Path("manifests") / digest[:2] / f"{digest}.jsonl.gz"
        blobs[path] = (store / path).read_bytes()
    return blobs


def test_three_ledgers_on_one_account_through_replay(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    backups = base / "backups"
    backups.mkdir()
    target = f"dir:{backups}"
    default, managed, _ = layout(base, tool_env, config={"backup": {"targets": [target], "off_disk": [target]}})
    site(tool_env, base, "slurm")
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    monkeypatch.setenv("RRUN_ACTOR", "session=r7-gate")
    # The disposable backup disk is on the test filesystem.
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    call(capsys, 0, "project", "init")
    (repo / "rrun-project.toml").unlink()

    runs = {}
    store_ids = set()
    for placement, project_char in (("default", "a"), ("managed", "b"), ("in-project", "c")):
        project_id = project_char * 32
        checkout = repo
        store = default
        run_root = base / "root"
        if placement != "default":
            checkout = base / placement
            git(repo, "clone", "-q", str(repo), str(checkout))
            git(checkout, "config", "user.name", "Example")
            git(checkout, "config", "user.email", "example@example.invalid")
            (checkout / ".rrun/project.toml").write_text(
                f'schema=2\n[project]\nkey="{placement}"\nid="{project_id}"\n[defaults]\nsite="test"\n'
            )
            monkeypatch.chdir(checkout)
            option = ("--in-project",) if placement == "in-project" else ()
            ledger = call(capsys, 0, "ledger", "init", *option)["result"]["ledger"]
            name = f"{ledger['name']}-{ledger['id']}"
            store = (checkout / ".rrun/ledgers" if option else managed) / name
            run_root = run_root / "_ledgers" / name

        # Give each run a distinct output even though all three use the same scheduler and site.
        (checkout / "run.sh").write_text(f'#!/bin/bash\nprintf "{placement}" > "$DIR_RUN/output/result"\n')
        (checkout / "submit.toml").write_text('kind="production"\nentrypoint="run.sh"\nexpect=["output/result"]\n')
        _commit(checkout, "prepare ledger gate run")
        if placement == "managed":
            _launch(checkout, "submit", "submit.toml", env={"RRUN_TEST": "checkpoint=submit.registered"}, status=86)
            assert len(scheduler.rows("slurm")) == len(runs)
            submitted = call(capsys, 0, "submit", "--resume", "@last")["result"]
        else:
            submitted = call(capsys, 0, "submit", "submit.toml")["result"]
        run = submitted["run_id"]
        key, run_name = run.split("/")
        run_dir = Path(submitted["run_directory"])
        assert run_dir == run_root / key / "runs" / run_name
        [(store_id,)] = _sql(store, "SELECT store_id FROM meta")
        assert store_id not in store_ids
        store_ids.add(store_id)
        assert json.loads((run_root / ".rrun-root").read_text())["store_id"] == store_id
        assert _sql(store, "SELECT run_id, project_id FROM runs") == [(run, project_id)]
        assert call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
        fetched = call(capsys, 0, "fetch", run)["result"]
        output = Path(fetched["destination"]) / "output/result"
        assert output.read_text() == placement
        runs[store] = placement, checkout, run, run_dir, output

    assert len(scheduler.rows("slurm")) == len(runs) == 3
    for store, (_, _, run, _, _) in runs.items():
        assert _sql(store, "SELECT run_id FROM runs") == [(run,)]

    for store, (placement, checkout, run, run_dir, output) in runs.items():
        monkeypatch.chdir(checkout)
        other_rows = {other: run_tables(other / "store.sqlite3") for other in runs if other != store}
        other_site_outputs = [row[3] / "output/result" for other, row in runs.items() if other != store]
        other_payloads = {path: path.read_bytes() if path.exists() else None for path in other_site_outputs}
        # The in-project ledger needs a verified backup-target copy before cleaning.
        call(capsys, 0, "backup", "create")
        assert call(capsys, 0, "clean", run)["result"]["runs"][0]["cleaned"]
        assert not run_dir.exists() and output.read_text() == placement
        assert facts(store, run)[:5] == ("succeeded", "sealed", "met", "complete", "cleaned")

        backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]
        backup_dir = backups if placement == "default" else backups / "ledgers" / store.name
        assert backup["target"] == f"dir:{backup_dir}"
        source = backup_dir / backup["name"]
        store_id = _sql(store, "SELECT store_id FROM meta")
        projects = _sql(store, "SELECT * FROM projects")
        manifests = _manifests(store)
        assert manifests
        backed_up = run_tables(store / "store.sqlite3")

        call(capsys, 0, "note", run, f"Confirmed cleanup of {placement}")
        [(request_id, sequence, client_id, replayed)] = _sql(
            store, "SELECT request_id, commit_seq, client_id, replayed FROM requests WHERE operation = 'run.note'"
        )
        assert replayed == 0
        original = run_tables(store / "store.sqlite3")

        isolated = base / f"restored-{placement}"
        call(capsys, 0, "restore", str(source), "--to", str(isolated))
        assert run_tables(isolated / "store.sqlite3") == backed_up
        assert run_tables(store / "store.sqlite3") == original
        assert _sql(isolated, "SELECT store_id FROM meta") == store_id
        assert _sql(isolated, "SELECT * FROM projects") == projects
        assert _manifests(isolated) == manifests

        call(capsys, 0, "restore", str(source))
        assert run_tables(store / "store.sqlite3") == backed_up
        report = call(capsys, 0, "repair", "replay")["result"]
        assert [(row["request_id"], row["commit_seq"]) for row in report["applied"]] == [(request_id, sequence)]
        call(capsys, 0, "repair", "replay", "--close", "--reason", "Recovered the post-backup note")
        assert _sql(store, "SELECT client_id, replayed FROM requests WHERE request_id = ?", (request_id,)) == [
            (client_id, 1),
        ]
        assert run_tables(store / "store.sqlite3") == original
        assert _sql(store, "SELECT store_id FROM meta") == store_id
        assert _sql(store, "SELECT * FROM projects") == projects
        assert _manifests(store) == manifests
        assert not run_dir.exists() and output.read_text() == placement
        assert {path: path.read_bytes() if path.exists() else None for path in other_site_outputs} == other_payloads
        assert {other: run_tables(other / "store.sqlite3") for other in other_rows} == other_rows


@pytest.mark.parametrize("in_project", [False, True], ids=["managed", "in-project"])
def test_same_name_replacement_submits_and_restores(prepared, capsys, monkeypatch, tool_env, in_project):  # noqa: F811
    repo, scheduler, base = prepared
    target = f"dir:{base / 'backups'}"
    _, managed, backups = layout(base, tool_env, config={"backup": {"targets": [target], "off_disk": [target]}})
    backups.mkdir()
    site(tool_env, base, "slurm")
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    monkeypatch.setenv("RRUN_ACTOR", "session=r7-reused-name")
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    call(capsys, 0, "project", "init")
    (repo / "rrun-project.toml").unlink()

    def bind_and_submit(generation):
        options = ("--in-project",) if in_project else ()
        ledger = call(capsys, 0, "ledger", "init", "--name", "weekly", *options)["result"]["ledger"]
        assert ledger["name"] == "weekly"
        directory_name = f"weekly-{ledger['id']}"
        store = (repo / ".rrun/ledgers" if in_project else managed) / directory_name
        _commit(repo, f"bind {generation} ledger")
        submitted = call(capsys, 0, "submit", "submit.toml")["result"]
        run = submitted["run_id"]
        root = base / "root" / "_ledgers" / directory_name
        key, name = run.split("/")
        assert Path(submitted["run_directory"]) == root / key / "runs" / name
        claim = root / ".rrun-root"
        assert json.loads(claim.read_text())["store_id"] == ledger["id"]
        assert call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
        return store, ledger["id"], run, claim

    old_store, old_id, old_run, old_claim = bind_and_submit("original")
    old_checkout = base / "old-checkout"
    git(repo, "worktree", "add", "--detach", str(old_checkout))
    call(capsys, 0, "repair", "not-needed", old_run, "--reason", "Validation run finished")
    call(capsys, 0, "backup", "create")
    assert call(capsys, 0, "clean", old_run)["result"]["runs"][0]["cleaned"]
    old_backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    call(capsys, 0, "ledger", "unbind")
    old_store.rename(base / "retired-ledger")

    new_store, new_id, new_run, new_claim = bind_and_submit("replacement")
    assert len(scheduler.rows("slurm")) == 2
    assert new_id != old_id and new_run != old_run
    assert json.loads(old_claim.read_text())["store_id"] == old_id
    new_backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    assert old_backup["target"] == f"dir:{backups / 'ledgers' / old_store.name}"
    assert new_backup["target"] == f"dir:{backups / 'ledgers' / new_store.name}"
    original = run_tables(new_store / "store.sqlite3")
    shutil.rmtree(new_store)
    assert call(capsys, 0, "restore")["result"]["backup"] == new_backup["name"]
    assert _sql(new_store, "SELECT store_id FROM meta") == [(new_id,)]
    assert _sql(new_store, "SELECT run_id, site_key FROM runs") == [(new_run, "test")]
    assert run_tables(new_store / "store.sqlite3") == original

    before = {path: path.read_bytes() for path in new_store.rglob("*") if path.is_file()}
    monkeypatch.chdir(old_checkout)
    if in_project:
        assert call(capsys, 0, "restore")["result"]["backup"] == old_backup["name"]
        assert _sql(old_store, "SELECT store_id FROM meta") == [(old_id,)]
        assert _sql(old_store, "SELECT run_id, site_key FROM runs") == [(old_run, "test")]
    else:
        assert call(capsys, 3, "restore")["error"]["code"] == "ledger_mismatch"
        assert not old_store.exists()
    assert {path: path.read_bytes() for path in new_store.rglob("*") if path.is_file()} == before
    assert json.loads(new_claim.read_text())["store_id"] == new_id
