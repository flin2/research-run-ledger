# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise managed backups, restore pins and each multi-ledger home command."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3

import pytest

from clean.test_clean_integration import _codes, _fetch, _ready, _row
from gate.test_r2_loop import call
from rrun.cli import main
from rrun.client import Client, InProcessTransport
from rrun.client.machine import host_identity
from rrun.common.config import state_dir
from rrun.common.output import ToolError
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.relay import StandInRelay
from support.sites import write_config


def layout(base, env, *, targets=None, config=None):
    default, managed, backups = base / "default", base / "managed", base / "backups"
    local = "dir:" + str(backups)
    write_config(
        env,
        aliases={"test": "local"},
        values={
            "store": {"path": str(default), "ledgers": str(managed)},
            "backup": {"targets": [local] if targets is None else targets},
            **(config or {}),
        },
    )
    return default, managed, backups


def create(capsys, managed, name):
    store_id = call(capsys, 0, "ledger", "create", name)["result"]["ledger"]["id"]
    return store_id, managed / f"{name}-{store_id}"


def bind(capsys, path, name=None):
    args = ["ledger", "init"]
    if name is not None:
        args += ["--name", name]
    result = call(capsys, 0, *args)["result"]
    (Path(result["project_file"]).parents[1] / "rrun-project.toml").unlink(missing_ok=True)
    assert any("rrun service print --all-ledgers" in line for line in result["instructions"])
    ledger = result["ledger"]
    return ledger["id"], path / f"{ledger['name']}-{ledger['id']}"


def checkout(monkeypatch, path, key, character):
    (path / ".rrun").mkdir(parents=True)
    (path / ".rrun/project.toml").write_text(f'schema=2\n[project]\nkey="{key}"\nid="{character * 32}"\n')
    monkeypatch.chdir(path)


def test_each_managed_ledger_restores_its_own_database(tmp_path, monkeypatch, capsys, tool_env):
    default, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    records = []
    for key, identity in (("alpha", "a"), ("bravo", "b")):
        project = tmp_path / key
        checkout(monkeypatch, project, key, identity)
        store_id, root = bind(capsys, managed)
        row = call(capsys, 0, "backup", "create")["result"]["targets"][0]
        target = backups / "ledgers" / root.name
        assert row["target"] == "dir:" + str(target)
        records.append((project, identity, store_id, root, target / row["name"]))
    assert not default.exists()
    alpha, bravo = records
    monkeypatch.chdir(alpha[0])
    assert call(capsys, 3, "restore", str(bravo[-1]))["error"]["code"] == "ledger_mismatch"
    assert call(capsys, 3, "restore", "--store-id", bravo[2])["error"]["code"] == "ledger_mismatch"
    alias = tmp_path / "backup-alias"
    alias.symlink_to(alpha[-1])
    assert call(capsys, 3, "--ledger", "default", "restore", str(alias))["error"]["code"] == "restore_failed"
    assert not default.exists()

    (alpha[3] / "store.sqlite3").unlink()
    shutil.rmtree(bravo[3])
    assert call(capsys, 0, "restore")["result"]["backup"] == alpha[-1].name
    monkeypatch.chdir(tmp_path)
    assert call(capsys, 2, "--ledger", "bravo", "restore")["error"]["code"] == "usage"
    restored = call(capsys, 0, "--ledger", "bravo", "restore", "--store-id", bravo[2])["result"]
    assert restored["backup"] == bravo[-1].name
    for _, identity, expected_id, root, _ in records:
        with closing(sqlite3.connect(root / "store.sqlite3")) as db:
            assert db.execute("SELECT store_id FROM meta").fetchone() == (expected_id,)
            assert db.execute("SELECT project_id FROM projects").fetchall() == [(identity * 32,)]


def test_reused_name_and_isolated_destination_guards(tmp_path, monkeypatch, capsys, tool_env):
    default, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    checkout(monkeypatch, tmp_path / "old-project", "alpha", "a")
    old_id, old_root = bind(capsys, managed)
    call(capsys, 0, "backup", "create")
    old_root.rename(tmp_path / "retired")
    new_id, new_root = create(capsys, managed, "alpha")
    call(capsys, 0, "--ledger", new_root.name, "backup", "create")
    (new_root / "store.sqlite3").unlink()
    call(capsys, 0, "--ledger", new_root.name, "restore")
    before = (new_root / "store.sqlite3").read_bytes()
    assert call(capsys, 3, "restore")["error"]["code"] == "ledger_mismatch"
    assert not old_root.exists()
    assert (new_root / "store.sqlite3").read_bytes() == before
    with closing(sqlite3.connect(new_root / "store.sqlite3")) as db:
        assert db.execute("SELECT store_id FROM meta").fetchone() == (new_id,)

    elsewhere = tmp_path / "arbitrary-project" / ".rrun"
    elsewhere.mkdir(parents=True)
    managed_alias = tmp_path / "managed-alias"
    managed_alias.symlink_to(managed, target_is_directory=True)
    for unsafe in (managed / "copy", managed_alias / "copy", elsewhere / "copy", default, default / "copy", tmp_path):
        assert call(capsys, 3, "restore", "--to", str(unsafe))["error"]["code"] == "restore_failed"
    isolated = tmp_path / "isolated"
    call(capsys, 0, "restore", "--to", str(isolated))
    with closing(sqlite3.connect(isolated / "store.sqlite3")) as db:
        assert db.execute("SELECT store_id FROM meta").fetchone() == (old_id,)
    assert (new_root / "store.sqlite3").read_bytes() == before


def test_managed_restore_resumes_and_refuses_conflicting_pin(tmp_path, monkeypatch, capsys, tool_env):
    _, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    checkout(monkeypatch, tmp_path / "checkout", "alpha", "a")
    store_id, root = bind(capsys, managed)
    call(capsys, 0, "backup", "create")
    for checkpoint in ("restore.paused", "maintenance.installed"):
        stopped = run_launched("rrun", ["restore", "--json"], env={"RRUN_TEST": f"checkpoint={checkpoint}"})
        assert stopped.returncode == 86, (stopped.stdout, stopped.stderr)
    assert call(capsys, 3, "restore", "--store-id", "f" * 32)["error"]["code"] == "ledger_mismatch"
    assert call(capsys, 0, "restore", "--store-id", store_id)["result"]["restored_commit_seq"] == 1
    assert not (root / "maintenance.installing.json").exists()
    assert len(list((root / "pre-restore").glob("*.sqlite3"))) == 1


def test_explicit_store_id_pins_default_without_switching(tmp_path, monkeypatch, capsys, tool_env):
    default, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    monkeypatch.chdir(tmp_path)
    managed_id, root = create(capsys, managed, "alpha")
    call(capsys, 0, "--ledger", root.name, "backup", "create")
    with Store(default) as store:
        default_id = store.store_id
    call(capsys, 0, "backup", "create")
    shutil.rmtree(default)
    assert call(capsys, 3, "restore", "--store-id", managed_id)["error"]["code"] == "ledger_mismatch"
    assert not (default / "store.sqlite3").exists()
    call(capsys, 0, "restore", "--store-id", default_id)
    with closing(sqlite3.connect(default / "store.sqlite3")) as db:
        assert db.execute("SELECT store_id FROM meta").fetchone() == (default_id,)


@pytest.mark.parametrize("present", [True, False], ids=["first-copy", "missing-base"])
def test_managed_clean_requires_verified_mapped_copy(prepared, capsys, monkeypatch, tool_env, present):  # noqa: F811
    repo, _, base = prepared
    backups = base / "backups"
    target = "dir:" + str(backups)
    _, managed, _ = layout(base, tool_env, config={"backup": {"targets": [target], "off_disk": [target]}})
    if present:
        backups.mkdir()
    _, root = bind(capsys, managed)
    git(repo, "add", "rrun-project.toml", ".rrun/project.toml")
    git(repo, "commit", "-qm", "bind project ledger")
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _fetch(repo, run, host_id=host_identity(), state_home=base / "same-host")
    target_root = backups / "ledgers" / root.name
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    if present:
        assert list((target_root / "manifests").glob("*/*.jsonl.gz"))
    else:
        assert "clean_manifest_on_store" in _codes(_row(call(capsys, 3, "clean", run)))
        failure = call(capsys, 6, "backup", "create")
        assert failure["error"]["code"] == "backup_failed" and target in failure["error"]["message"]
        assert not backups.exists()
        backups.mkdir()
    created = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    assert (target_root / created["name"]).is_file()
    assert _row(call(capsys, 0, "clean", run))["cleaned"]


@pytest.mark.rclone
def test_mapped_rclone_targets_require_existing_base(tmp_path, monkeypatch, capsys, tool_env):
    relay = StandInRelay(tmp_path / "relay", "plain")
    monkeypatch.setenv("RCLONE_CONFIG", str(relay.config))
    remote = "rclone:" + relay.remote + "/base"
    _, managed, _ = layout(tmp_path, tool_env, targets=[remote])
    store_id, root = create(capsys, managed, "alpha")
    assert call(capsys, 6, "--ledger", root.name, "backup", "create")["error"]["code"] == "backup_failed"
    assert not (relay.backing / "base").exists()
    mixed = call(capsys, 6, "backup", "create", "--all-ledgers")["result"]["ledgers"]
    assert [row["exit_class"] for row in mixed] == ["done", "incomplete"]
    assert (relay.backing / "base").is_dir()
    result = call(capsys, 0, "--ledger", root.name, "backup", "create")["result"]["targets"][0]
    assert result["target"] == remote + "/ledgers/" + root.name
    assert (relay.backing / "base" / "ledgers" / root.name / result["name"]).is_file()
    file = relay.backing / "base" / "ledgers" / root.name / result["name"]
    alias = tmp_path / "outside"
    alias.symlink_to(file)
    shutil.rmtree(tmp_path / "default")
    for source in (file, alias):
        assert call(capsys, 3, "--ledger", "default", "restore", str(source))["error"]["code"] == "restore_failed"
        assert not (tmp_path / "default" / "store.sqlite3").exists()
    default_snapshot = relay.backing / "base" / mixed[0]["result"]["targets"][0]["name"]
    call(capsys, 0, "--ledger", "default", "restore", str(default_snapshot))
    shutil.rmtree(root)
    call(capsys, 0, "--ledger", "alpha", "restore", "--store-id", store_id)


def test_all_ledgers_ignores_checkout_and_continues(tmp_path, monkeypatch, capsys, tool_env):
    settings = {"retention": {"watch_log_days": 1, "journal_days": 1}}
    default, managed, backups = layout(tmp_path, tool_env, config=settings)
    backups.mkdir()
    checkout(monkeypatch, tmp_path / "project", "alpha", "a")
    _, alpha = bind(capsys, managed)
    _, bravo = create(capsys, managed, "bravo")
    call(capsys, 0, "reconcile", "--all-ledgers")
    assert (default / "store.sqlite3").is_file()
    bogus = managed / f"bogus-{'0' * 32}"
    with Store(bogus):
        pass
    alpha_backup = backups / "ledgers" / alpha.name
    alpha_backup.parent.mkdir()
    alpha_backup.write_text("block just alpha's backup")
    failed = call(capsys, 6, "backup", "create", "--all-ledgers")["result"]
    assert [row["ledger"]["name"] for row in failed["ledgers"]] == ["default", "alpha", "bravo"]
    assert [row["exit_class"] for row in failed["ledgers"]] == ["done", "incomplete", "done"]
    assert failed["ledgers"][1]["error"]["code"] == "backup_failed"
    assert len(failed["warnings"]) == 1 and str(bogus) in failed["warnings"][0]
    assert list((backups / "ledgers" / bravo.name).glob("*.sqlite3"))
    alpha_backup.unlink()
    call(capsys, 0, "backup", "create", "--all-ledgers")
    verified = call(capsys, 0, "backup", "verify", "--all-ledgers")["result"]["ledgers"]
    assert all(row["result"]["verified"] for row in verified)

    state = state_dir()
    bravo_client = Client(state / "ledgers" / bravo.name, InProcessTransport(bravo), {"kind": "script"})
    assert bravo_client.write("project.register", {"project_id": "b" * 32, "key": "bravo"})["ok"]
    journals = []
    for ledger in (alpha, bravo):
        (path,) = (state / "ledgers" / ledger.name / "journal").glob("*.json")
        entry = json.loads(path.read_text())
        entry["acknowledged_at"] = "2020-01-01T00:00:00.000000Z"
        path.write_text(json.dumps(entry))
        journals.append(path)
    watch = state_dir() / "watches" / ("a" * 32 + ".log")
    watch.parent.mkdir()
    watch.touch()
    os.utime(watch, (1, 1))
    watch.with_suffix(".json").write_text(json.dumps({"pid": 999_000_000, "verdict": "done"}))
    for action in ("plan", "apply"):
        rows = call(capsys, 0, "retention", action, "--all-ledgers")["result"]["ledgers"]
        assert [row["result"]["watch_logs"]["count"] for row in rows] == [1, 0, 0]
        assert [row["result"]["journal"]["count"] for row in rows] == [0, 1, 0]
    assert not watch.exists()
    assert not journals[0].exists() and journals[1].exists()
    assert call(capsys, 2, "--ledger", alpha.name, "reconcile", "--all-ledgers")["error"]["code"] == "usage"
    assert main(["backup", "list", "--all-ledgers", "--json"]) == 2


def test_all_ledgers_reports_worst_failure_class(tmp_path, monkeypatch, capsys, tool_env):
    _, managed, _ = layout(tmp_path, tool_env)
    create(capsys, managed, "alpha")
    create(capsys, managed, "bravo")

    def reconcile(client, *_args, **_keywords):
        if client.ledger.name == "default":
            raise ToolError("site_failed", "site failed", exit_class="failed")
        if client.ledger.name == "alpha":
            raise ToolError("site_unreachable", "site unreachable", exit_class="unreachable")
        return {"sites": {}, "spool_remaining": 0}

    monkeypatch.setattr("rrun.commands.reconcile.reconcile_sites", reconcile)
    result = call(capsys, 4, "reconcile", "--all-ledgers")
    assert result["error"]["code"] == "site_unreachable"
    assert [row["exit_class"] for row in result["result"]["ledgers"]] == ["failed", "unreachable", "done"]
    write_config(tool_env, values={"store": {"home": "cluster"}})
    assert call(capsys, 2, "reconcile", "--all-ledgers")["error"]["code"] == "store_not_local"


def test_live_restore_cannot_duplicate_a_pinned_run(prepared, tool_env, capsys, monkeypatch):  # noqa: F811
    repo, _, base = prepared
    policy = {"kinds": {"validation": {"auto_clean_after_days": 1, "auto_clean_sites": ["test"]}}}
    default, managed, backups = layout(base, tool_env, config=policy)
    backups.mkdir()
    store_id, root = bind(capsys, managed)
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "bind ledger")
    submitted = _ready(prepared, capsys, monkeypatch)
    run = submitted["run_id"]
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    with sqlite3.connect(root / "store.sqlite3") as db:
        db.execute("UPDATE runs SET registered_at='2020-01-01T00:00:00.000000Z' WHERE run_id=?", (run,))
    snapshot = call(capsys, 0, "backup", "create")["result"]["targets"][0]["name"]
    loose = base / "loose" / snapshot
    shutil.copytree(backups / "ledgers" / root.name, loose.parent)
    call(capsys, 0, "pin", run, "--reason", "retain")
    duplicate = ["--ledger", "duplicate", "restore", "--store-id", store_id, str(loose)]
    assert call(capsys, 3, *duplicate)["error"]["code"] == "ledger_mismatch"
    assert call(capsys, 3, "--ledger", "default", "restore", str(loose))["error"]["code"] == "ledger_mismatch"
    assert not (default / "store.sqlite3").exists()
    call(capsys, 0, *duplicate, "--to", str(base / "isolated"))
    sweep = call(capsys, 0, "reconcile", "--all-ledgers")["result"]
    assert [r["ledger"]["name"] for r in sweep["ledgers"]] == ["default", "proj"]
    assert Path(submitted["run_directory"]).is_dir()
    assert not (managed / f"duplicate-{store_id}").exists()


def test_managed_restore_checks_live_default_id(tmp_path, monkeypatch, capsys, tool_env):
    default, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    monkeypatch.chdir(tmp_path)
    with Store(default) as store:
        store_id = store.store_id
    name = call(capsys, 0, "backup", "create")["result"]["targets"][0]["name"]
    assert (
        call(capsys, 3, "--ledger", "copy", "restore", "--store-id", store_id, str(backups / name))["error"]["code"]
        == "ledger_mismatch"
    )
    assert not (managed / f"copy-{store_id}").exists()


def test_live_restore_remembers_binding_on_new_workstation(prepared, tool_env, capsys, monkeypatch):  # noqa: F811
    repo, _, base = prepared
    default, managed, backups = layout(base, tool_env)
    backups.mkdir()
    _, root = bind(capsys, managed)
    call(capsys, 0, "backup", "create")
    shutil.rmtree(root)
    monkeypatch.setenv("XDG_STATE_HOME", str(base / "fresh"))
    call(capsys, 0, "restore")
    (repo / ".rrun" / "project.toml").unlink()
    git(repo, "checkout", "--", "rrun-project.toml")
    assert call(capsys, 3, "submit", "submit.toml", "--dry-run")["error"]["code"] == "project_bound"
    assert not default.exists()


def test_failed_restore_releases_only_a_new_reservation(tmp_path, monkeypatch, capsys, tool_env):
    _, managed, _ = layout(tmp_path, tool_env)
    monkeypatch.chdir(tmp_path)
    store_id = "a" * 32
    root = managed / f"alpha-{store_id}"
    args = ["--ledger", "alpha", "restore", "--store-id", store_id]
    assert call(capsys, 3, *args)["error"]["code"] == "restore_failed"
    assert not root.exists()
    root.mkdir()
    (root / "restore.lock").touch()
    assert call(capsys, 3, *args)["error"]["code"] == "restore_failed"
    assert (root / "restore.lock").is_file()
    root.rename(tmp_path / "retired")
    create(capsys, managed, "alpha")


def test_restore_name_with_id_suffix_after_loss(tmp_path, monkeypatch, capsys, tool_env):
    _, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    monkeypatch.chdir(tmp_path)
    name = "alpha-" + "b" * 32
    store_id, root = create(capsys, managed, name)
    call(capsys, 0, "--ledger", root.name, "backup", "create")
    shutil.rmtree(root)
    call(capsys, 0, "--ledger", name, "restore", "--store-id", store_id)
    assert (root / "store.sqlite3").is_file()
    assert (
        call(capsys, 3, "--ledger", root.name, "restore", "--store-id", "c" * 32)["error"]["code"] == "ledger_mismatch"
    )


def test_sweep_backs_up_relocated_root_and_reports_busy_ledger(tmp_path, capsys, tool_env):
    _, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    _, locked = create(capsys, managed, "alpha")
    _, moved = create(capsys, managed, "bravo")
    physical = tmp_path / "larger-disk"
    moved.rename(physical)
    moved.symlink_to(physical, target_is_directory=True)
    with closing(sqlite3.connect(locked / "store.sqlite3")) as connection:
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("BEGIN EXCLUSIVE")
        result = call(capsys, 4, "backup", "create", "--all-ledgers")["result"]
    assert [r["ledger"]["name"] for r in result["ledgers"]] == ["default", "alpha", "bravo"]
    assert [r["exit_class"] for r in result["ledgers"]] == ["done", "unreachable", "done"]
    assert result["ledgers"][1]["error"]["code"] == "store_busy"
    assert not result["warnings"]
    assert list((backups / "ledgers" / moved.name).glob("*.sqlite3"))


def test_sweep_reports_unreadable_sqlite_database(tmp_path, capsys, tool_env):
    _, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    _, damaged = create(capsys, managed, "alpha")
    _, good = create(capsys, managed, "bravo")
    with (damaged / "store.sqlite3").open("r+b") as stream:
        stream.seek(100)  # SQLite page-one b-tree header, after the database header.
        stream.write(b"\xff")
    rows = call(capsys, 4, "backup", "create", "--all-ledgers")["result"]["ledgers"]
    assert [row["exit_class"] for row in rows] == ["done", "unreachable", "done"]
    assert list((backups / "ledgers" / good.name).glob("*.sqlite3"))


@pytest.mark.parametrize("blocked", [False, True], ids=["unused", "uncreatable"])
def test_plain_default_restore_keeps_the_default_only_layout(tmp_path, monkeypatch, capsys, tool_env, blocked):
    monkeypatch.chdir(tmp_path)
    parent = tmp_path / "unused"
    if blocked:
        parent.touch()
    managed = parent / "ledgers"
    default, _, backups = layout(tmp_path, tool_env)
    write_config(
        tool_env,
        values={
            "store": {"path": str(default), "ledgers": str(managed)},
            "backup": {"targets": ["dir:" + str(backups)]},
        },
    )
    backups.mkdir()
    call(capsys, 0, "backup", "create")
    before = set(tmp_path.iterdir())
    call(capsys, 0, "restore")
    assert set(tmp_path.iterdir()) == before
    assert not managed.exists()
    assert (default / "restore.lock").is_file()


@pytest.mark.parametrize("first", ["default", "managed"])
def test_overlapping_first_restores_install_one_live_copy(tmp_path, monkeypatch, capsys, tool_env, first):
    from argparse import Namespace
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from rrun.codes import LedgerError
    from rrun.commands.restore import restore
    from rrun.store import maintenance
    from rrun.store.locks import FileLock

    monkeypatch.chdir(tmp_path)
    default, managed, backups = layout(tmp_path, tool_env)
    backups.mkdir()
    with Store(default) as store:
        store_id = store.store_id
    backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]["name"]
    shutil.rmtree(default)
    assert not managed.exists()
    managed_root = managed / f"alpha-{store_id}"
    first_root = default if first == "default" else managed_root
    second_root = managed_root if first == "default" else default
    gate = default / "restore.lock" if first == "default" else managed / ".create.lock"
    installing, contending, release = Event(), Event(), Event()
    install_database = maintenance.install_database
    lock_init = FileLock.__init__

    def pause_first(root, *args, **kwargs):
        if root == first_root:
            installing.set()
            assert release.wait(timeout=10)
        return install_database(root, *args, **kwargs)

    def entering_lock(lock, path, *args, **kwargs):
        if path == gate and installing.is_set():
            contending.set()
        return lock_init(lock, path, *args, **kwargs)

    monkeypatch.setattr(maintenance, "install_database", pause_first)
    monkeypatch.setattr(FileLock, "__init__", entering_lock)

    def recover(root):
        is_default = root == default
        return restore(
            Namespace(
                command="restore",
                ledger="default" if is_default else "alpha",
                backup=str(backups / backup),
                store_id=None if is_default else store_id,
                to=None,
            )
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        winner = pool.submit(recover, first_root)
        try:
            assert installing.wait(timeout=10)
            if first == "default":
                assert not managed.exists()
            else:
                assert not default.exists()
            contender = pool.submit(recover, second_root)
            assert contending.wait(timeout=10)
        finally:
            release.set()
        assert winner.result(timeout=10)["store_dir"] == str(first_root)
        with pytest.raises(LedgerError) as refused:
            contender.result(timeout=10)
        assert refused.value.code == "ledger_mismatch"
    assert (first_root / "store.sqlite3").is_file()
    assert not (second_root / "store.sqlite3").exists()
