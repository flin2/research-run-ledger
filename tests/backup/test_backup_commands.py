# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import sqlite3

from rrun.store import Store
from support.launcher import run_launched
from support.sites import tool_env, write_config


def call(env, *args, code=0):
    result = run_launched("rrun", ["backup", *args, "--json"], env=env)
    assert result.returncode == code, (result.stdout, result.stderr)
    return json.loads(result.stdout)


def test_cli_checkpoint_list_and_pruning(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "destination"
    target.mkdir()
    write_config(
        env,
        values={
            "store": {"path": str(root)},
            "backup": {"targets": ["dir:" + str(target)], "keep": {"daily": 0, "weekly_months": 0, "monthly": "0"}},
        },
    )
    checkpoint_env = dict(env, RRUN_TEST="checkpoint=backup.validated")
    stopped = run_launched("rrun", ["backup", "create", "--json"], env=checkpoint_env)
    assert stopped.returncode == 86
    assert call(env, "list")["result"]["targets"][0]["backups"] == []
    first = call(env, "create")["result"]["targets"][0]
    second = call(env, "create")["result"]["targets"][0]
    assert second["pruned"] == [first["name"]]
    listing = call(env, "list")["result"]["targets"][0]
    assert listing["backups"][0]["name"] == second["name"]
    assert listing["backups"][0]["verified"] and listing["warning"] is None
    assert not (target / first["name"]).exists()
    with sqlite3.connect(root / "store.sqlite3") as connection:
        connection.execute(
            "UPDATE backups SET verified_at = '2020-01-01T00:00:00.000000Z' WHERE name = ?", (second["name"],)
        )
    assert "stale" in call(env, "list")["result"]["targets"][0]["warning"]


def test_remote_home_refused(tmp_path):
    env = tool_env(tmp_path)
    write_config(env, values={"store": {"home": "cluster"}})
    for action in ("list", "create"):
        error = call(env, action, code=2)["error"]
        assert error["code"] == "backup_store_not_local" and "cluster" in error["fix"]


def test_backup_does_not_recreate_a_missing_directory_target(tmp_path):
    from test_backup_manifest import request

    from rrun.store import StoreConfig

    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "unmounted-share"
    value = "dir:" + str(target)
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": [value], "off_disk": [value]}})
    _, _, message = request()
    with Store(root, StoreConfig(backup_targets=(value,))) as store:
        assert store.serve(message)["ok"]
        assert not store.connection.execute("SELECT 1 FROM manifest_copies").fetchall()
    result = call(env, "create", code=6)
    assert result["error"]["code"] == "backup_failed"
    assert value in result["error"]["message"]
    assert not target.exists()


def test_pending_manifest_on_failed_arrival(tmp_path):
    from rrun.store import StoreConfig
    from test_backup_manifest import request

    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "bad-target"
    target.write_text("x")
    value = "dir:" + str(target)
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": [value]}})
    digest, _, message = request()
    with Store(root, StoreConfig(backup_targets=(value,))) as store:
        assert store.serve(message)["ok"]
    assert call(env, "list")["result"]["targets"][0]["pending_manifests"] == [digest]


def test_no_pruning_when_manifest_copy_fails(tmp_path):
    from rrun.store import StoreConfig
    from test_backup_manifest import request

    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "target"
    target.mkdir()
    value = "dir:" + str(target)
    write_config(
        env,
        values={
            "store": {"path": str(root)},
            "backup": {"targets": [value], "keep": {"daily": 0, "weekly_months": 0, "monthly": "0"}},
        },
    )
    first = call(env, "create")["result"]["targets"][0]
    digest, _, message = request()
    with Store(root, StoreConfig(backup_targets=(value,))) as store:
        assert store.serve(message)["ok"]
    (root / "manifests" / digest[:2] / (digest + ".jsonl.gz")).unlink()
    result = call(env, "create", code=6)
    assert result["error"]["code"] == "backup_failed"
    assert (target / first["name"]).exists()
