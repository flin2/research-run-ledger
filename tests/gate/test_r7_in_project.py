# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise a project ledger across Git checkouts and workstation state."""

from contextlib import closing
import json
from pathlib import Path
import shlex
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import tomllib

import pytest

from clean.test_clean_integration import _codes, _row
from gate.test_r2_loop import call
from gate.test_r7_home_ops import layout
from rrun.commands import clean
from seal.test_store import request
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import tool_env as workstation_env, write_config


def _commit(repo, message):
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", message)


def _bind(capsys, repo, *args):
    result = call(capsys, 0, "ledger", "init", "--in-project", *args)["result"]
    (repo / "rrun-project.toml").unlink()
    _commit(repo, "bind in-project ledger")
    binding = tomllib.loads((repo / ".rrun/project.toml").read_text())["ledger"]
    assert {key: binding[key] for key in ("id", "name")} == result["ledger"]
    assert binding["path"] == ".rrun/ledgers"
    return binding, repo / binding["path"] / f"{binding['name']}-{binding['id']}"


def _sql(root, statement, arguments=()):
    with closing(sqlite3.connect(root / "store.sqlite3")) as connection, connection:
        return connection.execute(statement, arguments).fetchall()


def _launch(repo, *args, env=None, status=0):
    process = run_launched("rrun", [*args, "--json"], env=env, cwd=repo)
    assert process.returncode == status, process.stdout + process.stderr
    return json.loads(process.stdout) if process.stdout else None


def test_remembered_in_project_selection_follows_run_and_restore(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    default, managed, backups = layout(base, tool_env)
    backups.mkdir()
    old = base / "old"
    git(repo, "worktree", "add", "--detach", str(old))
    binding, root = _bind(capsys, repo, "--name", "weekly")
    monkeypatch.chdir(old)
    for selector in ([], ["--ledger", "default"]):
        assert call(capsys, 0, *selector, "config", "show")["result"]["ledger"]["path"] == str(default)
    assert call(capsys, 3, "--ledger", "other", "config", "show")["error"]["code"] == "ledger_missing"
    assert _launch(base, "--ledger", "weekly", "config", "show", status=3)["error"]["code"] == "ledger_missing"

    run = call(capsys, 0, "--ledger", "weekly", "submit", "submit.toml")["result"]
    scheduler.wait("slurm", run["jobs"][0]["id"], "COMPLETED")
    command, *wait = shlex.split(run["wait_command"])
    assert command == "rrun"
    assert call(capsys, 0, *wait, "--poll", "0.1", "--deadline", "10s")["result"]["verdict"] == "done"
    run_id = run["run_id"]
    assert call(capsys, 0, "--ledger", root.name, "show", run_id)["result"]["run"]["run_id"] == run_id
    assert call(capsys, 0, "--ledger", "weekly", "submit", "--resume", run_id)["result"]["run_id"] == run_id
    call(capsys, 0, "--ledger", "weekly", "fetch", run_id)

    layout(base, tool_env, config={"store": {"home": "absent-home", "path": str(default), "ledgers": str(managed)}})
    backup = call(capsys, 0, "--ledger", "weekly", "backup", "create")["result"]["targets"][0]
    shutil.rmtree(root)
    assert call(capsys, 0, "--ledger", root.name, "restore")["result"]["backup"] == backup["name"]
    assert _sql(root, "SELECT store_id FROM meta") == [(binding["id"],)]
    assert _sql(root, "SELECT run_id FROM runs") == [(run_id,)]
    assert not default.exists() and not managed.exists() and not (old / ".rrun/ledgers").exists()


@pytest.mark.parametrize("join", [False, True])
def test_submodule_ledger_from_parent_worktree(prepared, capsys, monkeypatch, tool_env, join):  # noqa: F811
    repo, _, base = prepared
    layout(base, tool_env)
    source = base / "source"
    source.mkdir()
    git(source, "init", "-q")
    git(source, "config", "user.email", "example@example.invalid")
    git(source, "config", "user.name", "Example")
    monkeypatch.chdir(source)
    call(capsys, 0, "project", "init", "--key", "code")
    _commit(source, "initialize submodule project")
    monkeypatch.chdir(repo)
    git(repo, "-c", "protocol.file.allow=always", "submodule", "add", "-q", str(source), "code")
    _, parent_store = _bind(capsys, repo)
    linked = base / "linked"
    git(repo, "worktree", "add", "--detach", str(linked))
    git(linked, "-c", "protocol.file.allow=always", "submodule", "update", "-q", "--init")

    monkeypatch.chdir(linked / "code")
    options = ["--join", ".."] if join else ["--in-project"]
    binding = call(capsys, 0, "ledger", "init", *options)["result"]["ledger"]
    expected = parent_store if join else repo / "code/.rrun/ledgers" / f"code-{binding['id']}"
    relative = "../.rrun/ledgers" if join else ".rrun/ledgers"
    assert tomllib.loads(Path(".rrun/project.toml").read_text())["ledger"] == {**binding, "path": relative}
    assert call(capsys, 0, "config", "show")["result"]["ledger"]["path"] == str(expected)
    assert _sql(expected, "SELECT store_id FROM meta") == [(binding["id"],)]
    assert not list((repo / ".git").rglob("store.sqlite3")) and not (linked / "code/.rrun/ledgers").exists()

    monkeypatch.chdir(repo / "code")
    if not join:
        options += ["--store-id", binding["id"]]
    call(capsys, 0, "ledger", "init", *options)
    assert call(capsys, 0, "config", "show")["result"]["ledger"]["path"] == str(expected)


def test_worktree_and_joined_repo_resume_parent_checkpoint(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    layout(base, tool_env)
    (repo / "run.sh").write_text('#!/bin/bash\nprintf saved > "$DIR_RUN/checkpoint/sample"\n')
    _commit(repo, "write a checkpoint")
    binding, root = _bind(capsys, repo)

    worktree = base / "linked checkout"
    git(repo, "worktree", "add", "--detach", str(worktree))
    monkeypatch.chdir(worktree)
    source = call(capsys, 0, "submit", "submit.toml")["result"]
    scheduler.wait("slurm", source["jobs"][0]["id"], "COMPLETED")
    call(capsys, 0, "wait", source["run_id"], "--deadline", "10s", "--poll", "0.1")
    assert not (worktree / ".rrun/ledgers").exists()
    assert call(capsys, 0, "config", "show")["result"]["ledger"]["path"] == str(root)

    subrepo = repo / "nested"
    subrepo.mkdir()
    git(subrepo, "init", "-q")
    git(subrepo, "config", "user.email", "example@example.invalid")
    git(subrepo, "config", "user.name", "Example")
    monkeypatch.chdir(subrepo)
    call(capsys, 0, "project", "init", "--key", "nested", "--site", "test")
    call(capsys, 0, "ledger", "init", "--join", "..")
    assert tomllib.loads((subrepo / ".rrun/project.toml").read_text())["ledger"] == {
        **binding,
        "path": "../.rrun/ledgers",
    }
    (subrepo / "submit.toml").write_text(f'kind="validation"\nentrypoint="run.sh"\nresume_from="{source["run_id"]}"\n')
    (subrepo / "run.sh").write_text('#!/bin/bash\ntest "$(cat "$DIR_RESUME_CHECKPOINT/sample")" = saved\n')
    (subrepo / "run.sh").chmod(0o755)
    _commit(subrepo, "use the parent checkpoint")
    resumed = call(capsys, 0, "submit", "submit.toml")["result"]
    scheduler.wait("slurm", resumed["jobs"][0]["id"], "COMPLETED")
    assert _sql(root, "SELECT run_id, checkpoint_run_id FROM checkpoint_deps") == [
        (resumed["run_id"], source["run_id"]),
    ]
    assert Path(resumed["run_directory"]).is_relative_to(base / "root" / "_ledgers" / root.name)

    child = subrepo / "child"
    child.mkdir()
    git(child, "init", "-q")
    monkeypatch.chdir(child)
    call(capsys, 0, "project", "init", "--key", "child", "--site", "test")
    call(capsys, 0, "ledger", "init", "--join", "..")
    assert tomllib.loads((child / ".rrun/project.toml").read_text())["ledger"] == {
        **binding,
        "path": "../../.rrun/ledgers",
    }
    assert call(capsys, 0, "--ledger", root.name, "config", "show")["result"]["ledger"]["path"] == str(root)


def test_missing_clone_and_git_ignore_after_restore(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _, base = prepared
    default, managed, backups = layout(base, tool_env)
    backups.mkdir()
    previous = git(repo, "rev-parse", "HEAD")
    binding, root = _bind(capsys, repo, "--name", "weekly")
    assert root == repo / ".rrun/ledgers" / ("weekly-" + binding["id"])

    clone = base / "clone"
    git(base, "clone", "-q", str(repo), str(clone))
    monkeypatch.chdir(clone)
    before = set(clone.rglob("*"))
    assert call(capsys, 3, "events")["error"]["code"] == "ledger_missing"
    assert set(clone.rglob("*")) == before
    assert not default.exists() and not managed.exists()

    linked = base / "bound"
    git(repo, "worktree", "add", "--detach", str(linked))
    monkeypatch.chdir(linked)
    backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    assert call(capsys, 3, "restore", "--to", str(clone / root.relative_to(repo)))["error"]["code"] == "restore_failed"
    git(repo, "checkout", "--detach", previous)

    def still_ignored():
        assert (root / ".gitignore").read_text() == "*\n"
        database = (root / "store.sqlite3").relative_to(repo).as_posix()
        assert git(repo, "check-ignore", database) == database
        assert not git(repo, "status", "--porcelain", "--untracked-files=all")
        git(repo, "add", "-A")
        assert not git(repo, "diff", "--cached", "--name-only")

    still_ignored()
    dry_run = call(capsys, 0, "--ledger", "weekly", "config", "show")["result"]
    assert dry_run["ledger"]["id"] == binding["id"]
    assert _launch(repo, "submit", "submit.toml", "--dry-run", status=3)["error"]["code"] == "project_bound"
    _launch(repo, "--ledger", "weekly", "submit", "submit.toml", "--dry-run")

    (root / "store.sqlite3").unlink()
    (root / ".gitignore").unlink()
    call(capsys, 0, "restore")
    still_ignored()
    shutil.rmtree(root)
    assert call(capsys, 3, "backup", "list")["error"]["code"] == "ledger_missing"
    assert not root.exists()
    restored = call(capsys, 0, "restore")["result"]
    assert restored["backup"] == backup["name"]
    assert _sql(root, "SELECT store_id FROM meta") == [(binding["id"],)]
    assert _sql(root, "SELECT key FROM projects") == [("proj",)]
    still_ignored()

    call(capsys, 0, "ledger", "unbind")
    fresh = call(capsys, 0, "ledger", "init", "--in-project", "--name", "weekly")["result"]["ledger"]
    assert fresh["id"] != binding["id"]
    assert root.exists() and (root.with_name("weekly-" + fresh["id"]) / ".gitignore").read_text() == "*\n"
    assert call(capsys, 3, "restore", "--store-id", binding["id"])["error"]["code"] == "ledger_mismatch"

    # A hand-written binding selects one of the two same-name stores in the base directory.
    tracked = linked / ".rrun/project.toml"
    project_settings = tracked.read_text().split("[ledger]", 1)[0]
    tracked.write_text(project_settings + f'[ledger]\nname="weekly"\nid="{binding["id"]}"\npath=".rrun/ledgers"\n')
    pinned = call(capsys, 0, "--ledger", root.name, "config", "show")["result"]["ledger"]
    assert (pinned["id"], pinned["path"]) == (binding["id"], str(root))
    selected = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    assert _sql(root, "SELECT name FROM backups WHERE name = ?", (selected["name"],)) == [(selected["name"],)]
    assert _sql(root.with_name("weekly-" + fresh["id"]), "SELECT name FROM backups") == []


@pytest.mark.parametrize("checkpoint", ["ledger.created", "ledger.registered"])
def test_restart_in_project_init_from_legacy_project(prepared, tool_env, capsys, checkpoint):  # noqa: F811
    repo, _, base = prepared
    layout(base, tool_env)
    _launch(repo, "ledger", "init", "--in-project", env={"RRUN_TEST": f"checkpoint={checkpoint}"}, status=86)
    assert (repo / "rrun-project.toml").is_file() and not (repo / ".rrun/project.toml").exists()
    (root,) = (repo / ".rrun/ledgers").iterdir()
    (_, _, store_id) = root.name.rpartition("-")
    binding, recovered = _bind(capsys, repo, "--store-id", store_id)
    assert recovered == root and binding["id"] == store_id
    assert _sql(root, "SELECT key FROM projects") == [("proj",)]


def test_project_operations_are_local_with_remote_managed_home(prepared, tool_env, capsys):  # noqa: F811
    repo, _, base = prepared
    backups = base / "backups"
    backups.mkdir()
    default, managed = base / "remote-default", base / "remote-managed"
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={
            "store": {"home": "absent-home", "path": str(default), "ledgers": str(managed)},
            "backup": {"targets": [f"dir:{backups}"]},
        },
    )
    binding, root = _bind(capsys, repo)
    listed = call(capsys, 0, "ledger", "ls")["result"]
    assert listed["items"][0]["id"] == binding["id"] and listed["warnings"]
    call(capsys, 0, "backup", "create")
    call(capsys, 0, "backup", "verify")
    call(capsys, 0, "retention", "plan")
    call(capsys, 0, "reconcile")
    for destination in (default, managed / "copy"):
        assert call(capsys, 3, "restore", "--to", str(destination))["error"]["code"] == "restore_failed"
        assert not destination.exists()
    for command, status, code in (
        (["backup", "list"], 2, "backup_store_not_local"),
        (["retention", "plan"], 3, "retention_store_not_local"),
        (["restore"], 2, "restore_store_not_local"),
    ):
        assert call(capsys, status, "--ledger", "unrelated", *command)["error"]["code"] == code
    shutil.rmtree(root)
    call(capsys, 0, "restore")
    assert (root / "store.sqlite3").is_file()


def test_serve_and_sweep_leave_in_project_ledger_out(prepared, tool_env, capsys):  # noqa: F811
    repo, _, base = prepared
    _, managed, _ = layout(base, tool_env)
    binding, root = _bind(capsys, repo)
    command = [sys.executable, "-m", "rrun", "serve", "--ledger", binding["name"], "--store-id", binding["id"]]
    hello = json.dumps(request("store.hello", {}))

    def serve_error():
        process = subprocess.run(command, input=hello, capture_output=True, text=True, cwd=repo, check=True)
        return json.loads(process.stdout)["error"]

    assert serve_error()["code"] == "ledger_missing"
    managed.mkdir()
    (managed / root.name).symlink_to(root, target_is_directory=True)
    assert serve_error()["code"] == "ledger_missing"
    sweep = call(capsys, 0, "reconcile", "--all-ledgers")["result"]
    assert [item["ledger"]["name"] for item in sweep["ledgers"]] == ["default"]
    assert "project .rrun" in sweep["warnings"][0]


def test_synced_directory_wait_fetch_backup_and_clean(prepared, tool_env, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    layout(base, tool_env, targets=[])
    (repo / "run.sh").write_text('#!/bin/bash\nprintf "preserved output" > "$DIR_RUN/output/result.txt"\n')
    _commit(repo, "produce a verified output")
    monkeypatch.setenv("RRUN_ACTOR", "session=first-desk")
    binding, root = _bind(capsys, repo)
    submitted = call(capsys, 0, "submit", "submit.toml")["result"]
    run = submitted["run_id"]
    run_dir = Path(submitted["run_directory"])
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    call(capsys, 0, "reconcile", "--site", "test")
    first_fetch = _launch(repo, "fetch", run, env={"RRUN_TEST_HOST_ID": "first-desk"})["result"]
    assert (Path(first_fetch["destination"]) / "output/result.txt").read_text() == "preserved output"

    second = workstation_env(base / "second-desk")
    second_checkout = base / "second-checkout"
    git(base, "clone", "-q", str(repo), str(second_checkout))
    second_root = second_checkout / root.relative_to(repo)
    shutil.copytree(root, second_root)
    second["RRUN_ACTOR"] = "session=second-desk"
    second_config = dict(second, RRUN_TEST_HOST_ID="second-desk")
    default = base / "second-default"
    store = {"path": str(default), "ledgers": str(base / "second-managed")}
    write_config(second, aliases={"test": "local"}, values={"store": store})
    copied_site = Path(second["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    copied_site.parent.mkdir()
    shutil.copyfile(Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml", copied_site)
    wait = _launch(
        second_checkout,
        "wait",
        run,
        "--deadline",
        "10s",
        "--poll",
        "0.1",
        "--detach",
        env=second_config,
    )["result"]
    watch_file = Path(second["XDG_STATE_HOME"]) / "rrun/watches" / (wait["watch_id"] + ".json")
    until = time.monotonic() + 10
    while True:
        watch = json.loads(watch_file.read_text())
        if watch["verdict"] is not None:
            break
        assert time.monotonic() < until, watch
        time.sleep(0.05)
    assert watch["verdict"] == "done", watch
    assert watch["route"]["in_project"] is True
    assert watch["request"]["store"] == {"home": "local", "path": str(second_root)}
    fetched = _launch(
        second_checkout,
        "fetch",
        run,
        "--takeover",
        "working on the second desk",
        env=second_config,
    )["result"]
    output = Path(fetched["destination"]) / "output/result.txt"
    assert output.is_relative_to(second_checkout) and output.read_bytes() == b"preserved output"
    fetched_hosts = _sql(second_root, "SELECT host_id FROM manifest_copies WHERE location_kind = 'fetched'")
    assert set(fetched_hosts) == {("first-desk",), ("second-desk",)}
    blocked = _launch(
        second_checkout,
        "clean",
        run,
        "--takeover",
        "working on the second desk",
        env=second_config,
        status=3,
    )
    assert _codes(_row(blocked)) == {"clean_manifest_on_store"}
    assert "rrun backup create" in _row(blocked)["blockers"][0]["fix"]
    assert run_dir.exists()

    backups = base / "off-disk"
    backups.mkdir()
    target = f"dir:{backups}"
    write_config(
        second,
        aliases={"test": "local"},
        values={
            "store": store,
            "backup": {
                "targets": [target],
                "off_disk": [target],
                "keep": {"daily": 0, "weekly_months": 0, "monthly": "0"},
            },
        },
    )
    for key in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "RRUN_ACTOR"):
        monkeypatch.setenv(key, second[key])
    monkeypatch.chdir(second_checkout)
    monkeypatch.setattr("rrun.client.machine._HOST_ID", "second-desk")
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    target_root = backups / "ledgers" / second_root.name
    assert Path(backup["target"][4:]) == target_root
    assert call(capsys, 0, "backup", "verify")["result"]["verified"]
    (digest,) = _sql(second_root, "SELECT current_seal_digest FROM runs WHERE run_id = ?", (run,))[0]
    filename = Path("manifests") / digest[:2] / (digest + ".jsonl.gz")
    assert (target_root / filename).read_bytes() == (second_root / filename).read_bytes()
    refusal = _row(call(capsys, 3, "clean", run))
    assert _codes(refusal) == {"takeover_required"}

    def interrupt(name):
        if name == "clean.cleaning":
            raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(clean, "checkpoint", interrupt)
        call(capsys, 130, "clean", run, "--takeover", "working on the second desk")

    database = second_root / "store.sqlite3"
    reserved = base / "reserved.sqlite3"
    latest_database = base / "latest.sqlite3"
    shutil.copyfile(database, reserved)
    call(capsys, 0, "note", run, "reservation is durable")
    shutil.copyfile(database, latest_database)
    reserved.replace(database)
    assert _codes(_row(call(capsys, 3, "clean", run))) == {"ledger_diverged"}
    assert run_dir.is_dir() and (run_dir / "output/result.txt").read_text() == "preserved output"
    latest_database.replace(database)
    assert _row(call(capsys, 0, "clean", run, "--takeover", "working on the second desk"))["cleaned"]
    assert not run_dir.exists() and output.read_bytes() == b"preserved output"
    assert _sql(second_root, "SELECT store_id FROM meta") == [(binding["id"],)]
    assert _sql(second_root, "SELECT run_id, site_data_state FROM runs") == [(run, "cleaned")]
    assert _sql(root, "SELECT run_id, site_data_state FROM runs") == [(run, "present")]
    assert not default.exists()

    (target_root / backup["name"]).unlink()
    _sql(second_root, "UPDATE backups SET created_at = '2020-01-01T00:00:00.000000Z' WHERE name = ?", (backup["name"],))
    latest = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    assert not latest["pruned"] and (target_root / latest["name"]).is_file()
    assert _sql(second_root, "SELECT pruned_at FROM backups WHERE name = ?", (backup["name"],)) == [(None,)]


@pytest.mark.parametrize("subdirectory", ["managed", "ledgers"])
def test_managed_root_inside_dot_rrun_is_served_and_swept(prepared, tool_env, capsys, subdirectory):  # noqa: F811
    repo, _, base = prepared
    managed = Path(tool_env["HOME"]) / ".rrun" / subdirectory
    layout(base, tool_env, config={"store": {"path": str(base / "default"), "ledgers": str(managed)}})
    ledger = call(capsys, 0, "ledger", "create", "alpha")["result"]["ledger"]
    assert call(capsys, 0, "ledger", "ls")["result"]["items"][0]["id"] == ledger["id"]
    hello = subprocess.run(
        [sys.executable, "-m", "rrun", "serve", "--ledger", "alpha", "--store-id", ledger["id"]],
        input=json.dumps(request("store.hello", {})),
        capture_output=True,
        text=True,
        cwd=repo,
        check=True,
    )
    assert json.loads(hello.stdout)["ok"]
    sweep = call(capsys, 0, "reconcile", "--all-ledgers")["result"]
    assert [item["ledger"]["name"] for item in sweep["ledgers"]] == ["default", "alpha"]


@pytest.mark.rclone
def test_in_project_rclone_prune_preserves_missing_object(prepared, tool_env, capsys, monkeypatch):  # noqa: F811
    from support.relay import StandInRelay

    repo, _, base = prepared
    relay = StandInRelay(base / "relay", "plain")
    monkeypatch.setenv("RCLONE_CONFIG", str(relay.config))
    target = "rclone:" + relay.remote
    layout(
        base,
        tool_env,
        config={"backup": {"targets": [target], "keep": {"daily": 0, "weekly_months": 0, "monthly": "0"}}},
    )
    _, root = _bind(capsys, repo)
    old = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    object_path = relay.backing / "ledgers" / root.name / old["name"]
    object_path.unlink()
    latest = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    assert (object_path.parent / latest["name"]).is_file() and old["name"] not in latest["pruned"]
    assert _sql(root, "SELECT pruned_at FROM backups WHERE name = ?", (old["name"],)) == [(None,)]
    object_path.mkdir()
    assert call(capsys, 6, "backup", "create")["error"]["code"] == "backup_failed"
