# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Release acceptance across two workstations and the loss of the store home."""

import json
import os
from pathlib import Path
import pwd
import re
import shlex
import shutil
import socket
import sys

from gate.test_r2_loop import shape, site
from submit.test_integration import git
from support import launcher
from support.sites import tool_env, write_config, write_site


def workstation(root):
    env = tool_env(root)
    env.update(
        RRUN_TEST_HOST_ID=root.name,
        XDG_CACHE_HOME=str(root / "cache"),
        XDG_DATA_HOME=str(root / "data"),
    )
    return env


def stand_in_ssh(scheduler, machines):
    ssh = scheduler.bin / "ssh"
    serve = shlex.join([sys.executable, launcher.__file__, "rrun", "serve"])
    ssh.write_text(
        "#!/bin/bash\n"
        'host="${@: -2:1}"\n'
        'case "$host" in ledger-original|ledger-replacement) ;; *) exit 1 ;; esac\n'
        f'machine={shlex.quote(str(machines))}/"$host"\n'
        '[[ -d "$machine" && "${!#}" == "exec rrun serve" ]] || exit 1\n'
        'cd "$machine" || exit 1\n'
        'export HOME="$machine/home" XDG_CONFIG_HOME="$machine/xdg-config" XDG_STATE_HOME="$machine/xdg-state"\n'
        'export XDG_CACHE_HOME="$machine/cache" XDG_DATA_HOME="$machine/data" RRUN_TEST_HOST_ID="$host"\n'
        f"exec {serve}\n",
        encoding="utf-8",
    )
    ssh.chmod(0o755)


def point_at_store(env, alias):
    write_config(env, aliases={"test": "local", "ledger": alias}, values={"store": {"home": "ledger"}})


def call(env, cwd, *args, as_json=True):
    command = [*args, "--json"] if as_json else args
    proc = launcher.run_launched("rrun", command, env=env, cwd=cwd)
    assert proc.returncode == 0, f"{args!r} exited {proc.returncode}\n{proc.stdout}{proc.stderr}"
    if not as_json:
        return proc.stdout
    return json.loads(proc.stdout)["result"]


def test_two_workstations_recover_after_home_loss(tmp_path, scheduler, monkeypatch):
    monkeypatch.setenv("RRUN_STANDIN_USER", pwd.getpwuid(os.getuid()).pw_name)
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    stand_in_ssh(scheduler, tmp_path)

    original = tmp_path / "ledger-original"
    colleague = tmp_path / "colleague"
    home_env, colleague_env = workstation(original), workstation(colleague)
    site_root = tmp_path / "scheduler-files"
    (site_root / "scratch").mkdir(parents=True)
    # The backup directory is the stand-in for a separate disk, outside the home that will be removed.
    backup_disk = tmp_path / "backup-disk"
    backup_disk.mkdir()
    target = "dir:" + str(backup_disk)
    backups = {"targets": [target], "off_disk": [target]}
    write_config(
        home_env,
        aliases={"test": "local"},
        values={"store": {"home": "local", "path": str(original / "store")}, "backup": backups},
    )
    point_at_store(colleague_env, original.name)
    write_site(
        colleague_env,
        "ledger",
        login_shell=False,
        tables={"scheduler": {"driver": "direct"}, "storage": {"root": str(colleague / "unused-site-root")}},
    )
    for env in (home_env, colleague_env):
        site(env, site_root, "slurm")

    project = original / "project"
    project.mkdir()
    git(project, "init", "-q")
    git(project, "config", "user.email", "example@example.invalid")
    git(project, "config", "user.name", "Example")
    call(home_env, project, "project", "init", "--key", "example-project", "--site", "test")
    git(project, "add", ".rrun/project.toml")
    (project / "run.sh").touch(mode=0o755)
    shape(project)
    colleague_project = colleague / "project"
    git(colleague, "clone", "--quiet", "--no-local", str(project), str(colleague_project))

    runs = [call(home_env, project, "submit", "submit.toml")["run_id"] for _ in range(2)]
    assert len(set(runs)) == 2
    run = runs[0]
    waited = call(colleague_env, colleague_project, "wait", *runs, "--poll", "0.5", "--deadline", "45s")
    assert waited["verdict"] == "done"
    assert {item["id"]: item["verdict"] for item in waited["items"]} == dict.fromkeys(runs, "done")

    shown = call(colleague_env, colleague_project, "show", run)
    assert shown["run"]["run_id"] == run
    assert shown["headline"] == "succeeded"
    facts = shown["facts"]
    assert (facts["launch"], facts["jobs"], facts["site_data"]) == ("submitted", "succeeded", "present")
    assert facts["outputs"]["state"] == "sealed" and facts["outputs"]["expectations"] == "met"
    assert facts["retrieval"]["state"] == "none"
    jobs = call(colleague_env, colleague_project, "show", run, "--jobs")["items"]
    assert {row["job_name"] for row in jobs if row["record_type"] == "job"} == {"map", "combine", "seal"}
    assert {(row["task_index"], row["outcome"]) for row in jobs if row["record_type"] == "task"} == {
        (0, "succeeded"),
        (1, "succeeded"),
    }
    explanation = call(colleague_env, colleague_project, "show", run, as_json=False)
    assert re.search(r"Headline:\s+succeeded\b", explanation)
    assert re.search(r"Jobs:\s+3\b", explanation)
    assert "sealed" in explanation and re.search(r"\bmet\b", explanation)

    fetched = call(colleague_env, colleague_project, "fetch", run)
    destination = Path(fetched["destination"])
    expected_files = {"output/map-0": "map", "output/map-1": "map", "output/result": "joined"}
    assert {path: (destination / path).read_text() for path in expected_files} == expected_files
    reopened = call(colleague_env, colleague_project, "show", run)
    assert reopened["facts"]["retrieval"] == {"state": "complete", "seal_digest": facts["outputs"]["digest"]}
    assert reopened["retrieval_location"] == {"host_id": colleague.name, "path": str(destination)}
    manifest = call(colleague_env, colleague_project, "show", run, "--manifest")
    assert expected_files.keys() <= {entry["path"] for entry in manifest["items"]}

    (backup,) = call(home_env, project, "backup", "create")["targets"]
    assert (backup_disk / backup["name"]).is_file()
    reason = "Keep the verified run for replication"
    pinned = call(colleague_env, colleague_project, "pin", run, "--reason", reason)
    assert pinned["pinned"]
    before_loss = {item: call(colleague_env, colleague_project, "show", item) for item in runs}
    assert before_loss[run]["pin"]["reason"] == reason

    # Lose the original store, configuration, checkout and client journal together.
    shutil.rmtree(original)
    replacement = tmp_path / "ledger-replacement"
    replacement_env = workstation(replacement)
    write_config(
        replacement_env,
        values={"store": {"home": "local", "path": str(replacement / "store")}, "backup": backups},
    )
    restored = call(replacement_env, replacement, "restore")
    assert restored["backup"] == backup["name"]
    assert restored["target"] == target
    assert restored["restored_commit_seq"] == backup["commit_seq"]
    assert restored["pre_restore"] is None

    point_at_store(colleague_env, replacement.name)
    assert call(colleague_env, colleague_project, "show", run)["pin"] is None
    replay = call(colleague_env, colleague_project, "repair", "replay")
    assert replay["window_open"] and replay["history_available"] is False
    (applied,) = replay["applied"]
    assert applied["commit_seq"] == backup["commit_seq"] + 1
    assert applied["reply"]["result"] == pinned
    assert not (replay["held"] or replay["refused"] or replay["missing_manifests"])
    closed = call(
        colleague_env, colleague_project, "repair", "replay", "--close", "--reason", "Surviving journal replayed"
    )
    assert closed["never_replayed"] == []

    listed = call(colleague_env, colleague_project, "ls", "--all")
    assert {item["run_id"] for item in listed["items"]} == set(runs)
    for item in runs:
        assert call(colleague_env, colleague_project, "show", item) == before_loss[item]
    assert call(colleague_env, colleague_project, "show", run, "--manifest") == manifest
    assert not original.exists()
