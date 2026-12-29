# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Local end-to-end submissions and checkpoint recovery."""

import json
import os
from pathlib import Path
import shlex
import socket
import sqlite3
import subprocess
import sys
import time
import tomllib

import pytest

from rrun.cli import main
from rrun.client import Client, InProcessTransport
from support.launcher import run_launched
from support.sites import write_config, write_site


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def prepared(tmp_path, monkeypatch, tool_env, scheduler):
    import pwd

    monkeypatch.setenv("RRUN_STANDIN_USER", pwd.getpwuid(os.getuid()).pw_name)
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "config", "user.email", "example@example.invalid")
    git(repo, "config", "user.name", "Example")
    (repo / "rrun-project.toml").write_text(
        'schema=1\n[project]\nkey="proj"\nid="' + "a" * 32 + '"\n[defaults]\nsite="test"\n'
    )
    (repo / "run.sh").write_text("#!/bin/bash\nexit 0\n")
    (repo / "run.sh").chmod(0o755)
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n')
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "initial")
    root, scratch = tmp_path / "root", tmp_path / "scratch"
    scratch.mkdir()
    write_config(
        tool_env, aliases={"test": "local"}, values={"store": {"home": "local", "path": str(tmp_path / "store")}}
    )
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={"scheduler": {"driver": "slurm"}, "storage": {"root": str(root), "scratch": {"default": str(scratch)}}},
    )
    client = Client(tmp_path / "client", InProcessTransport(tmp_path / "store"), {"kind": "person", "user": "alice"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "proj"})["ok"]
    monkeypatch.chdir(repo)
    return repo, scheduler, tmp_path


def invoke(capsys, *args):
    code = main(["submit", *args, "--json"])
    captured = capsys.readouterr()
    return code, json.loads(captured.out)


def stored_record(base, run_id):
    """The bytes of run.json as the ledger's rows alone give them."""
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        db.row_factory = sqlite3.Row
        run = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        (spec,) = db.execute("SELECT spec_text FROM run_specs WHERE run_id=?", (run_id,)).fetchone()
        (name,) = db.execute(
            "SELECT directory_name FROM snapshots WHERE manifest_digest=?", (run["snapshot_digest"],)
        ).fetchone()
        repositories = db.execute(
            "SELECT layout_path, commit_id FROM run_repositories WHERE run_id=? ORDER BY layout_path", (run_id,)
        ).fetchall()
    spec = json.loads(spec)
    record = {key: run[key] for key in ("run_id", "label", "kind", "account", "registered_at")}
    record.update(
        schema=1,
        project="proj",
        site=run["site_key"],
        repositories=[
            {
                "role": "entry" if row["layout_path"] == "proj" else "with",
                "key": Path(row["layout_path"]).name,
                "commit": row["commit_id"],
                "path": row["layout_path"],
            }
            for row in repositories
        ],
        snapshot={
            "directory": run["run_root"] + "/proj/snapshots/" + name,
            "digest": run["snapshot_digest"],
        },
        replaces=spec.get("replaces"),
        pins=spec.get("pins", {}),
        spec=spec,
    )
    return (json.dumps(record, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode()


def test_single_job_submits_and_seals_inline(prepared, capsys):
    repo, scheduler, tmp_path = prepared
    code, result = invoke(capsys, "submit.toml")
    assert code == 0, result
    value = result["result"]
    assert len(value["jobs"]) == 1
    assert value["seal_job"] is None
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    run_dir = Path(value["run_directory"])
    launch = json.loads((run_dir / "launch.json").read_text())
    assert launch["inline_seal"] is True
    scheduler.wait("slurm", value["jobs"][0]["id"], "COMPLETED")
    assert list((run_dir / "state").glob("seal.*.json"))
    assert json.loads((run_dir / "launch-record.json").read_text())["run_id"] == value["run_id"]
    code, repeated = invoke(capsys, "--resume", value["run_id"])
    assert code == 0, repeated
    assert repeated["result"] == value
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_bind_cutover_routes_new_and_old_checkout_submissions(prepared, tool_env, monkeypatch):
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    default = base / "store"
    managed = base / "ledgers"
    write_config(tool_env, aliases={"test": "local"}, values={"store": {"path": str(default), "ledgers": str(managed)}})
    second = {"RRUN_TEST_HOST_ID": "second-workstation", "XDG_STATE_HOME": str(base / "second-state")}

    def run(*args, cwd=repo, env=None, code=0):
        result = run_launched("rrun", [*args, "--json"], env=env, cwd=cwd)
        assert result.returncode == code, result.stdout + result.stderr
        return json.loads(result.stdout)["error" if code else "result"]

    previous_commit = git(repo, "rev-parse", "HEAD")
    previous = run("submit", "submit.toml")
    binding = run("ledger", "init", "--name", "weekly")
    assert binding["earlier_default_runs"] == 1
    assert any("--ledger default" in line for line in binding["instructions"])
    assert any("every checkout and workstation" in line for line in binding["instructions"])
    identity = binding["ledger"]
    managed_path = managed / f"weekly-{identity['id']}"
    (repo / "rrun-project.toml").unlink()
    assert run("submit", "submit.toml", code=3)["code"] == "repository_unclean"
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "bind project ledger")
    assert run("--ledger", "default", "submit", "submit.toml", code=3)["code"] == "project_bound"
    current = run("submit", "submit.toml")
    assert Path(current["run_directory"]).is_relative_to(base / "root" / "_ledgers" / managed_path.name)
    assert run("--ledger", "default", "show", previous["run_id"])["run"]["run_id"] == previous["run_id"]
    assert run("--ledger", "default", "submit", "--resume", previous["run_id"])["run_id"] == previous["run_id"]

    # The second workstation learns the binding with a read-only command and no client state.
    memory = Path(second["XDG_STATE_HOME"]) / "rrun" / "bound" / ("a" * 32)
    assert not memory.exists()
    assert run("show", current["run_id"], env=second)["run"]["run_id"] == current["run_id"]
    assert tomllib.loads(memory.read_text()) == identity
    assert not (memory.parent.parent / "ledgers").exists()
    scheduler.wait("slurm", current["jobs"][0]["id"], "COMPLETED")
    run("wait", current["run_id"], "--deadline", "10s", "--poll", "0.1")
    run("fetch", current["run_id"], env=second)
    assert run("clean", current["run_id"])["runs"][0]["cleaned"]
    assert not Path(current["run_directory"]).exists()
    assert Path(previous["run_directory"]).exists()
    with sqlite3.connect(default / "store.sqlite3") as connection:
        assert connection.execute("SELECT run_id FROM runs").fetchall() == [(previous["run_id"],)]
    assert run("ledger", "ls")["items"][0]["run_count"] == 1

    older = base / "older-checkout"
    git(repo, "worktree", "add", "--detach", str(older), previous_commit)
    refusal = run("submit", "submit.toml", cwd=older, env=second, code=3)
    assert refusal["code"] == "project_bound"
    assert all(option in refusal["fix"] for option in ("--ledger weekly", "--ledger default", "ledger unbind"))
    assert run("--ledger", "default", "submit", "submit.toml", "--dry-run", cwd=older, env=second)["project"][
        "key"
    ] == ("proj")
    rerun = run("--ledger", "weekly", "submit", "submit.toml", cwd=older, env=second)
    with sqlite3.connect(managed_path / "store.sqlite3") as connection:
        assert connection.execute(
            "SELECT commit_id FROM snapshot_repositories WHERE manifest_digest = ?", (rerun["snapshot"]["digest"],)
        ).fetchall() == [(previous_commit,)]
    assert not git(older, "status", "--porcelain")

    run("ledger", "unbind")
    git(repo, "add", ".rrun/project.toml")
    git(repo, "commit", "-qm", "unbind project ledger")
    managed_path.rename(base / "retired")
    replacement = run("ledger", "create", "weekly")["ledger"]
    assert replacement["id"] != identity["id"]
    assert run("--ledger", "weekly", "submit", "submit.toml", cwd=older, env=second, code=3)["code"] == "ledger_missing"
    git(older, "checkout", "--detach", git(repo, "rev-parse", "HEAD"))
    assert run("submit", "submit.toml", cwd=older, env=second, code=3)["code"] == "project_bound"
    run("ledger", "unbind", cwd=older, env=second)
    assert not memory.exists()
    after_unbind = run("submit", "submit.toml", cwd=older, env=second)
    with sqlite3.connect(default / "store.sqlite3") as connection:
        assert {row[0] for row in connection.execute("SELECT run_id FROM runs")} == {
            previous["run_id"],
            after_unbind["run_id"],
        }


@pytest.mark.parametrize("project_missing", [True, False])
def test_stale_checkout_requires_project_registration_in_remembered_ledger(prepared, tool_env, capsys, project_missing):
    repo, _scheduler, base = prepared
    managed = base / "ledgers"
    write_config(
        tool_env, aliases={"test": "local"}, values={"store": {"path": str(base / "store"), "ledgers": str(managed)}}
    )
    assert main(["ledger", "init", "--name", "weekly", "--json"]) == 0
    identity = json.loads(capsys.readouterr().out)["result"]["ledger"]
    (repo / ".rrun/project.toml").unlink()
    database = managed / f"weekly-{identity['id']}" / "store.sqlite3"
    with sqlite3.connect(database) as connection:
        if project_missing:
            connection.execute("DELETE FROM projects")
        else:
            connection.execute("UPDATE projects SET key = 'other'")
    status, result = invoke(capsys, "--ledger", "weekly", "submit.toml")
    assert status == 3
    error = result["error"]
    assert error["code"] == "project_bound"
    assert ("does not hold this project" if project_missing else "registered this project under key") in error[
        "message"
    ]
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM runs").fetchone() == (0,)
        assert connection.execute("SELECT COUNT(*) FROM manifests").fetchone() == (0,)


def test_submit_refuses_binding_added_after_ledger_selection(prepared, monkeypatch, capsys):
    from rrun.mover import snapshot

    repo, _scheduler, base = prepared
    real_snapshot = snapshot.build_snapshot

    def bind_before_snapshot(*args, **kwargs):
        monkeypatch.setattr(snapshot, "build_snapshot", real_snapshot)
        bound = run_launched("rrun", ["ledger", "init", "--name", "weekly", "--json"], cwd=repo)
        assert bound.returncode == 0, bound.stdout + bound.stderr
        (repo / "rrun-project.toml").unlink()
        git(repo, "add", "-A")
        git(repo, "commit", "-qm", "bind while planning the submission")
        return real_snapshot(*args, **kwargs)

    monkeypatch.setattr(snapshot, "build_snapshot", bind_before_snapshot)
    status, result = invoke(capsys, "submit.toml")
    assert status == 3
    assert result["error"]["code"] == "snapshot_changed"
    assert "submission ledger was selected" in result["error"]["message"]
    with sqlite3.connect(base / "store" / "store.sqlite3") as connection:
        assert connection.execute("SELECT COUNT(*) FROM runs").fetchone() == (0,)
        assert connection.execute("SELECT COUNT(*) FROM manifests").fetchone() == (0,)


def test_payload_environment_does_not_depend_on_the_submitter(prepared, capsys, monkeypatch, tool_env):
    import pwd

    from rrun.endpoint import manifest

    repo, scheduler, _tmp_path = prepared
    account = pwd.getpwuid(os.getuid())
    for name in list(os.environ):
        if name.startswith(("SLURM_", "SLURMD_", "PBS_")):
            monkeypatch.delenv(name)
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    site.write_text(site.read_text() + '\n[env]\nLANG="C"\nPATH="$HOME/bin:/usr/bin:/bin"\n')
    (repo / "run.sh").write_text('#!/bin/bash\nenv -0 > "$DIR_RUN/output/env-$RUN_TASK_INDEX"\n')
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[env]\nLANG="C.UTF-8"\nNOTE="one\\nfor ${USER}"\n'
        '[[job]]\nname="map"\narray="3-4"\n'
    )
    git(repo, "add", "run.sh", "submit.toml")
    git(repo, "commit", "-qm", "print the environment")
    code, plan = invoke(capsys, "submit.toml", "--dry-run")
    assert code == 0, plan
    expected_env = {"LANG": "C.UTF-8", "PATH": "$HOME/bin:/usr/bin:/bin", "NOTE": "one\nfor ${USER}"}
    assert plan["result"]["spec"]["env"] == expected_env
    seen = []
    for variables in ({"FIRST_SUBMITTER": "1", "LANG": "de_DE.UTF-8"}, {"SECOND_SUBMITTER": "2", "LC_TIME": "C"}):
        with monkeypatch.context() as patch:
            for name, value in variables.items():
                patch.setenv(name, value)
            code, reply = invoke(capsys, "submit.toml")
        assert code == 0, reply
        result = reply["result"]
        scheduler.wait("slurm", result["seal_job"]["id"], "COMPLETED")
        run_dir = Path(result["run_directory"])
        assert json.loads((run_dir / "launch.json").read_text())["env"] == expected_env
        sealed = manifest.decode_manifest(
            (run_dir / "state" / json.loads((run_dir / "state/seal.1.json").read_text())["manifest_file"]).read_bytes()
        )
        for index in ("3", "4"):
            entries = (run_dir / "output" / ("env-" + index)).read_text().split("\0")
            actual = dict(entry.split("=", 1) for entry in entries if entry)
            # Bash sets these itself, and macOS adds the last to every process.
            for name in ("PWD", "SHLVL", "_", "OLDPWD", "__CF_USER_TEXT_ENCODING"):
                actual.pop(name, None)
            (record,) = (run_dir / "logs").glob("map.*." + index + ".r0.env")
            lines = record.read_text(encoding="ascii").splitlines()
            assert {name: json.loads(value) for name, value in (line.split("=", 1) for line in lines)} == actual
            assert "logs/" + record.name in {entry["path"] for entry in sealed}
            assert actual["RUN_TASK_INDEX"] == index and actual["SLURM_ARRAY_TASK_ID"] == index
            assert actual["NOTE"] == "one\nfor " + account.pw_name and actual["LANG"] == "C.UTF-8"
            assert actual["HOME"] == account.pw_dir and actual["PATH"] == account.pw_dir + "/bin:/usr/bin:/bin"
            seen.append(sorted(name for name in actual if not name.startswith("SLURM")))
    own = "DIR_RUN DIR_SNAPSHOT DIR_OUTPUT DIR_SCRATCH TMPDIR DIR_CACHE DIR_CHECKPOINT DIR_RESUME_CHECKPOINT"
    own += " RUN_ID RUN_JOB RUN_TASK_INDEX RUN_CPUS HOME USER LOGNAME SHELL PATH LANG NOTE"
    assert seen == [sorted(own.split())] * 4


def test_two_jobs_one_array_submits_one_seal(prepared, capsys):
    repo, scheduler, tmp_path = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "jobs")
    code, result = invoke(capsys, "submit.toml")
    assert code == 0, result
    value = result["result"]
    assert len(value["jobs"]) == 2
    assert value["seal_job"]["name"] == "seal"
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 3
    scheduler.wait("slurm", value["seal_job"]["id"], "COMPLETED")
    assert list((Path(value["run_directory"]) / "state").glob("seal.*.json"))


def test_failed_array_cancels_afterok_join_and_runs_seal(prepared, capsys):
    repo, scheduler, _ = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n'
        '[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="join"\nafter={map="ok"}\n'
    )
    (repo / "run.sh").write_text('#!/bin/bash\n[[ "$RUN_TASK_INDEX" != 1 ]]\n')
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "fail one predecessor task")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    submitted = reply["result"]
    assert main(["wait", submitted["run_id"], "--deadline", "10s", "--poll", "0.1", "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "wait_failed"
    scheduler.wait("slurm", submitted["jobs"][1]["id"], "CANCELLED")
    scheduler.wait("slurm", submitted["seal_job"]["id"], "COMPLETED")
    assert (Path(submitted["run_directory"]) / "state/seal.1.json").exists()


@pytest.mark.parametrize("accounting", [True, False])
def test_partial_submission_keeps_accepted_job_for_cancel_and_abandon(prepared, capsys, monkeypatch, accounting):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    monkeypatch.setenv("RRUN_STANDIN_CPU_LIMIT", "4")
    scheduler.accounting(accounting)
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n'
        '[[job]]\nname="first"\n[[job]]\nname="second"\nresources={cpus=9}\n[[job]]\nname="third"\n'
    )
    (repo / "run.sh").write_text("#!/bin/bash\nexec sleep 60\n")
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "reject the second job")
    code, reply = invoke(capsys, "submit.toml")
    assert code == (1 if accounting else 5), reply
    assert reply["error"]["code"] == ("submit_rejected" if accounting else "submit_unknown")
    run_id = reply["result"]["run_id"]
    assert reply["result"]["job"] == "second"
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as db:
        first = db.execute("SELECT scheduler_job_id FROM jobs WHERE job_name='first'").fetchone()[0]
    assert first == "1"
    assert main(["abandon", run_id, "--reason", "partial submission", "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "abandon_jobs_active"
    scheduler.accounting(True)
    assert main(["cancel", run_id, "--reason", "partial submission", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["cancelled"][0]["outcome"] == "cancelled"
    scheduler.wait("slurm", first, "CANCELLED")

    if not accounting:
        code, reply = invoke(capsys, "--resume", run_id)
        assert code == 1, reply
        assert reply["error"]["code"] == "submit_rejected"
    assert "CPUs per task exceed the site limit of 4" in reply["error"]["message"]
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as db:
        assert db.execute("SELECT job_name, outcome, scheduler_job_id FROM jobs ORDER BY ordinal").fetchall() == [
            ("first", "cancelled", first),
            ("second", "cancelled", None),
            ("third", "cancelled", None),
            ("seal", "cancelled", None),
        ]
    assert main(["abandon", run_id, "--reason", "scheduler refused the plan", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["abandoned"]
    assert {row["id"] for row in scheduler.rows("slurm")} == {int(first)}


@pytest.mark.parametrize(
    "checkpoint",
    [
        "submit.registered",
        "submit.rundir",
        "submit.intent",
        "ep.token_claimed",
        "ep.scheduler_returned",
        "submit.job_ids",
    ],
)
def test_checkpoint_resume_never_duplicates(prepared, checkpoint):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "jobs")
    interrupted = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=" + checkpoint}, cwd=repo
    )
    assert interrupted.returncode == 86, (interrupted.stdout, interrupted.stderr)
    # Two payload jobs and the seal job are planned; no case may ever exceed three.
    counts = [len({row["id"] for row in scheduler.rows("slurm")})]
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 0, (resumed.stdout, resumed.stderr)
    result = json.loads(resumed.stdout)["result"]
    assert len(result["jobs"]) == 2 and result["seal_job"] is not None
    # Whether it was written before the interruption or after it, the record is what the ledger's rows give.
    assert (Path(result["run_directory"]) / "run.json").read_bytes() == stored_record(tmp_path, result["run_id"])
    counts.append(len({row["id"] for row in scheduler.rows("slurm")}))
    again = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert again.returncode == 0, (again.stdout, again.stderr)
    assert json.loads(again.stdout)["result"]["jobs"] == result["jobs"]
    counts.append(len({row["id"] for row in scheduler.rows("slurm")}))
    assert counts[0] <= 3 and counts[1:] == [3, 3]


@pytest.mark.parametrize("automatic", [False, True], ids=["project-detached", "default-resume"])
def test_waiter_keeps_the_submission_ledger(prepared, tool_env, monkeypatch, capsys, automatic):
    from rrun.commands import wait
    from rrun.store import Store
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    store_path = tmp_path / "store"
    if automatic:
        site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
        site.write_text(site.read_text() + "\n[capabilities]\nterminal_record_seconds = 3\n")
        interrupted = run_launched(
            "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.registered"}, cwd=repo
        )
        assert interrupted.returncode == 86, (interrupted.stdout, interrupted.stderr)

    managed = tmp_path / "ledgers"
    new_path = managed / "staging"
    with Store(new_path) as store:
        store_id = store.store_id
    new_path = new_path.rename(managed / ("weekly-" + store_id))
    (repo / "rrun-project.toml").unlink()
    project_file = repo / ".rrun/project.toml"
    project_file.parent.mkdir()
    project_file.write_text(
        f'schema=2\n[project]\nkey="proj"\nid="{"a" * 32}"\n[defaults]\nsite="test"\n'
        f'[ledger]\nname="weekly"\nid="{store_id}"\n'
    )
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "bind the checkout")
    write_config(
        tool_env, aliases={"test": "local"}, values={"store": {"path": str(store_path), "ledgers": str(managed)}}
    )

    children = []

    def launch_waiter(argv, *args, **kwargs):
        child = subprocess.Popen(argv, *args, **kwargs, cwd=repo if automatic else tmp_path)
        children.append(child)
        return child

    monkeypatch.setattr(wait, "Popen", launch_waiter)
    try:
        if automatic:
            assert main(["--ledger", "default", "submit", "--resume", "@last", "--json"]) == 0
            result = json.loads(capsys.readouterr().out)["result"]
            watch_id = result["watch_id"]
            expected_name, expected_store = "default", store_path
        else:
            assert main(["project", "init", "--json"]) == 0
            capsys.readouterr()
            code, submitted = invoke(capsys, "submit.toml")
            assert code == 0, submitted
            result = submitted["result"]
            request = [result["run_id"], "--poll", "0.2", "--deadline", "15s", "--detach", "--json"]
            assert main(["wait", *request]) == 0
            watch_id = json.loads(capsys.readouterr().out)["result"]["watch_id"]
            expected_name, expected_store = "weekly", new_path
        scheduler.wait("slurm", result["jobs"][0]["id"], "COMPLETED")
        end = time.monotonic() + 20
        while True:
            assert main(["watch", "show", watch_id, "--json"]) == 0
            record = json.loads(capsys.readouterr().out)["result"]
            if record["verdict"] is not None or time.monotonic() >= end:
                break
            time.sleep(0.1)
        assert record["verdict"] == "done", record
        assert record["ledger"] == expected_name
        assert record["request"]["store"] == {"home": "local", "path": str(expected_store)}
        assert record["request"]["items"] == [result["run_id"]]
        assert "route" not in record
        assert main(["watch", "stop", watch_id, "--json"]) == 0
        assert json.loads(capsys.readouterr().out)["result"] == {k: v for k, v in record.items() if k != "ledger"}
        if automatic:
            assert main(["submit", "--resume", result["run_id"], "--ledger", "default", "--json"]) == 0
            repeated = json.loads(capsys.readouterr().out)["result"]
            assert repeated["wait_command"] == result["wait_command"]
        else:
            monkeypatch.chdir(tmp_path)
        command, *args = shlex.split(result["wait_command"])
        assert command == "rrun"
        assert main([*args, "--poll", "0.2", "--deadline", "15s", "--json"]) == 0
        assert json.loads(capsys.readouterr().out)["result"]["verdict"] == "done"
        assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=5)


def test_lost_reply_resume_records_existing_jobs(prepared, capsys, monkeypatch):
    from rrun.common.output import ToolError
    from rrun.drivers.slurm import SlurmDriver

    repo, scheduler, tmp_path = prepared
    original = SlurmDriver.submit

    def cut_reply(self, session, *, request):
        original(self, session, request=request)
        raise ToolError("scheduler_down", "submit reply was lost", exit_class="unreachable")

    monkeypatch.setattr(SlurmDriver, "submit", cut_reply)
    code, failed = invoke(capsys, "submit.toml")
    assert code != 0, failed
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    monkeypatch.setattr(SlurmDriver, "submit", original)
    code, recovered = invoke(capsys, "--resume", "@last")
    assert code == 0, recovered
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    assert recovered["result"]["jobs"][0]["id"] == "1"


def test_resume_from_refuses_cleaned_source(prepared, capsys):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    code, source = invoke(capsys, "submit.toml")
    assert code == 0, source
    source_id = source["result"]["run_id"]
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as connection:
        connection.execute("UPDATE runs SET site_data_state = 'cleaned' WHERE run_id = ?", (source_id,))
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\nresume_from="' + source_id + '"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resume source")
    code, failed = invoke(capsys, "submit.toml")
    assert code == 3, failed
    assert failed["error"]["code"] == "checkpoint_unavailable"
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_claimed_token_started_without_job_is_unknown(prepared):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=ep.token_claimed"}, cwd=repo
    )
    assert stopped.returncode == 86
    marker = next((tmp_path / "root").glob("proj/runs/*/state")) / "submit.main.started"
    marker.write_text("started\n")
    scheduler.accounting(False)
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 5, (resumed.stdout, resumed.stderr)
    result = json.loads(resumed.stdout)
    assert result["error"]["code"] == "submit_unknown"
    assert result["result"]["job"] == "main"
    assert not scheduler.rows("slurm")


def test_resume_from_freezes_source_checkpoint(prepared, capsys):
    repo, scheduler, tmp_path = prepared
    code, source = invoke(capsys, "submit.toml")
    assert code == 0, source
    source_id = source["result"]["run_id"]
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\nresume_from="' + source_id + '"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resume source")
    code, successor = invoke(capsys, "submit.toml")
    assert code == 0, successor
    launch = json.loads((Path(successor["result"]["run_directory"]) / "launch.json").read_text())
    assert launch["dir_resume_checkpoint"] == str(Path(source["result"]["run_directory"]) / "checkpoint")
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 2


def test_registered_resume_rebuilds_frozen_commit_after_head_moves(prepared, tool_env):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    original = site.read_text()
    site.write_text(original + '\n[env]\nMARK="registered"\n')
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.registered"}, cwd=repo
    )
    assert stopped.returncode == 86
    (repo / "run.sh").write_text("#!/bin/bash\nexit 42\n")
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "later commit")
    site.write_text(original + '\n[env]\nMARK="edited"\n')
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 0, (resumed.stdout, resumed.stderr)
    result = json.loads(resumed.stdout)["result"]
    scheduler.wait("slurm", result["jobs"][0]["id"], "COMPLETED")
    assert json.loads((Path(result["run_directory"]) / "launch.json").read_text())["env"] == {"MARK": "registered"}
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


@pytest.mark.parametrize("stop", [None, "submit.registered"], ids=["uninterrupted", "resumed"])
def test_a_reverted_change_reuses_the_first_snapshot(prepared, stop):
    repo, scheduler, tmp_path = prepared

    def submit(*args, env=None, code=0):
        result = run_launched("rrun", ["submit", *args, "--json"], env=env, cwd=repo)
        assert result.returncode == code, result.stdout + result.stderr
        return None if code else json.loads(result.stdout)["result"]

    first = submit("submit.toml")
    (repo / "run.sh").write_text("#!/bin/bash\nexit 1\n")
    git(repo, "commit", "-qam", "change the payload")
    changed = submit("submit.toml")
    assert changed["snapshot"]["directory_name"] != first["snapshot"]["directory_name"]
    git(repo, "revert", "--no-edit", "HEAD")
    if stop:
        submit("submit.toml", env={"RRUN_TEST": "checkpoint=" + stop}, code=86)
        third = submit("--resume", "@last")
    else:
        third = submit("submit.toml")
    assert third["run_id"] not in (first["run_id"], changed["run_id"])
    assert third["snapshot"] == {**first["snapshot"], "reused": True}
    launch = json.loads((Path(third["run_directory"]) / "launch.json").read_text())
    assert Path(launch["dir_snapshot"]).parent.name == first["snapshot"]["directory_name"]
    scheduler.wait("slurm", third["jobs"][0]["id"], "COMPLETED")
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as connection:
        assert connection.execute(
            "SELECT commit_id FROM run_repositories WHERE run_id = ?", (third["run_id"],)
        ).fetchall() == [(git(repo, "rev-parse", "HEAD"),)]


def test_torque_array_dependencies_and_seal(prepared, capsys, tool_env):
    repo, scheduler, tmp_path = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "torque"},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "jobs")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["id"] == "1[].server"
    scheduler.wait("torque", result["seal_job"]["id"], "COMPLETED")
    assert len({row["id"] for row in scheduler.rows("torque")}) == 3


def test_resume_refuses_changed_driver_after_run_directory(prepared, tool_env):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.rundir"}, cwd=repo
    )
    assert stopped.returncode == 86
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "torque"},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 3, (resumed.stdout, resumed.stderr)
    assert json.loads(resumed.stdout)["error"]["code"] == "submit_driver_changed"
    assert not scheduler.rows("slurm") and not scheduler.rows("torque")


@pytest.mark.parametrize(
    ("driver", "overrides", "term_wait"),
    [
        ("slurm", {"CPUs/Task": "3", "NumCPUs": "3", "MinMemoryNode": "3G", "TimeLimit": "02:30:00"}, 25),
        (
            "torque",
            {"Resource_List.nodes": "1:ppn=3", "Resource_List.mem": "3gb", "Resource_List.walltime": "02:30:00"},
            1,
        ),
    ],
)
def test_scheduler_allocation_is_frozen_beside_request(
    prepared, capsys, tool_env, monkeypatch, driver, overrides, term_wait
):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": driver},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    monkeypatch.setenv("RRUN_STANDIN_ACCEPTED_JSON", json.dumps(overrides))
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\nmemory="1G"\nwalltime="01:00:00"\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resources")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["allocation"] == {"cpus": 3, "memory": 3072, "walltime": 9000}
    launch = json.loads((Path(result["run_directory"]) / "launch.json").read_text())
    assert launch["term_wait_seconds"] == term_wait
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as conn:
        rows = conn.execute(
            "SELECT canonical_key, requested_value, accepted_value FROM job_resources "
            "WHERE run_id = ? ORDER BY canonical_key",
            (result["run_id"],),
        ).fetchall()
    assert rows == [("cpus", "2", "3"), ("memory", "1024", "3072"), ("walltime", "3600", "9000")]
    status = main(["job", result["run_id"], "--json"])
    observed = json.loads(capsys.readouterr().out)
    assert status == 0, observed
    visible = {
        entry["canonical_key"]: (entry["requested_value"], entry["accepted_value"])
        for entry in observed["result"]["jobs"][0]["resources"]
    }
    assert visible == {"cpus": ("2", "3"), "memory": ("1024", "3072"), "walltime": ("3600", "9000")}
    code, repeated = invoke(capsys, "--resume", result["run_id"])
    assert code == 0 and repeated["result"] == result
    assert len({row["id"] for row in scheduler.rows(driver)}) == 1


def test_allocation_missing_is_null_in_store_and_result(prepared, capsys, monkeypatch):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    monkeypatch.setenv(
        "RRUN_STANDIN_ACCEPTED_JSON", json.dumps({"CPUs/Task": None, "NumCPUs": None, "MinMemoryNode": None})
    )
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\nmemory="1G"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resources")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["allocation"] == {"cpus": None, "memory": None}
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as conn:
        rows = conn.execute(
            "SELECT requested_value, accepted_value FROM job_resources WHERE run_id = ? ORDER BY canonical_key",
            (result["run_id"],),
        ).fetchall()
    assert rows == [("2", None), ("1024", None)]
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_direct_launch_freezes_eighty_second_term_wait(prepared, capsys, tool_env, monkeypatch):
    from rrun.drivers.direct import DirectDriver

    repo, scheduler, tmp_path = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "direct"},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    monkeypatch.setattr(
        DirectDriver,
        "submit",
        lambda self, session, *, request: {
            "status": "submitted",
            "ids": {"main": "direct-0123456789ab"},
            "allocations": {"main": {}},
        },
    )
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    launch = json.loads((Path(reply["result"]["run_directory"]) / "launch.json").read_text())
    assert launch["term_wait_seconds"] == 80


def test_failed_scheduler_allocation_read_records_null_without_resubmitting(prepared, capsys, monkeypatch):
    from rrun.endpoint import submit

    repo, scheduler, tmp_path = prepared
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resources")
    original = submit._run
    monkeypatch.setattr(
        submit,
        "_run",
        lambda argv, **lock: (1, "", "query failed") if argv[0] == "scontrol" else original(argv, **lock),
    )
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["allocation"] == {"cpus": None}
    code, repeated = invoke(capsys, "--resume", result["run_id"])
    assert code == 0 and repeated["result"] == result
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def _storage_site(tool_env, base, storage=None, capabilities=None):
    """Rewrite the fixture's site with more storage settings."""
    tables = {"root": str(base / "root"), "scratch": {"default": str(base / "scratch")}, **(storage or {})}
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={"scheduler": {"driver": "slurm"}, "storage": tables, "capabilities": capabilities or {}},
    )


def test_scratch_settings_from_the_project_and_the_spec(prepared, capsys, tool_env):
    repo, _, base = prepared
    scratch = {name: str(base / name) for name in ("default", "fast")}
    storage = {
        "scratch": scratch,
        "cache": {"big": str(base / "big"), "small": str(base / "small")},
        "needs_min_free": ["fast", "node"],
    }
    _storage_site(tool_env, base, storage, {"node_scratch": str(base / "node")})
    project = repo / "rrun-project.toml"
    project.write_text(project.read_text() + 'scratch="fast"\ncache="big"\nmin_free="2G"\n')

    def planned(spec="", *flags):
        (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n' + spec)
        git(repo, "add", ".")
        git(repo, "commit", "-qm", "spec", "--allow-empty")
        return invoke(capsys, "submit.toml", "--dry-run", *flags)

    def settings(reply):
        assert reply[0] == 0, reply
        return tuple(reply[1]["result"]["spec"][name] for name in ("scratch", "cache", "min_free"))

    assert settings(planned()) == ("fast", "big", 2 * 1024**3)
    assert settings(planned('scratch="default"\ncache="small"\nmin_free="0"\n')) == ("default", "small", 0)
    assert settings(planned("", "--scratch", "node", "--cache", "small", "--min-free", "3")) == (
        "node",
        "small",
        3 * 1024**2,
    )
    for flags, detail in (
        (("--min-free", "0"), "needs a positive min_free"),
        (("--scratch", "other"), "not in site storage.scratch"),
        (("--cache", "other"), "not in site storage.cache"),
    ):
        code, reply = planned("", *flags)
        assert code != 0 and detail in reply["error"]["message"], reply
    assert planned("", "--scratch", "default", "--min-free", "0")[0] == 0
    _storage_site(tool_env, base, storage)
    code, reply = planned("", "--scratch", "node")
    assert code != 0 and "capabilities.node_scratch" in reply["error"]["message"], reply


def test_floor_stops_the_payload_until_there_is_room(prepared, capsys, tool_env):
    repo, scheduler, base = prepared
    quota = base / "quota"
    quota.write_text("0\n")
    command = [sys.executable, "-c", "import sys; print(open(sys.argv[1]).read().strip())", str(quota)]
    _storage_site(tool_env, base, capabilities={"quota_free_command": command})
    code, reply = invoke(capsys, "submit.toml", "--min-free", "1K")
    assert code == 0, reply
    run = reply["result"]["run_id"]
    scheduler.wait("slurm", reply["result"]["jobs"][0]["id"], "FAILED")

    def rrun(*args):
        status = main([*args, "--json"])
        output = capsys.readouterr().out
        assert status == 0, output
        return json.loads(output)["result"]

    assert "no_space: " in rrun("logs", run)["text"]
    rrun("reconcile", "--site", "test")
    quota.write_text("unlimited\n")
    rrun("resubmit", run, "--failed")
    assert rrun("wait", run, "--poll", "0.5", "--deadline", "45s")["verdict"] == "done"


def test_resume_launches_a_run_staged_with_the_bare_place(prepared, capsys):
    from argparse import Namespace
    import pwd

    from rrun.commands.admin import build_client
    from rrun.endpoint.layout import run_path
    from rrun.sites.config import load_ledger_config

    repo, scheduler, base = prepared
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.registered"}, cwd=repo
    )
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        ((run,),) = db.execute("SELECT run_id FROM runs").fetchall()
    # What 0.2.0 recorded when it staged a run: each configured place as it is, without the project's folder.
    fields = {
        "run_id": run,
        "account": pwd.getpwuid(os.getuid()).pw_name,
        "host_seen": socket.gethostname(),
        "run_root": str(base / "root"),
        "run_directory": run_path(str(base / "root"), *run.split("/")),
        "scratch_place": "default",
        "storage_places": {"default": str(base / "scratch")},
        "checkpoint_run_id": None,
    }
    assert build_client(Namespace(actor=None), load_ledger_config()).write("run.staged", fields)["ok"]
    code, reply = invoke(capsys, "--resume", "@last")
    assert code == 0, reply
    scratch = json.loads((Path(reply["result"]["run_directory"]) / "launch.json").read_text())["scratch"]
    assert (scratch["kind"], scratch["place"], scratch["parent"]) == ("place", *[str(base / "scratch")] * 2)
    scheduler.wait("slurm", reply["result"]["jobs"][0]["id"], "COMPLETED")
