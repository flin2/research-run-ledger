# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Choosing a project's ledger, changing the choice, and telling sessions apart."""

import json
import os
from pathlib import Path
import pwd
import shlex
import sqlite3
import sys
import tomllib

import pytest

from rrun.common.config import config_dir
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import write_config, write_site


def rrun(cwd, *args, env=None, code=0):
    result = run_launched("rrun", [*args, "--json"], env=env, cwd=cwd)
    assert result.returncode == code, result.stdout + result.stderr
    value = json.loads(result.stdout)
    return value["error" if code else "result"]


def interrupted(cwd, stop, *args):
    result = run_launched("rrun", args, env={"RRUN_TEST": f"checkpoint={stop}"}, cwd=cwd)
    assert result.returncode == 86, result.stdout + result.stderr


def commit(repo):
    # Projects nested in this one stay out of its history.
    git(repo, "add", "-u")
    git(repo, "add", ".rrun/project.toml")
    git(repo, "commit", "-qm", "record the ledger choice")


def new_repo(path):
    path.mkdir()
    git(path, "init", "-q")
    git(path, "config", "user.email", "example@example.invalid")
    git(path, "config", "user.name", "Example")
    (path / "run.sh").write_text("#!/bin/bash\nexit 0\n")
    (path / "run.sh").chmod(0o755)
    (path / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n')
    git(path, "add", ".")
    git(path, "commit", "-qm", "initial")
    return path


def binding(project):
    return tomllib.loads((project / ".rrun/project.toml").read_text()).get("ledger")


def configure(tool_env, base, **store):
    values = {"path": str(base / "store"), "ledgers": str(base / "ledgers"), **store}
    write_config(tool_env, aliases={"test": "local"}, values={"store": values})


@pytest.fixture
def workstation(prepared, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    configure(tool_env, base)
    return repo, scheduler, base


def bind(repo, *args):
    """Give the prepared 0.2.0 project its first choice and commit the current project file."""
    ledger = rrun(repo, "ledger", "init", *args)["ledger"]
    (repo / "rrun-project.toml").unlink()
    commit(repo)
    return ledger


@pytest.mark.parametrize("command", ["project", "ledger"])
@pytest.mark.parametrize("choice", ["own", "join", "default"])
def test_each_choice_needs_no_flag_afterwards(workstation, command, choice):
    repo, _, base = workstation
    bind(repo, "--name", "weekly")
    child = new_repo(base / "child")
    create = ["project", "init", "--key", "child", "--site", "test"]
    if command == "project":
        flags = {"own": ["--own-ledger"], "join": ["--join", "../repo"], "default": ["--default-ledger"]}
        chosen = rrun(child, *create, *flags[choice])
    else:
        rrun(child, *create, *(["--own-ledger"] if choice == "default" else []))
        flags = {"own": [], "join": ["--join", "../repo"], "default": ["--default"]}
        chosen = rrun(child, "ledger", "init", *flags[choice])
    name = {"own": "child", "join": "weekly", "default": "default"}[choice]
    assert chosen["ledger"]["name"] == name
    assert binding(child) == ({"name": "default"} if choice == "default" else chosen["ledger"])

    run = rrun(child, "submit", "submit.toml")
    assert Path(run["run_directory"]).is_relative_to(base / "root" / "_ledgers") == (choice != "default")
    assert rrun(child, "config", "show")["ledger"]["name"] == name
    assert rrun(child, "show", run["run_id"])["run"]["run_id"] == run["run_id"]


def test_a_project_moves_to_its_parents_ledger_and_back_by_the_printed_lines(workstation):
    repo, _, _ = workstation
    parent = bind(repo, "--name", "weekly")
    child = new_repo(repo / "child")
    own = rrun(child, "project", "init", "--key", "child", "--site", "test", "--own-ledger")
    assert own["earlier_runs_selector"] is None and own["return_command"] is None
    # Making the same choice again is refused as before, not turned into a second ledger.
    assert rrun(child, "ledger", "init", code=3)["code"] == "project_bound"
    first = rrun(child, "submit", "submit.toml")["run_id"]

    moved = rrun(child, "ledger", "init", "--join", "..")
    own_name = f"child-{own['ledger']['id']}"
    assert moved["ledger"] == parent
    assert moved["earlier_runs_selector"] == f"--ledger {own_name}"
    assert moved["return_command"] == f"rrun ledger init --join {own_name}"
    for line in (moved["earlier_runs_selector"], moved["return_command"]):
        assert any(line in text for text in moved["instructions"])
    assert rrun(child, "show", first, code=2)["code"] == "run_not_found"
    assert rrun(child, *shlex.split(moved["earlier_runs_selector"]), "show", first)["run"]["run_id"] == first
    second = rrun(child, "submit", "submit.toml")["run_id"]

    back = rrun(child, *shlex.split(moved["return_command"])[1:])
    assert back["ledger"] == own["ledger"]
    assert back["earlier_runs_selector"] == f"--ledger weekly-{parent['id']}"
    assert rrun(child, "show", first)["run"]["run_id"] == first
    assert rrun(child, *shlex.split(back["earlier_runs_selector"]), "show", second)["run"]["run_id"] == second
    rrun(child, "submit", "submit.toml")


def test_an_in_project_ledger_is_left_only_with_finished_runs(workstation):
    repo, _, _ = workstation
    ledger = bind(repo, "--in-project")
    child = new_repo(repo / "child")
    rrun(child, "project", "init", "--key", "child", "--site", "test", "--join", "..")
    interrupted(repo, "submit.registered", "submit", "submit.toml")
    [run] = rrun(repo, "ls")["items"]
    refusal = rrun(repo, "ledger", "init", "--default", code=3)
    assert refusal["code"] == "project_bound" and run["run_id"] in refusal["message"]
    assert rrun(repo, "ledger", "init", code=3)["code"] == "project_bound"
    assert binding(repo)["id"] == ledger["id"]

    # A project that joined another folder's ledger leaves it freely and goes back through that folder.
    left = rrun(child, "ledger", "init", "--default")
    assert left["return_command"] == "rrun ledger init --join .."
    rrun(child, *shlex.split(left["return_command"])[1:])

    rrun(repo, "abandon", run["run_id"], "--reason", "Never launched")
    left = rrun(repo, "ledger", "init", "--default")
    assert left["earlier_runs_selector"] is None
    assert left["return_command"] == f"rrun ledger init --in-project --store-id {ledger['id']}"
    commit(repo)
    assert rrun(repo, "show", run["run_id"], code=2)["code"] == "run_not_found"
    # The child is registered in that ledger too, which does not stop the project that holds it from going back.
    rrun(repo, *shlex.split(left["return_command"])[1:])
    commit(repo)
    assert rrun(repo, "show", run["run_id"])["run"]["run_id"] == run["run_id"]

    done = rrun(repo, "submit", "submit.toml")["run_id"]
    rrun(repo, "wait", done, "--deadline", "20s", "--poll", "0.2")
    refusal = rrun(repo, "ledger", "init", "--default", code=3)
    assert refusal["code"] == "project_bound" and done in refusal["message"]


@pytest.mark.parametrize(
    "flags", [["--join", "daily"], ["--default"], ["--name", "daily"]], ids=["join", "central", "own"]
)
def test_an_interrupted_second_choice_keeps_the_first(workstation, flags):
    repo, _, base = workstation
    if flags[0] == "--join":
        rrun(repo, "ledger", "create", "daily")
    first = bind(repo, "--name", "weekly")
    before = (repo / ".rrun/project.toml").read_bytes()
    interrupted(repo, "ledger.registered", "ledger", "init", *flags)
    assert (repo / ".rrun/project.toml").read_bytes() == before
    run = rrun(repo, "submit", "submit.toml")
    assert Path(run["run_directory"]).is_relative_to(base / "root" / "_ledgers" / f"weekly-{first['id']}")

    if flags[0] == "--name":
        # An interrupted creation is finished as before, by the store ID.
        assert "already taken" in rrun(repo, "ledger", "init", *flags, code=2)["message"]
        [made] = [row for row in rrun(repo, "ledger", "ls")["items"] if row["name"] == "daily"]
        flags = ["--store-id", made["id"]]
    done = rrun(repo, "ledger", "init", *flags)
    assert done["return_command"] == f"rrun ledger init --join weekly-{first['id']}"
    commit(repo)
    assert rrun(repo, "config", "show")["ledger"]["name"] == done["ledger"]["name"] != "weekly"
    rrun(repo, "submit", "submit.toml")


def test_a_clone_of_a_central_project_registers_in_its_own_central_ledger(workstation):
    repo, _, base = workstation
    bind(repo, "--default")
    second = {name: str(base / f"second-{name.lower()}") for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME")}
    second["RRUN_TEST_HOST_ID"] = "second-workstation"
    write_config(second, aliases={"test": "local"}, values={"store": {"path": str(base / "second-store")}})
    scratch = base / "second-scratch"
    scratch.mkdir()
    storage = {"root": str(base / "second-root"), "scratch": {"default": str(scratch)}}
    write_site(second, "test", python=sys.executable, tables={"scheduler": {"driver": "slurm"}, "storage": storage})
    clone = base / "clone"
    git(base, "clone", "-q", str(repo), str(clone))

    refusal = rrun(clone, "submit", "submit.toml", env=second, code=2)
    assert refusal["code"] == "project_not_found" and "central ledger" in refusal["message"]
    assert refusal["fix"] == "rrun ledger init --default"
    rrun(clone, *shlex.split(refusal["fix"])[1:], env=second)
    assert not git(clone, "status", "--porcelain")
    rrun(clone, "submit", "submit.toml", env=second)


def test_a_checkout_of_the_central_choice_and_a_remembered_binding(workstation):
    repo, _, base = workstation
    bind(repo, "--name", "weekly")
    second = {"XDG_STATE_HOME": str(base / "second-state"), "RRUN_TEST_HOST_ID": "second-workstation"}
    rrun(repo, "ledger", "ls", env=second)
    rrun(repo, "ledger", "init", "--default")
    commit(repo)
    # The workstation that switched forgot the binding; the other one still remembers it.
    rrun(repo, "submit", "submit.toml", "--dry-run")
    refusal = rrun(repo, "submit", "submit.toml", "--dry-run", env=second, code=3)
    assert refusal["code"] == "project_bound" and "rrun ledger init --default" in refusal["fix"]
    rrun(repo, "ledger", "init", "--default", env=second)
    rrun(repo, "submit", "submit.toml", "--dry-run", env=second)
    # Joining a folder whose project chose the central ledger is that same choice.
    child = new_repo(base / "child")
    joined = rrun(child, "project", "init", "--site", "test", "--join", "../repo")
    assert joined["ledger"]["name"] == "default" and binding(child) == {"name": "default"}


@pytest.mark.parametrize("command", [("init", "--default"), ("unbind",), ("init", "--name", "other")])
def test_an_older_checkout_does_not_undo_a_choice_by_being_read(workstation, command):
    repo, _, base = workstation
    ledger = bind(repo, "--name", "weekly")
    unbound, bound = git(repo, "rev-parse", "HEAD~1"), git(repo, "rev-parse", "HEAD")
    rrun(repo, "ledger", *command)
    commit(repo)
    older = base / "older"
    git(repo, "worktree", "add", "-q", "--detach", str(older), bound)

    # The older checkout keeps working with the ledger that its file names.
    run = rrun(older, "submit", "submit.toml")
    assert Path(run["run_directory"]).is_relative_to(base / "root" / "_ledgers" / f"weekly-{ledger['id']}")
    for read in ("ls", "ledger ls", "config show"):
        rrun(older, *read.split())
    git(older, "checkout", "-q", "--detach", unbound)
    if command[-1] == "other":
        # What is remembered for a checkout without a choice is the ledger chosen last.
        assert "predates binding to other-" in rrun(older, "submit", "submit.toml", code=3)["message"]
    else:
        rrun(older, "submit", "submit.toml", "--dry-run")
    rrun(repo, "submit", "submit.toml", "--dry-run")

    # Going back makes the ledger the workstation's choice again.
    rrun(repo, "ledger", "init", "--join", f"weekly-{ledger['id']}")
    assert "predates binding to weekly-" in rrun(older, "submit", "submit.toml", code=3)["message"]


def test_a_workstation_that_wants_a_ledger_for_each_project(workstation, tool_env):
    repo, _, base = workstation
    configure(tool_env, base, new_projects="own")
    for command in (["submit", "submit.toml", "--dry-run"], ["project", "init"]):
        refusal = rrun(repo, *command, code=3)
        assert refusal["code"] == "ledger_missing"
        for fix in ("rrun ledger init ", "rrun ledger init --join ..", "rrun ledger init --default"):
            assert fix in refusal["fix"]
    rrun(repo, "--ledger", "default", "submit", "submit.toml", "--dry-run")

    alone = new_repo(base / "alone")
    made = rrun(alone, "project", "init", "--site", "test")
    assert made["ledger"]["name"] == "alone" == binding(alone)["name"]
    assert not any("--join" in line for line in made["instructions"])

    bind(repo, "--name", "weekly")
    child = new_repo(repo / "child")
    made = rrun(child, "project", "init", "--site", "test")
    assert made["ledger"]["name"] == "child"
    assert any("rrun ledger init --join .." in line for line in made["instructions"])
    run = rrun(child, "submit", "submit.toml")
    assert Path(run["run_directory"]).is_relative_to(base / "root" / "_ledgers" / f"child-{made['ledger']['id']}")


def test_sessions_named_by_their_tool_are_separate_actors(workstation, tool_env):
    repo, scheduler, base = workstation
    with (config_dir(tool_env) / "config.toml").open("a") as stream:
        stream.write('\n[[actor.tool]]\nname = "codex"\nsession_env = "CODEX_THREAD_ID"\n')
    first, second = {"CODEX_THREAD_ID": "first"}, {"CODEX_THREAD_ID": "second"}
    [setting] = [item for item in rrun(repo, "config", "show")["settings"] if item["key"] == "actor.tool"]
    assert setting["value"] == [{"name": "codex", "session_env": "CODEX_THREAD_ID"}]

    run = rrun(repo, "submit", "submit.toml", env=first)
    scheduler.wait("slurm", run["jobs"][0]["id"], "COMPLETED")
    cancel = ["cancel", run["run_id"], "--reason", "Superseded"]
    rrun(repo, "wait", run["run_id"], "--deadline", "20s", "--poll", "0.2", env=first)
    refused = rrun(repo, *cancel, env=second, code=3)
    assert refused["code"] == "takeover_required"
    user = pwd.getpwuid(os.getuid()).pw_name
    assert refused["message"] == f"run is owned by {user} (agent, tool codex, session first); pass --takeover REASON"
    # A model given by flag adds to the detected session, which stays the owner.
    rrun(repo, *cancel, "--actor", "model=example-model", env=first)
    with sqlite3.connect(base / "store" / "store.sqlite3") as connection:
        owners = connection.execute(
            "SELECT a.kind, a.tool, a.session FROM runs r JOIN actors a ON a.actor_id = r.submitted_by"
        ).fetchall()
    assert owners == [("agent", "codex", "first")]
