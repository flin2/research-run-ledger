# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Command contracts through the two-workstation launcher."""

import io
import json
import os
import pwd
import sqlite3
import sys
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from conventions.test_conventions import _valid_envelope
from rrun.cli import main
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands.admin import build_client
from rrun.codes import LedgerError
from rrun.endpoint.manifest import encode_manifest
from rrun.store import Store
from rrun.store.maintenance import install_database
from rrun.store.schema import PROTOCOL_VERSION, format_time
from support.launcher import run_launched
from support.sites import tool_env, write_config, write_site


@pytest.fixture
def setup(tmp_path):
    env = tool_env(tmp_path)
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".git").mkdir()
    bindir = tmp_path / "bin"
    bindir.mkdir()
    git = bindir / "git"
    git.write_text('#!/bin/sh\nprintf "%s\\n" "$PWD"\n')
    git.chmod(0o755)
    env["PATH"] = str(bindir) + os.pathsep + env["PATH"]
    env["RRUN_TEST_HOST_ID"] = "workstation-one"
    store = tmp_path / "store"
    write_config(env, values={"store": {"home": "local", "path": str(store)}})
    return env, repo, store


def invoke(setup, *args, code=0):
    env, repo, _ = setup
    result = run_launched("rrun", [*args, "--json"], env=env, cwd=repo)
    assert result.returncode == code, (result.stdout, result.stderr)
    value = json.loads(result.stdout)
    assert _valid_envelope(value)
    return value


def test_project_stats_actor_and_output_contract(setup):
    value = invoke(setup, "--actor", "tool=agent,session=123,model=m", "project", "init", "--key", "alpha")
    assert value["result"]["registration"]["created"]
    show = invoke(setup, "project", "show")
    assert show["result"]["registration"]["key"] == "alpha"
    stats = invoke(setup, "store", "stats")
    assert stats["result"]["tables"]["projects"] == 1
    assert stats["result"]["database_bytes"] > 0
    with sqlite3.connect(setup[2] / "store.sqlite3") as connection:
        row = connection.execute("SELECT kind, user, host, tool, session, model FROM actors").fetchone()
    assert row == ("agent", pwd.getpwuid(os.getuid()).pw_name, "workstation-one", "agent", "123", "m")
    assert invoke(setup, "site", "show", "missing", code=2)["error"]
    assert invoke(setup, "repair", "spool")["result"]["items"] == []
    invoke(setup, "repair", "replay")
    assert invoke(setup, "repair", "replay", "--close", code=2)["error"]["code"] == "usage"


def test_project_init_recovers_from_a_key_collision(setup):
    env, repo, store = setup
    first_repo = repo.parent / "first" / repo.name
    first_repo.mkdir(parents=True)
    invoke((env, first_repo, store), "project", "init")
    refused = invoke(setup, "project", "init", "--site", "cluster1", code=3)
    assert refused["error"]["code"] == "project_key_taken"
    missing = invoke(setup, "project", "show", code=2)
    assert missing["error"]["code"] == "project_not_found"

    recovered = invoke(setup, "project", "init", "--key", "other")["result"]
    assert recovered["project"] == {**refused["result"]["project"], "key": "other"}
    assert recovered["registration"] == {"created": True, "key": "other", "project_id": recovered["project"]["id"]}
    assert invoke(setup, "project", "show")["result"]["registration"]["key"] == "other"
    assert refused["error"]["fix"] == "rrun project init --key NEW"


def test_project_init_reuses_the_registered_project_file(setup):
    _, repo, _ = setup
    first = invoke(setup, "project", "init", "--key", "alpha", "--site", "cluster1")["result"]
    file = repo / ".rrun/project.toml"
    file.write_text("# Project defaults\n" + file.read_text())
    before = file.read_bytes(), file.stat().st_mtime_ns

    again = invoke(setup, "project", "init")["result"]
    assert again == {**first, "registration": {**first["registration"], "created": False}}
    refused = invoke(setup, "project", "init", "--key", "other", code=3)
    assert refused["error"]["code"] == "project_exists"
    assert refused["error"]["fix"] == "rrun project init"
    assert (file.read_bytes(), file.stat().st_mtime_ns) == before
    tables = invoke(setup, "store", "stats")["result"]["tables"]
    assert tables["projects"] == tables["events"] == 1


@pytest.mark.parametrize("via_serve", [False, True], ids=["local", "serve"])
def test_old_sqlite_reports_the_required_version(setup, monkeypatch, capsys, via_serve):
    env, repo, store = setup
    for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "PATH"):
        monkeypatch.setenv(name, env[name])
    monkeypatch.chdir(repo)
    monkeypatch.setattr(sqlite3, "sqlite_version_info", (3, 36, 1))

    if via_serve:
        request = {
            "protocol": PROTOCOL_VERSION,
            "request_id": "9b779912-73d1-40d4-99e7-44367c7e5dff",
            "op": "store.hello",
            "client": {"client_id": "client-a", "host_id": "host-a"},
            "actor": {"kind": "script"},
            "observed_at": format_time(),
            "args": {},
        }
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(request)))
        assert main(["serve"]) == 0
    else:
        assert main(["project", "init", "--json"]) == 2
    error = json.loads(capsys.readouterr().out)["error"]
    assert error["code"] == "sqlite_too_old"
    assert error["retry"] is False
    assert "3.37.0" in error["fix"] and "3.36.1" in error["fix"]
    assert not store.exists()


def test_sites_config_defaults_and_errors(setup):
    env, repo, _ = setup
    write_site(env, "cluster1", tables={"scheduler": {"driver": "slurm"}, "storage": {"root": "/scratch/alice"}})
    bad = Path(env["XDG_CONFIG_HOME"]) / "rrun/sites/broken.toml"
    bad.write_text("not toml =")
    listing = invoke(setup, "site", "ls")["result"]["items"]
    assert any(item["key"] == "broken" and item["error"] for item in listing)
    assert invoke(setup, "site", "show", "cluster1")["result"]["tables"]["storage"]["root"] == "/scratch/alice"
    invoke(setup, "project", "init", "--key", "alpha")
    file = repo / ".rrun/project.toml"
    file.write_text(file.read_text().replace('retrieval_root = "runs"\n', ""))

    def setting():
        values = invoke(setup, "config", "show", "--site", "cluster1")["result"]["settings"]
        return next(item for item in values if item["key"] == "defaults.retrieval_root")

    assert setting() == {"key": "defaults.retrieval_root", "value": "runs", "source": "default"}
    file.write_text(file.read_text().replace("[defaults]\n", '[defaults]\nretrieval_root = "runs"\n'))
    assert setting()["source"] == "project"


def test_site_show_reports_site_and_effective_alias_sources(setup):
    env, _, _ = setup
    write_site(
        env,
        "cluster1",
        alias="site-gateway",
        tables={"scheduler": {"driver": "slurm"}, "storage": {"root": "/scratch"}},
    )
    write_config(env, aliases={"cluster1": "workstation-gateway"})
    result = invoke(setup, "site", "show", "cluster1")["result"]
    assert result["ssh"]["alias"] == "site-gateway"
    assert result["sources"]["ssh.alias"] == "site file"
    assert result["alias"] == "workstation-gateway"
    assert result["alias_source"] == "config.toml"


@pytest.mark.parametrize("prefix", ["$HOME", "~"])
def test_store_path_expands_only_the_leading_home(setup, prefix):
    env, _, _ = setup
    path = f"{prefix}/ledger/$HOME"
    write_config(env, values={"store": {"path": path}})
    invoke(setup, "store", "stats")
    assert (Path(env["HOME"]) / "ledger" / "$HOME" / "store.sqlite3").is_file()


def test_legacy_project_is_unbound_and_migrates_with_its_identity(setup):
    env, repo, _ = setup
    legacy = repo / "rrun-project.toml"
    original = 'schema = 1\n[project]\nkey = "alpha"\nid = "' + "a" * 32 + '"\n[defaults]\nsite = "test"\n'
    legacy.write_text(original)
    assert invoke(setup, "config", "show")["result"]["ledger"]["name"] == "default"
    result = run_launched("rrun", ["project", "init", "--json"], env=env, cwd=repo)
    assert result.returncode == 0
    assert legacy.name in result.stderr and "Remove" in result.stderr
    current = repo / ".rrun/project.toml"
    assert current.read_text().startswith("schema = 2\n")
    assert legacy.read_text() == original
    assert invoke(setup, "ls", code=2)["error"]["code"] == "project_file_invalid"
    assert invoke(setup, "project", "init", code=2)["error"]["code"] == "project_file_invalid"
    legacy.unlink()
    info = invoke(setup, "project", "show")["result"]
    assert info["project"]["id"] == "a" * 32 and info["project"]["site"] == "test"


def _bind_project(repo, name, store_id):
    path = repo / ".rrun/project.toml"
    path.parent.mkdir(exist_ok=True)
    path.write_text(
        f'schema = 2\n[project]\nkey = "alpha"\nid = "{"a" * 32}"\n[ledger]\nname = "{name}"\nid = "{store_id}"\n'
    )


def _managed_store_path(setup, name, failure=None):
    env, repo, default = setup
    managed = repo.parent / "ledgers"
    write_config(env, values={"store": {"path": str(default), "ledgers": str(managed)}})
    actual = managed / "staging"
    store_id = "a" * 32
    if failure != "missing":
        with Store(actual) as store:
            if failure is None:
                store_id = store.store_id
        actual.rename(managed / f"{name}-{store_id}")
    _bind_project(repo, name, store_id)
    return managed / f"{name}-{store_id}", store_id


def test_managed_selection_by_project_flag_and_explicit_id(setup):
    env, repo, default = setup
    managed, store_id = _managed_store_path(setup, "winter-runs")
    assert invoke(setup, "project", "init")["result"]["registration"]["created"]
    assert not default.exists()
    assert invoke(setup, "store", "stats")["result"]["tables"]["projects"] == 1
    for arguments in ((), ("--ledger", "winter-runs"), ("--ledger", managed.name)):
        selected = invoke(setup, *arguments, "config", "show")["result"]
        assert selected["ledger"] == {
            "name": "winter-runs",
            "id": store_id,
            "home": "local",
            "path": str(managed),
            "source": "flag" if arguments else "project",
        }
        assert Path(selected["state_dir"]).parts[-2:] == ("ledgers", managed.name)
    outside = (env, repo.parent, default)
    assert invoke(outside, "--ledger", "winter-runs", "store", "stats")["result"]["tables"]["projects"] == 1
    (managed.parent / ("winter-runs-" + "b" * 32)).mkdir()
    assert "ambiguous" in invoke(outside, "--ledger", "winter-runs", "ls", code=2)["error"]["message"]
    assert invoke(outside, "--ledger", managed.name, "store", "stats")["result"]["tables"]["projects"] == 1
    assert invoke(setup, "--ledger", "default", "store", "stats")["result"]["tables"]["projects"] == 0


@pytest.mark.parametrize("interruption", ["unreachable", "client.spooled", "client.acknowledged"])
def test_managed_client_spool_recovers_only_in_its_ledger(setup, interruption, monkeypatch, capsys):
    env, repo, default = setup
    managed, _ = _managed_store_path(setup, "weekly")
    second_repo = repo.parent / "second"
    second_repo.mkdir()
    _, other_id = _managed_store_path((env, second_repo, default), "monthly")
    if interruption == "unreachable":

        def unreachable(path, *args, **kwargs):
            assert path == managed
            raise OSError("simulated unavailable storage")

        with monkeypatch.context() as patch:
            patch.chdir(repo)
            for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "PATH"):
                patch.setenv(name, env[name])
            patch.setattr("rrun.store.serve.dispatch_store_request", unreachable)
            assert main(["project", "init", "--json"]) == 6
        assert json.loads(capsys.readouterr().out)["error"]["code"] == "write_spooled"
    else:
        stopped = run_launched(
            "rrun",
            ["project", "init", "--json"],
            env={**env, "RRUN_TEST": "checkpoint=" + interruption},
            cwd=repo,
        )
        assert stopped.returncode == 86, (stopped.stdout, stopped.stderr)
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    ledger_state = state / "ledgers" / managed.name
    (pending,) = (ledger_state / "spool").glob("*.json")
    request_id = json.loads(pending.read_text())["request_id"]
    for selector in ("default", "monthly-" + other_id):
        assert invoke(setup, "--ledger", selector, "store", "stats")["result"]["tables"]["projects"] == 0
        assert invoke(setup, "--ledger", selector, "repair", "spool")["result"]["items"] == []
        assert pending.exists()
    (held,) = invoke(setup, "repair", "spool")["result"]["items"]
    assert held["request_id"] == request_id
    assert invoke(setup, "store", "stats")["result"]["tables"]["projects"] == 1
    assert not pending.exists()
    (journal,) = (ledger_state / "journal").glob("*.json")
    assert json.loads(journal.read_text())["request"]["request_id"] == request_id
    with Store(managed) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 1


def test_managed_replay_offers_only_its_journal(setup):
    env, repo, default = setup
    managed, _ = _managed_store_path(setup, "weekly")
    snapshot = repo.parent / "snapshot.sqlite3"
    with Store(managed) as store, sqlite3.connect(snapshot) as backup:
        store.connection.backup(backup)
    invoke(setup, "project", "init")
    outside = repo.parent / "outside"
    outside.mkdir()
    invoke((env, outside, default), "project", "init", "--key", "separate")
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    (journal,) = (state / "ledgers" / managed.name / "journal").glob("*.json")
    (default_journal,) = (state / "journal").glob("*.json")
    entry = json.loads(journal.read_text())["request"]["request_id"]
    default_entry = json.loads(default_journal.read_text())["request"]["request_id"]
    assert entry != default_entry
    with Store(managed) as store:
        install_database(store, snapshot)
    report = invoke(setup, "repair", "replay")["result"]
    assert [item["request_id"] for item in report["applied"]] == [entry]
    assert not report["already_present"] and not report["held"] and not report["refused"]


def test_managed_manifest_release_leaves_the_default_copy(setup, monkeypatch):
    from rrun.endpoint.manifest import manifest_digest
    from rrun.store.backup import create_dir_backup

    env, repo, default = setup
    managed, _ = _managed_store_path(setup, "weekly")
    target = "dir:" + str(repo.parent / "backups")
    write_config(
        env,
        values={
            "store": {"path": str(default), "ledgers": str(managed.parent)},
            "backup": {"targets": [target], "off_disk": [target]},
        },
    )
    for key in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(key, env[key])
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "client-host")
    monkeypatch.setattr("rrun.store.offdisk.host_identity", lambda: "store-host")
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    managed_client = build_client(SimpleNamespace(actor=None, ledger=managed.name))
    default_client = build_client(SimpleNamespace(actor=None, ledger="default"))
    digest = manifest_digest([])
    copies = []
    for client in (managed_client, default_client):
        assert client.upload_manifest(encode_manifest([]))["ok"]
        path = client.state_dir / "manifests" / digest[:2] / (digest + ".jsonl.gz")
        assert path.exists()
        copies.append(path)
    assert managed_client.client_id != default_client.client_id
    backup = managed_client.ledger.backup["targets"][0]
    Path(backup.removeprefix("dir:")).mkdir(parents=True)
    create_dir_backup(managed, backup)
    managed_client.flush()
    assert not copies[0].exists() and copies[1].exists()


def test_managed_retention_prunes_its_journal_and_host_watch_logs(setup):
    from rrun.store.backup import create_dir_backup

    env, repo, default = setup
    managed, _ = _managed_store_path(setup, "weekly")
    target = repo.parent / "backups"
    target.mkdir()
    write_config(
        env,
        values={
            "store": {"path": str(default), "ledgers": str(managed.parent)},
            "retention": {"journal_days": 1, "watch_log_days": 1},
        },
    )
    invoke(setup, "project", "init")
    outside = repo.parent / "outside"
    outside.mkdir()
    invoke((env, outside, default), "project", "init", "--key", "separate")
    create_dir_backup(managed, "dir:" + str(target))
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    (journal,) = (state / "ledgers" / managed.name / "journal").glob("*.json")
    (default_journal,) = (state / "journal").glob("*.json")
    for path in (journal, default_journal):
        entry = json.loads(path.read_text())
        entry["acknowledged_at"] = "2020-01-01T00:00:00.000000Z"
        path.write_text(json.dumps(entry))
    watches = state / "watches"
    watches.mkdir()
    log = watches / ("a" * 32 + ".log")
    log.write_text("finished")
    os.utime(log, (1, 1))
    log.with_suffix(".json").write_text(json.dumps({"verdict": "done", "pid": 99999999}))
    applied = invoke(setup, "retention", "apply")["result"]
    assert applied["journal"]["count"] == applied["watch_logs"]["count"] == 1
    assert default_journal.exists() and not journal.exists() and not log.exists()


def test_managed_name_can_look_like_a_full_selector(setup):
    env, repo, default = setup
    shorter, first_id = _managed_store_path(setup, "weekly")
    longer, second_id = _managed_store_path(setup, shorter.name)
    outside = (env, repo.parent, default)
    selected = invoke(setup, "--ledger", shorter.name, "config", "show")["result"]["ledger"]
    assert selected["id"] == second_id
    error = invoke(outside, "--ledger", shorter.name, "config", "show", code=2)["error"]["message"]
    assert "ambiguous" in error and "--ledger weekly," in error and f"--ledger {longer.name}" in error
    assert invoke(outside, "--ledger", "weekly", "config", "show")["result"]["ledger"]["id"] == first_id
    assert invoke(outside, "--ledger", longer.name, "config", "show")["result"]["ledger"]["id"] == second_id
    shorter.rename(repo.parent / "retired")
    assert invoke(outside, "--ledger", shorter.name, "config", "show")["result"]["ledger"]["id"] == second_id


@pytest.mark.parametrize(
    "stop,join,registered",
    [("ledger.created", False, False), ("ledger.registered", False, True), ("ledger.registered", True, True)],
)
def test_ledger_init_checkpoints_keep_routing_and_retry_once(setup, stop, join, registered):
    env, repo, default = setup
    managed = repo.parent / "managed"
    write_config(env, values={"store": {"path": str(default), "ledgers": str(managed)}})
    project = invoke(setup, "project", "init", "--key", "alpha", "--site", "cluster1")["result"]["project"]
    file = repo / ".rrun/project.toml"
    before = (file.read_bytes(), file.stat().st_mtime_ns)
    memory = Path(env["XDG_STATE_HOME"]) / "rrun" / "bound" / project["id"]
    arguments = ["ledger", "init"]
    if join:
        invoke(setup, "ledger", "create", "weekly")
        arguments += ["--join", "weekly"]
    else:
        arguments += ["--name", "weekly"]
    stopped = run_launched("rrun", [*arguments, "--json"], env={**env, "RRUN_TEST": f"checkpoint={stop}"}, cwd=repo)
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    assert (file.read_bytes(), file.stat().st_mtime_ns) == before
    assert not memory.exists()
    route = invoke(setup, "config", "show")["result"]["ledger"]
    assert route["name"] == "default"
    (saved,) = invoke(setup, "ledger", "ls")["result"]["items"]
    assert saved["name"] == "weekly" and saved["run_count"] == 0 and saved["last_backup"] is None
    database = managed / f"weekly-{saved['id']}" / "store.sqlite3"
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM projects").fetchone() == (int(registered),)
    if not join:
        assert "already taken" in invoke(setup, *arguments, code=2)["error"]["message"]
        assert (file.read_bytes(), file.stat().st_mtime_ns) == before
        wrong = invoke(setup, "ledger", "init", "--name", "other", "--store-id", saved["id"], code=3)
        assert wrong["error"]["code"] == "ledger_missing"
        arguments = ["ledger", "init", "--store-id", saved["id"]]
    completed = invoke(setup, *arguments)["result"]
    assert completed["registration"]["created"] is (not registered)
    assert completed["earlier_default_runs"] == 0
    assert tomllib.loads(memory.read_text()) == completed["ledger"]
    assert tomllib.loads(file.read_text())["ledger"] == completed["ledger"]
    assert invoke(setup, "config", "show")["result"]["ledger"]["id"] == saved["id"]
    assert invoke(setup, *arguments)["result"]["registration"]["created"] is False
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT project_id, key FROM projects").fetchall() == [(project["id"], "alpha")]
        assert connection.execute("SELECT kind FROM events").fetchall() == [("project.registered",)]
    with sqlite3.connect(default / "store.sqlite3") as connection:
        assert connection.execute("SELECT COUNT(*) FROM projects").fetchone() == (1,)
        assert connection.execute("SELECT kind FROM events").fetchall() == [("project.registered",)]


def test_ledger_recovery_checks_foreign_registration_left_in_spool(setup):
    env, repo, default = setup
    managed = repo.parent / "managed"
    write_config(env, values={"store": {"path": str(default), "ledgers": str(managed)}})
    invoke(setup, "project", "init", "--key", "alpha")
    file = repo / ".rrun/project.toml"
    before = file.read_bytes()
    stopped = run_launched("rrun", ["ledger", "init"], env={**env, "RRUN_TEST": "checkpoint=ledger.created"}, cwd=repo)
    assert stopped.returncode == 86
    (saved,) = invoke(setup, "ledger", "ls")["result"]["items"]
    beta = repo.parent / "beta"
    beta.mkdir()
    project = invoke((env, beta, default), "project", "init", "--key", "beta")["result"]["project"]
    stopped = run_launched(
        "rrun", ["ledger", "init", "--join", "alpha"], env={**env, "RRUN_TEST": "checkpoint=client.spooled"}, cwd=beta
    )
    assert stopped.returncode == 86
    database = managed / f"alpha-{saved['id']}" / "store.sqlite3"
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM projects").fetchone() == (0,)

    refusal = invoke(setup, "ledger", "init", "--store-id", saved["id"], code=2)
    assert "already holds another project" in refusal["error"]["message"]
    assert file.read_bytes() == before
    assert tomllib.loads((beta / ".rrun/project.toml").read_text())["ledger"] == {"name": "default"}
    assert not (Path(env["XDG_STATE_HOME"]) / "rrun" / "bound").exists()
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT project_id FROM projects").fetchall() == [(project["id"],)]
    joined = invoke((env, beta, default), "ledger", "init", "--join", "alpha")["result"]
    assert joined["registration"]["created"] is False


def test_ledger_create_serializes_competing_creations_and_lists_binding_first(setup):
    env, repo, default = setup
    managed = repo.parent / "managed"
    write_config(env, values={"store": {"path": str(default), "ledgers": str(managed)}})
    with ThreadPoolExecutor(max_workers=3) as workers:
        calls = [
            workers.submit(run_launched, "rrun", ["ledger", "create", "weekly", "--json"], env, repo) for _ in range(3)
        ]
    values = [call.result() for call in calls]
    assert sorted(value.returncode for value in values) == [0, 2, 2]
    (first,) = invoke(setup, "ledger", "ls")["result"]["items"]
    assert first["name"] == "weekly" and first["run_count"] == 0
    assert [path.name for path in managed.iterdir() if path.is_dir()] == [f"weekly-{first['id']}"]
    assert not default.exists()
    invoke(setup, "ledger", "create", "daily")
    invoke(setup, "project", "init", "--key", "alpha")
    invoke(setup, "ledger", "init", "--join", "weekly")
    found = invoke(setup, "ledger", "ls")["result"]["items"]
    assert [item["name"] for item in found] == ["weekly", "daily"]
    outside = (env, repo.parent, default)
    found = invoke(outside, "ledger", "ls")["result"]["items"]
    assert [item["name"] for item in found] == ["daily", "weekly"]
    # The command acts on its argument even inside a bound checkout.
    assert invoke(setup, "ledger", "create", "monthly")["result"]["ledger"]["name"] == "monthly"


def test_refused_join_preserves_project_file_and_default_routing(setup):
    env, repo, default = setup
    managed = repo.parent / "managed"
    write_config(env, values={"store": {"path": str(default), "ledgers": str(managed)}})
    project = invoke(setup, "project", "init", "--key", "alpha")["result"]["project"]
    file = repo / ".rrun/project.toml"
    file.write_text("# Keep this project file\n" + file.read_text())
    before = (file.read_bytes(), file.stat().st_mtime_ns)
    created = invoke(setup, "ledger", "create", "shared")["result"]["ledger"]
    path = managed / f"shared-{created['id']}"
    client = Client(repo.parent / "seed", InProcessTransport(path), {"kind": "script"})
    assert client.write("project.register", {"project_id": "b" * 32, "key": "alpha"})["ok"]
    result = invoke(setup, "ledger", "init", "--join", "shared", code=3)
    assert result["error"]["code"] == "project_key_taken"
    assert "rrun ledger init --join" in result["error"]["fix"]
    assert (file.read_bytes(), file.stat().st_mtime_ns) == before
    assert invoke(setup, "config", "show")["result"]["ledger"]["name"] == "default"
    assert invoke(setup, "project", "show")["result"]["registration"]["project_id"] == project["id"]
    assert not (Path(env["XDG_STATE_HOME"]) / "rrun" / "bound").exists()
    result = invoke(setup, "ledger", "init", "--name", "shared", "--store-id", created["id"], code=2)
    assert "already holds another project" in result["error"]["message"]
    invoke(setup, "ledger", "create", "available")
    joined = invoke(setup, "ledger", "init", "--join", "available")["result"]
    assert joined["registration"]["project_id"] == project["id"]


def test_ledger_init_migrates_legacy_project_and_preserves_defaults(setup):
    env, repo, default = setup
    legacy = repo / "rrun-project.toml"
    contents = (
        f'schema=1\n[project]\nkey="alpha"\nid="{"a" * 32}"\n'
        '[defaults]\nsite="cluster1"\nretrieval_root="custom"\nexpect=["output/*"]\n'
    )
    legacy.write_text(contents)
    result = invoke(setup, "ledger", "init")["result"]
    assert result["ledger"]["name"] == "alpha"
    assert result["instructions"][0].startswith("Remove rrun-project.toml")
    assert legacy.read_text() == contents
    assert not default.exists()
    current = tomllib.loads((repo / ".rrun/project.toml").read_text())
    before = tomllib.loads(contents)
    assert current == {**before, "schema": 2, "ledger": result["ledger"]}
    assert invoke(setup, "config", "show", code=2)["error"]["code"] == "project_file_invalid"
    legacy.unlink()
    assert invoke(setup, "project", "show")["result"]["registration"]["project_id"] == "a" * 32


def test_project_init_rejects_a_different_ledger_before_changing_the_checkout(setup):
    env, repo, default = setup
    managed, _ = _managed_store_path(setup, "weekly")
    fresh = repo.parent / "fresh"
    fresh.mkdir()
    unbound = (env, fresh, default)
    project_file = fresh / ".rrun/project.toml"
    assert invoke(unbound, "--ledger", "weekly", "project", "init", code=2)["error"]["code"] == "usage"
    assert not project_file.exists() and not default.exists()
    first = invoke(unbound, "project", "init", "--key", "original")["result"]
    before = project_file.read_bytes()
    assert (
        invoke(unbound, "--ledger", "weekly", "project", "init", "--key", "other", code=2)["error"]["code"] == "usage"
    )
    assert project_file.read_bytes() == before
    assert invoke(unbound, "project", "show")["result"]["registration"]["key"] == first["project"]["key"]
    assert invoke(setup, "--ledger", "default", "project", "init", code=2)["error"]["code"] == "usage"
    assert invoke(setup, "--ledger", managed.name, "store", "stats")["result"]["tables"]["projects"] == 0


def test_follow_pins_a_named_ledger_after_replacement(setup, monkeypatch, capsys):
    from rrun.commands import events

    env, repo, _ = setup
    original, _ = _managed_store_path(setup, "weekly")
    for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(name, env[name])
    monkeypatch.chdir(repo.parent)

    def replace_store(delay):
        assert original.exists(), "follow switched to the replacement"
        original.rename(repo.parent / "retired")
        _managed_store_path(setup, "weekly")

    monkeypatch.setattr(events.time, "sleep", replace_store)
    assert main(["--ledger", "weekly", "events", "--follow"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "ledger_missing"


def test_pinned_open_store_detects_a_moved_directory_before_writing(setup):
    _, repo, _ = setup
    path, store_id = _managed_store_path(setup, "weekly")
    client = Client(repo.parent / "client", None, {"kind": "script"})
    with Store(path, expected_store_id=store_id) as store:
        path.rename(repo.parent / "moved")
        for op in ("runs.list", "project.register"):
            with pytest.raises(LedgerError) as error:
                store.serve(client._request(op, {}))
            assert error.value.code == "ledger_missing"
    assert not path.exists()


@pytest.mark.parametrize("failure", ["missing", "mismatch"])
def test_managed_store_refuses_missing_or_wrong_id(setup, failure):
    env, _, default = setup
    path, store_id = _managed_store_path(setup, "winter-runs", failure=failure)
    source = path / "store.sqlite3"
    for command in (("ls",), ("project", "init"), ("repair", "replay"), ("backup", "list"), ("retention", "apply")):
        result = invoke(setup, *command, code=3)
        assert result["error"]["code"] == "ledger_" + failure
    assert not default.exists()
    assert not (Path(env["XDG_STATE_HOME"]) / "rrun" / "bound").exists()
    if failure == "missing":
        assert not path.exists()
    else:
        with sqlite3.connect(source) as connection:
            assert connection.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 0

    # Bypass command preflight to exercise new connections opened by the transport itself.
    transport = InProcessTransport(path, expected_store_id=store_id)
    client = Client(path.parent.parent / "protocol-client", transport, {"kind": "script"})
    for operation, values in (
        ("runs.list", {}),
        ("project.register", {"project_id": "b" * 32, "key": "beta"}),
        ("replay.status", {}),
    ):
        request = client._request(operation, values)
        assert transport.send(request)["error"]["code"] == "ledger_" + failure
    request = client._request("project.register", {"project_id": "b" * 32, "key": "beta"})
    request["replay"] = {"commit_seq": 2}
    assert transport.send(request)["error"]["code"] == "ledger_" + failure


def test_pinned_open_cannot_initialize_an_empty_replacement(setup):
    _, _, _ = setup
    path, store_id = _managed_store_path(setup, "winter-runs", failure="missing")
    path.mkdir(parents=True)
    database = path / "store.sqlite3"
    database.touch()
    assert invoke(setup, "ls", code=3)["error"]["code"] == "ledger_mismatch"
    assert database.stat().st_size == 0
    assert not (path / "manifests").exists()
    assert not (path / "store.sqlite3-wal").exists()


def test_serve_selects_default_without_using_the_working_directory(setup, monkeypatch, capsys):
    env, repo, default = setup
    managed, store_id = _managed_store_path(setup, "winter-runs")
    for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "PATH"):
        monkeypatch.setenv(name, env[name])
    monkeypatch.chdir(repo)
    request = Client(repo.parent / "serve-client", None, {"kind": "script"})._request("store.hello", {})
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(request)))
    assert main(["serve"]) == 0
    reply = json.loads(capsys.readouterr().out)
    assert reply["result"]["store_id"] != store_id and (default / "store.sqlite3").is_file()
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(request)))
    assert main(["--ledger", managed.name, "serve"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["store_id"] == store_id


def test_managed_remote_home_does_not_open_a_local_default_store(setup):
    env, repo, default = setup
    _bind_project(repo, "winter-runs", "a" * 32)
    write_config(env, values={"store": {"home": "cluster1", "path": str(default)}})
    for arguments in (("ls",), ("--ledger", "winter-runs", "store", "stats")):
        result = invoke(setup, *arguments, code=2)
        assert "cluster1" in result["error"]["message"]
    assert not default.exists()
    write_site(
        env, "cluster1", alias="gateway", tables={"scheduler": {"driver": "slurm"}, "storage": {"root": "/runs"}}
    )
    ledger = invoke(setup, "--ledger", "default", "config", "show")["result"]["ledger"]
    assert ledger["home"] == "cluster1" and ledger["alias"] == "gateway" and ledger["path"] is None


@pytest.mark.parametrize("live", [True, False])
def test_managed_backup_verify_pins_the_copy_identity(setup, live):
    env, repo, default = setup
    managed, _ = _managed_store_path(setup, "winter-runs")
    for root, valid in ((managed, True), (default, False)):
        snapshot = repo / f"copy-{valid}.sqlite3"
        with Store(root) as store, sqlite3.connect(snapshot) as destination:
            store.connection.backup(destination)
    if not live:
        managed.rename(repo.parent / "lost-store")
    for valid in (True, False):
        snapshot = repo / f"copy-{valid}.sqlite3"
        result = invoke(setup, "backup", "verify", str(snapshot), code=0 if valid else 3)
        if valid:
            assert result["result"]["verified"]
        else:
            assert result["error"]["code"] == "ledger_mismatch"
    assert managed.exists() is live
    assert (Path(env["XDG_STATE_HOME"]) / "rrun" / "bound" / ("a" * 32)).exists() is live


def test_ledger_policy_maps_all_backup_targets_and_off_disk_together(setup, monkeypatch):
    from rrun.sites.config import load_ledger_config, resolve_ledger

    env, repo, _ = setup
    path, _ = _managed_store_path(setup, "winter-runs")
    target = "dir:" + str(repo.parent / "backups")
    remote = "rclone:remote:/copied/"
    write_config(
        env,
        values={
            "store": {"ledgers": str(path.parent)},
            "backup": {"targets": [target, remote], "off_disk": [target]},
        },
    )
    monkeypatch.chdir(repo)
    ledger = resolve_ledger(load_ledger_config(env))
    suffix = "/ledgers/" + path.name
    assert ledger.backup["targets"] == [target + suffix, remote.rstrip("/") + suffix]
    assert ledger.backup["off_disk"] == [target + suffix]
    assert ledger.store_config.backup_targets == tuple(ledger.backup["targets"])
    assert ledger.store_config.backup_off_disk == tuple(ledger.backup["off_disk"])


def test_unreachable_spools_then_flushes_and_resolves(setup):
    env, repo, store = setup
    write_site(
        env,
        "cluster1",
        alias="missing-alias",
        tables={"scheduler": {"driver": "slurm"}, "storage": {"root": "/scratch/alice"}},
    )
    write_config(env, values={"store": {"home": "cluster1", "path": str(store)}})
    first = invoke(setup, "project", "init", "--key", "alpha", code=6)
    assert first["error"]["code"] == "write_spooled"
    assert first["result"]["project"]["key"] == "alpha"
    assert (repo / ".rrun/project.toml").exists()
    assert invoke(setup, "store", "stats", code=4)["error"]["code"] == "store_unreachable"
    items = invoke(setup, "repair", "spool")["result"]["items"]
    assert len(items) == 1 and items[0]["kind"] == "held"
    write_config(env, values={"store": {"home": "local", "path": str(store)}})
    assert invoke(setup, "store", "stats")["result"]["tables"]["projects"] == 1
    assert not invoke(setup, "repair", "spool")["result"]["items"]


def test_repair_spool_resolves_and_lists_all_kinds(setup):
    env, _, store = setup
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    client = Client(state, InProcessTransport(store), {"kind": "script"})
    request = client._request("project.register", {"project_id": "a" * 32, "key": "alpha"})
    name = client.spool.put(request)
    rejected = client.spool.rejected_dir / "rejected.json"
    rejected.write_text(json.dumps({"request": request, "reply": {"error": {"code": "bad_request"}}}))
    register = state / "register"
    register.mkdir()
    (register / "pending.json").write_text(json.dumps(request))
    entries = invoke(setup, "repair", "spool")["result"]["items"]
    assert {entry["kind"] for entry in entries} == {"held", "rejected", "register"}
    invoke(setup, "repair", "spool", "--resolve", name, "--reason", "obsolete")
    assert not (client.spool.dir / name).exists()
    assert json.loads((client.spool.dir / "resolved" / name).read_text())["reason"] == "obsolete"
    assert (
        invoke(setup, "repair", "spool", "--resolve", "missing", "--reason", "x", code=2)["error"]["code"]
        == "spool_entry_not_found"
    )


def test_serve_refuses_forwarding_and_json_option(setup):
    env, repo, _ = setup
    write_config(env, values={"store": {"home": "cluster1"}})
    result = run_launched("rrun", ["serve"], env=env, cwd=repo)
    assert result.returncode == 2 and "not local" in result.stderr
    result = run_launched("rrun", ["--json", "serve"], env=env, cwd=repo)
    assert result.returncode == 2 and _valid_envelope(json.loads(result.stdout))


def test_replay_close_window(setup):
    _, repo, store_path = setup
    snapshot = repo / "backup.sqlite3"
    with Store(store_path) as store:
        with sqlite3.connect(snapshot) as backup:
            store.connection.backup(backup)
        install_database(store, snapshot)
    result = invoke(setup, "repair", "replay", "--close", "--reason", "complete")
    assert result["ok"]
    assert invoke(setup, "repair", "replay")["result"]["window_open"] is False
    refused = invoke(setup, "repair", "replay", "--close", "--reason", "complete", code=3)
    assert refused["error"]["code"] == "replay_window_changed"
    assert invoke(setup, "repair", "spool")["result"]["items"] == []


@pytest.mark.parametrize("interrupt_unlink", [False, True])
def test_repair_spool_archives_stale_close(setup, monkeypatch, interrupt_unlink):
    from contextlib import closing

    from rrun.client._files import atomic_json
    from rrun.client.spool import spool_name
    from rrun.commands import admin
    from rrun.store.schema import parse_time

    env, repo, store_path = setup
    client = Client(Path(env["XDG_STATE_HOME"]) / "rrun", InProcessTransport(store_path), {"kind": "script"})
    snapshot = repo / "backup.sqlite3"
    with Store(store_path) as store, closing(sqlite3.connect(snapshot)) as backup:
        store.connection.backup(backup)
        install_database(store, snapshot)
        status = client.query("replay.status", {})["result"]
        request = client._request("replay.close", {"reason": "first close", "window_opened_at": status["opened_at"]})
        saved = client.state_dir / "register" / spool_name(request["request_id"])
        saved.parent.mkdir()
        atomic_json(saved, request)
        assert store.serve(request)["ok"]
        install_database(store, snapshot)
        refusal = store.serve(request)["error"]

    reason = "second restore in progress"
    archive = saved.parent / "resolved" / saved.name
    command = ("repair", "spool", "--resolve", saved.name, "--reason")
    if interrupt_unlink:
        original_unlink = Path.unlink

        def interrupt_source_unlink(path, *args, **kwargs):
            if path == saved:
                raise KeyboardInterrupt
            return original_unlink(path, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(admin, "build_client", lambda args: client)
            patch.setattr(Path, "unlink", interrupt_source_unlink)
            with pytest.raises(KeyboardInterrupt):
                admin.repair_spool(SimpleNamespace(resolve=saved.name, reason=reason))

        assert saved.exists()
        before = archive.read_bytes()

        def unexpected_resend(*args, **kwargs):
            pytest.fail("a durably resolved close was resent")

        with monkeypatch.context() as patch:
            patch.setattr(admin, "build_client", lambda args: client)
            patch.setattr(client, "register", unexpected_resend)
            result = admin.repair_spool(SimpleNamespace(resolve=saved.name, reason="retry reason"))

        assert archive.read_bytes() == before
        assert result["actor"] == client.actor
    else:
        result = invoke(setup, *command, reason)["result"]

    assert json.loads(archive.read_bytes()) == result
    assert result["request"] == request
    assert result["reason"] == reason
    assert result["actor"]
    parse_time(result["resolved_at"])
    assert result["refusal"] == refusal and refusal["code"] == "replay_window_changed"
    assert not saved.exists()
    assert invoke(setup, "repair", "spool")["result"]["items"] == []
    assert invoke(setup, "repair", "replay")["result"]["window_open"] is True


def test_repair_replay_is_incomplete_when_other_workstation_has_earlier_commit(setup):
    from contextlib import closing

    env, repo, store_path = setup
    second_env = {**env, "RRUN_TEST_HOST_ID": "workstation-two", "XDG_STATE_HOME": str(repo / "second-state")}
    second_repo = repo / "second"
    second_repo.mkdir()
    (second_repo / ".git").mkdir()
    second = second_env, second_repo, store_path
    snapshot = repo / "backup.sqlite3"
    with Store(store_path) as store, closing(sqlite3.connect(snapshot)) as backup:
        store.connection.backup(backup)
        invoke(setup, "project", "init", "--key", "alpha")
        invoke(second, "project", "init", "--key", "bravo")
        install_database(store, snapshot)

    incomplete = invoke(second, "repair", "replay", code=6)
    assert incomplete["error"]["code"] == "replay_incomplete"
    assert incomplete["error"]["retry"] is True
    assert [entry["commit_seq"] for entry in incomplete["result"]["held"]] == [2]
    assert invoke(setup, "repair", "replay")["result"]["applied"][0]["commit_seq"] == 1
    assert invoke(second, "repair", "replay")["result"]["applied"][0]["commit_seq"] == 2


def test_repair_replay_is_incomplete_when_a_manifest_is_missing(setup):
    from contextlib import closing

    env, repo, store_path = setup
    client = Client(Path(env["XDG_STATE_HOME"]) / "rrun", InProcessTransport(store_path), {"kind": "script"})
    snapshot = repo / "backup.sqlite3"
    with Store(store_path) as store, closing(sqlite3.connect(snapshot)) as backup:
        store.connection.backup(backup)
        reply = client.upload_manifest(encode_manifest([]))
        digest = reply["result"]["digest"]
        relative = Path("manifests") / digest[:2] / (digest + ".jsonl.gz")
        (client.state_dir / relative).unlink()
        (store_path / relative).unlink()
        install_database(store, snapshot)

    incomplete = invoke(setup, "repair", "replay", code=6)
    assert incomplete["error"]["code"] == "replay_incomplete"
    assert incomplete["result"]["held"] == []
    assert [entry["digest"] for entry in incomplete["result"]["missing_manifests"]] == [digest]


@pytest.mark.parametrize("missing_manifest", [False, True])
def test_repair_replay_reports_refused_writes(setup, missing_manifest):
    from contextlib import closing

    env, repo, store_path = setup
    client = Client(Path(env["XDG_STATE_HOME"]) / "rrun", InProcessTransport(store_path), {"kind": "script"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
    snapshot = repo / "backup.sqlite3"
    with Store(store_path) as store, closing(sqlite3.connect(snapshot)) as backup:
        store.connection.backup(backup)
        refused = client.write("project.register", {"project_id": "b" * 32, "key": "alpha"})
        assert refused["error"]["code"] == "project_key_taken"
        if missing_manifest:
            reply = client.upload_manifest(encode_manifest([]))
            digest = reply["result"]["digest"]
            relative = Path("manifests") / digest[:2] / (digest + ".jsonl.gz")
            (client.state_dir / relative).unlink()
            (store_path / relative).unlink()
        install_database(store, snapshot)

    result = invoke(setup, "repair", "replay", code=6 if missing_manifest else 3)
    (entry,) = result["result"]["refused"]
    assert entry["request_id"] == refused["request_id"]
    assert entry["code"] == "project_key_taken"
    if missing_manifest:
        assert result["error"]["code"] == "replay_incomplete"
        assert [entry["digest"] for entry in result["result"]["missing_manifests"]] == [digest]
    else:
        assert result["error"]["code"] == "replay_refused"
        assert result["error"]["retry"] is False
        assert "rrun repair replay --close --reason TEXT" in result["error"]["fix"]


def test_registration_resolve_resends_original_envelope(setup):
    from rrun.client._files import atomic_json
    from rrun.client.spool import spool_name

    env, _, store = setup
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    client = Client(state, InProcessTransport(store), {"kind": "script"})
    request = client._request("project.register", {"project_id": "b" * 32, "key": "bravo"})
    directory = state / "register"
    directory.mkdir()
    name = spool_name(request["request_id"])
    atomic_json(directory / name, request)
    result = invoke(setup, "repair", "spool", "--resolve", name, "--reason", "retry")
    assert result["result"]["registration"]["key"] == "bravo"
    assert not (directory / name).exists()


@pytest.mark.parametrize(
    "args",
    [
        ("project", "show"),
        ("project", "init", "--key", "invalid key"),
        ("site", "ls"),
        ("site", "show", "cluster1"),
        ("config", "show"),
        ("store", "stats"),
        ("repair", "spool"),
        ("repair", "replay"),
    ],
)
def test_each_command_json_error_envelope(setup, args):
    env, repo, _ = setup
    if args[0] in {"site", "config", "store", "repair"}:
        config = Path(env["XDG_CONFIG_HOME"]) / "rrun/config.toml"
        config.write_text("invalid toml = [")
    result = run_launched("rrun", ["--json", *args], env=env, cwd=repo)
    assert result.returncode == 2
    envelope = json.loads(result.stdout)
    assert _valid_envelope(envelope) and not envelope["ok"] and not result.stderr


def test_project_show_unregistered_returns_partial_project(setup):
    from rrun.sites.project import init_project

    _, repo, _ = setup
    init_project(repo, key="alpha")
    result = invoke(setup, "project", "show", code=2)
    assert result["error"]["code"] == "project_not_found"
    assert result["result"]["project"]["key"] == "alpha"
    assert result["result"]["registration"] is None


def test_registration_resolve_unreachable_keeps_envelope(setup):
    from rrun.client._files import atomic_json
    from rrun.client.spool import spool_name

    env, _, store = setup
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    client = Client(state, InProcessTransport(store), {"kind": "script"})
    request = client._request("project.register", {"project_id": "b" * 32, "key": "bravo"})
    directory = state / "register"
    directory.mkdir()
    name = spool_name(request["request_id"])
    atomic_json(directory / name, request)
    write_site(
        env,
        "cluster1",
        alias="missing-alias",
        tables={"scheduler": {"driver": "slurm"}, "storage": {"root": "/scratch/alice"}},
    )
    write_config(env, values={"store": {"home": "cluster1"}})
    response = invoke(setup, "repair", "spool", "--resolve", name, "--reason", "retry", code=4)
    assert response["error"]["code"] == "store_unreachable"
    assert (directory / name).exists()


def test_resolve_rejected_preserves_journal(setup):
    from rrun.client.spool import spool_name

    env, _, store = setup
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    client = Client(state, InProcessTransport(store), {"kind": "script"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
    rejected = client.write("project.register", {"project_id": "b" * 32, "key": "alpha"})
    assert not rejected["ok"]
    name = next(client.spool.rejected_dir.glob("*.json")).name
    journal_before = {path.name: path.read_bytes() for path in client.journal.dir.glob("*.json")}
    assert name.endswith(rejected["request_id"] + ".json")
    assert spool_name(rejected["request_id"]).endswith(rejected["request_id"] + ".json")
    invoke(setup, "repair", "spool", "--resolve", name, "--reason", "duplicate")
    assert not (client.spool.rejected_dir / name).exists()
    assert {path.name: path.read_bytes() for path in client.journal.dir.glob("*.json")} == journal_before


def test_resolve_rejected_resumes_after_interrupted_unlink(setup, monkeypatch):
    env, _, store = setup
    state = Path(env["XDG_STATE_HOME"]) / "rrun"
    client = Client(state, InProcessTransport(store), {"kind": "script"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
    assert not client.write("project.register", {"project_id": "b" * 32, "key": "alpha"})["ok"]
    (source,) = client.spool.rejected_dir.glob("*.json")
    destination = client.spool.dir / "resolved" / source.name
    original_unlink = Path.unlink

    def interrupt_source_unlink(path, *args, **kwargs):
        if path == source:
            raise KeyboardInterrupt
        return original_unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", interrupt_source_unlink)
        with pytest.raises(KeyboardInterrupt):
            client.spool.resolve(source.name, "original reason", client.actor)
    before = destination.read_bytes()
    retry = invoke(setup, "repair", "spool", "--resolve", source.name, "--reason", "retry reason")
    assert retry["result"]["resolved"]["reason"] == "original reason"
    assert destination.read_bytes() == before
    assert not source.exists()


def test_local_client_uses_home_kind_policy(setup, monkeypatch):
    env, _, store = setup
    for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(name, env[name])
    write_config(env, values={"store": {"path": str(store)}, "kinds": {"production": {"suggest_clean_after_days": 5}}})
    reply = build_client(SimpleNamespace(actor=None)).query("kinds.effective", {})
    assert reply["result"]["kinds"]["production"]["suggest_clean_after_days"] == 5


def test_serve_returns_one_protocol_reply(setup):
    reply = _serve_request(setup, "store.hello")
    assert reply["ok"] and "schema" not in reply


def test_serve_uses_home_kind_policy(setup):
    env, _, store = setup
    write_config(env, values={"store": {"path": str(store)}, "kinds": {"production": {"suggest_clean_after_days": 5}}})
    reply = _serve_request(setup, "kinds.effective")
    assert reply["result"]["kinds"]["production"]["suggest_clean_after_days"] == 5


def _serve_request(setup, operation):
    import subprocess
    import sys

    env, repo, store = setup
    client = Client(Path(env["XDG_STATE_HOME"]) / "rrun", InProcessTransport(store), {"kind": "script"})
    request = client._request(operation, {})
    launcher = Path(__file__).resolve().parents[1] / "support/launcher.py"
    result = subprocess.run(
        [sys.executable, str(launcher), "rrun", "serve"],
        input=json.dumps(request) + "\n",
        env=env,
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0 and not result.stderr
    reply = json.loads(result.stdout)
    assert reply["ok"] and reply["request_id"] == request["request_id"]
    assert len(result.stdout.splitlines()) == 1
    return reply
