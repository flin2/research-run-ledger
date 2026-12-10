# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Command contracts through the two-workstation launcher."""

import io
import json
import os
import pwd
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from conventions.test_conventions import _valid_envelope
from rrun.cli import main
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands.admin import build_client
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
    file = repo / "rrun-project.toml"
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
    file = repo / "rrun-project.toml"
    file.write_text(file.read_text().replace('retrieval_root = "runs"\n', ""))

    def setting():
        values = invoke(setup, "config", "show", "--site", "cluster1")["result"]["settings"]
        return next(item for item in values if item["key"] == "defaults.retrieval_root")

    assert setting() == {"key": "defaults.retrieval_root", "value": "runs", "source": "default"}
    file.write_text(file.read_text() + 'retrieval_root = "runs"\n')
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
    assert (repo / "rrun-project.toml").exists()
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
