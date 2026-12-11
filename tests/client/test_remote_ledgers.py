# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Manage and use pinned ledgers across a private SSH connection."""

import json
import os
from pathlib import Path
import shlex
import shutil
import sqlite3
import sys
import time
import tomllib

import pytest

from rrun.client import Client
from rrun.client.transport import SSHStoreTransport
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import tool_env as isolated_env, write_config, write_site
from support.sshd import PrivateSSHServer


@pytest.fixture
def remote_home(prepared, tool_env, monkeypatch):  # noqa: F811
    repo, _, base = prepared
    managed = base / "managed"
    home_env = isolated_env(base / "standin-home")
    write_config(home_env, values={"store": {"path": str(base / "store"), "ledgers": str(managed)}})
    launch = shlex.join((sys.executable, str(Path(__file__).resolve().parents[1] / "support/launcher.py"), "rrun"))
    with PrivateSSHServer(base / "remote-sshd") as server:
        bin_dir = base / "bin"
        bin_dir.mkdir()
        ssh = bin_dir / "ssh"
        ssh.write_text(f'#!/bin/sh\nexec {shlex.join((shutil.which("ssh"), "-F", str(server.ssh_config)))} "$@"\n')
        ssh.chmod(0o755)
        rrun = bin_dir / "rrun"
        drop_create_reply = shlex.quote(str(base / "drop-create-reply"))
        rrun.write_text(
            "#!/bin/sh\n"
            f"if [ -f {drop_create_reply} ] && [ \"$1 $2 $3\" = '--json ledger create' ]; then\n"
            f'  {launch} "$@" > /dev/null\n'
            "  exit 86\nfi\n"
            f'if [ -f {shlex.quote(str(base / "old-home"))} ] && [ "$1" = serve ] && [ "$#" -gt 1 ]; then\n'
            "  shift\n  printf 'rrun: unrecognized arguments: %s\\n  fix: rrun --help\\n' \"$*\" >&2\n"
            "  exit 2\nfi\n"
            f'if [ "$1 $2" = "serve --existing-only" ] && [ -f {shlex.quote(str(base / "old-default"))} ]; then\n'
            "  printf 'rrun: unrecognized arguments: --existing-only\\n' >&2\n  exit 2\nfi\n"
            f'if [ "$1 $2" = "serve --existing-only" ] && [ -f {shlex.quote(str(base / "down-default"))} ]; then\n'
            "  printf 'default endpoint unavailable\\n' >&2\n  exit 255\nfi\n"
            f"if [ -f {shlex.quote(str(base / 'serve-stop'))} ]; then export RRUN_TEST=checkpoint=serve.committed; fi\n"
            f'exec {launch} "$@"\n'
        )
        rrun.chmod(0o755)
        forced = base / "force-rrun"
        values = {
            key: home_env[key] for key in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "TMPDIR") if key in home_env
        }
        values["PATH"] = str(bin_dir) + os.pathsep + os.environ["PATH"]
        exports = " ".join(f"{key}={shlex.quote(value)}" for key, value in values.items())
        forced.write_text(
            f'#!/bin/sh\nexport {exports}\ncd {shlex.quote(str(repo))}\nexec /bin/sh -c "$SSH_ORIGINAL_COMMAND"\n'
        )
        forced.chmod(0o755)
        key = server.authorized_keys.read_text()
        server.authorized_keys.write_text(f'command="{forced}" {key}')
        monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ["PATH"])
        write_config(tool_env, aliases={"test": "local"}, values={"store": {"home": "ledger-home"}})
        write_site(
            tool_env,
            "ledger-home",
            alias=server.alias,
            tables={"scheduler": {"driver": "slurm"}, "storage": {"root": str(base / "unused")}},
        )
        yield server, managed


def _cli(cwd, *args, env=None, code=0):
    reply = run_launched("rrun", [*args, "--json"], env=env, cwd=cwd)
    assert reply.returncode == code, reply.stdout + reply.stderr
    return json.loads(reply.stdout)["error" if code else "result"]


@pytest.mark.sshd
def test_remote_home_follows_pins_and_fetches(prepared, remote_home):  # noqa: F811
    repo, scheduler, base = prepared
    server, managed = remote_home
    prior = _cli(repo, "submit", "submit.toml")
    identity = _cli(repo, "ledger", "init", "--name", "weekly")
    assert identity["earlier_default_runs"] == 1
    store_id = identity["ledger"]["id"]
    store_path = managed / f"weekly-{store_id}"
    (repo / "rrun-project.toml").unlink()
    (repo / "run.sh").write_text('#!/bin/bash\nprintf result > "$DIR_RUN/output/result"\n')
    (repo / "submit.toml").write_text('kind="production"\nentrypoint="run.sh"\nexpect=["output/result"]\n')
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "bind remote ledger")
    _cli(repo, "ledger", "create", "daily")
    listed = _cli(repo, "ledger", "ls")
    assert [row["name"] for row in listed["items"]] == ["weekly", "daily"]
    current = _cli(repo, "submit", "submit.toml")
    second = {"RRUN_TEST_HOST_ID": "second-workstation", "XDG_STATE_HOME": str(base / "second-state")}
    assert _cli(repo, "show", current["run_id"], env=second)["run"]["run_id"] == current["run_id"]
    memory = Path(second["XDG_STATE_HOME"]) / "rrun" / "bound" / ("a" * 32)
    assert tomllib.loads(memory.read_text()) == identity["ledger"]
    watch = _cli(repo, "wait", current["run_id"], "--detach", "--deadline", "60s", "--poll", "0.2", env=second)
    scheduler.wait("slurm", current["jobs"][0]["id"], "COMPLETED")
    deadline = time.monotonic() + 60
    while True:
        row = _cli(base, "watch", "show", watch["watch_id"], env=second)
        if row["verdict"] is not None or time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    assert row["verdict"] == "done", row
    fetched = _cli(repo, "fetch", current["run_id"], env=second)
    assert (Path(fetched["destination"]) / "output" / "result").read_text() == "result"
    assert _cli(base, "--ledger", "weekly", "ls", "--all")["items"][0]["run_id"] == current["run_id"]

    bare_transport = SSHStoreTransport(server.alias, ssh_config=server.ssh_config)
    bare = Client(base / "bare-client", bare_transport, {"kind": "script"})
    assert bare.query("store.hello", {})["result"]["store_id"] != store_id
    assert _cli(repo, "--ledger", "default", "ls", "--all")["items"][0]["run_id"] == prior["run_id"]
    (base / "old-home").touch()
    old = _cli(repo, "ls", code=3)
    assert old["code"] == "store_too_old" and old["fix"] == "upgrade rrun on ledger-home"
    (base / "old-home").unlink()
    with sqlite3.connect(store_path / "store.sqlite3") as connection:
        connection.execute("UPDATE meta SET store_id = ?", ("b" * 32,))
    for args in (("ls",), ("repair", "replay"), ("--ledger", "weekly", "store", "stats")):
        assert _cli(repo, *args, code=3)["code"] == "ledger_mismatch"


@pytest.mark.sshd
def test_optional_remote_default_reads_use_existing_only(prepared, remote_home):  # noqa: F811
    repo, _, base = prepared
    prior = _cli(repo, "submit", "submit.toml")
    _cli(repo, "ledger", "init", "--name", "weekly")
    (repo / "rrun-project.toml").unlink()
    result = _cli(repo, "ls", "--all")
    assert [(row["ledger"], row["run_id"]) for row in result["items"]] == [("default", prior["run_id"])]
    assert _cli(repo, "show", prior["run_id"])["ledger"] == "default"

    default = base / "store"
    default.rename(base / "former-default")
    assert _cli(repo, "ls", "--all") == {"items": [], "cursor": None}
    assert [row["ledger"] for row in _cli(repo, "summary")["items"]] == ["weekly"]
    assert not default.exists()
    for condition, code in (("old-default", "store_too_old"), ("down-default", "store_unreachable")):
        fault = base / condition
        fault.touch()
        result = _cli(repo, "ls", "--all")
        assert result["items"] == []
        (skipped,) = result["skipped"]
        assert skipped["ledger"] == "default" and skipped["code"] == code
        if code == "store_too_old":
            assert skipped["fix"] == "upgrade rrun on ledger-home"
        assert not default.exists()
        fault.unlink()


@pytest.mark.sshd
def test_lost_remote_creation_recovers_by_id_and_checks_foreign_spool(prepared, remote_home):  # noqa: F811
    repo, _, base = prepared
    _, managed = remote_home
    project_file = repo / "rrun-project.toml"
    before = project_file.read_bytes()
    fault = base / "drop-create-reply"
    fault.touch()
    first = _cli(repo, "ledger", "init", "--name", "custom", code=4)
    assert first["code"] == "store_unreachable"
    assert project_file.read_bytes() == before and not (repo / ".rrun/project.toml").exists()
    fault.unlink()
    again = _cli(repo, "ledger", "init", "--name", "custom", code=2)
    assert "already taken" in again["message"]
    (row,) = _cli(repo, "ledger", "ls")["items"]
    completed = _cli(repo, "ledger", "init", "--store-id", row["id"])
    assert completed["ledger"] == {"name": "custom", "id": row["id"]}
    project_file.unlink()

    other = base / "other"
    other.mkdir()
    git(other, "init", "-q")
    (other / "rrun-project.toml").write_text('schema=1\n[project]\nkey="other"\nid="' + "b" * 32 + '"\n')
    candidate = _cli(other, "ledger", "create", "spooled")["ledger"]
    interrupted = run_launched(
        "rrun",
        ["ledger", "init", "--join", "spooled"],
        cwd=other,
        env={"RRUN_TEST": "checkpoint=client.spooled"},
    )
    assert interrupted.returncode == 86, interrupted.stdout + interrupted.stderr
    allowed = _cli(repo, "ledger", "unbind")
    assert allowed["ledger"] == completed["ledger"]
    refused = _cli(repo, "ledger", "init", "--store-id", candidate["id"], code=2)
    assert "already holds another project" in refused["message"]
    assert "ledger" not in tomllib.loads((repo / ".rrun/project.toml").read_text())
    with sqlite3.connect(managed / f"spooled-{candidate['id']}" / "store.sqlite3") as connection:
        assert connection.execute("SELECT project_id FROM projects").fetchall() == [("b" * 32,)]


@pytest.mark.sshd
def test_serve_committed_over_remote_managed_ledger(prepared, remote_home):  # noqa: F811
    repo, _, base = prepared
    server, managed = remote_home
    identity = _cli(repo, "ledger", "create", "commit-probe")["ledger"]
    store_path = managed / f"commit-probe-{identity['id']}"
    transport = SSHStoreTransport(server.alias, ledger="commit-probe", store_id=identity["id"])
    client = Client(base / "interrupted-client", transport, {"kind": "script"})
    fault = base / "serve-stop"
    fault.touch()
    reply = client.write("project.register", {"project_id": "d" * 32, "key": "committed"})
    assert reply["error"]["code"] == "write_spooled"
    assert len(client.spool.pending()) == 1
    fault.unlink()
    report = client.flush()
    repeated_reply = report.results[reply["request_id"]][1]
    assert report.remaining == 0 and repeated_reply["result"]["created"] is True
    with Store(store_path, expected_store_id=identity["id"]) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 1
    assert len(list(client.journal.entries())) == 1

    default = base / "store"
    default.rename(base / "retired-default")
    existing = SSHStoreTransport(server.alias, existing_only=True)
    client = Client(base / "existing-only", existing, {"kind": "script"})
    assert client.query("store.hello", {})["error"]["code"] == "ledger_missing"
    assert not default.exists()
