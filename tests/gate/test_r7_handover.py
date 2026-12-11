# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise handover and refusals using two separately configured workstations."""

from argparse import Namespace
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import shutil
import socket
import sqlite3
import time
import uuid

import pytest

from gate.test_r2_loop import call
from gate.test_r7_home_ops import layout
from gate.test_r7_in_project import _bind, _commit, _launch, _sql
from rrun.commands.admin import build_client
from rrun.store.handover import Handover
from rrun.store.schema import format_time
from datetime import datetime, timezone
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.relay import StandInRelay
from support.sites import tool_env as workstation_env, write_config


def _client():
    return build_client(Namespace(ledger=None, actor=None))


def _project_args(char, name):
    return {"project_id": uuid.uuid5(uuid.NAMESPACE_OID, char).hex, "key": name}


def _write(client, char, name):
    reply = client.write("project.register", _project_args(char, name))
    assert reply["ok"], reply
    return reply


def write_at_checkpoint(args):
    """Run the real client in a process that can stop with an open store."""
    _write(_client(), *args)
    return 0


def _deliver_database(source, destination):
    temporary = destination.parent / "incoming"
    shutil.copyfile(source, temporary)
    temporary.replace(destination)


@pytest.fixture
def desks(prepared, capsys, tool_env, monkeypatch):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    _, _, backups = layout(base, tool_env, config={"retention": {"journal_days": 1}})
    backups.mkdir()
    _, root = _bind(capsys, repo)
    second = workstation_env(base / "second-workstation")
    second["RRUN_TEST_HOST_ID"] = "second-workstation"
    clone = base / "second-checkout"
    git(base, "clone", "-q", str(repo), str(clone))
    second_root = clone / root.relative_to(repo)
    shutil.copytree(root, second_root)
    write_config(second, aliases={"test": "local"}, values={"backup": {"targets": [f"dir:{backups}"]}})
    return repo, root, clone, second_root, second, scheduler


def test_divergence_after_retention_and_explicit_acceptance(desks, capsys):
    repo, root, _, second_root, _, _ = desks
    database = root / "store.sqlite3"
    client = _client()
    later = _write(client, "a", "later")
    call(capsys, 0, "backup", "create")
    for path in client.journal.dir.glob("*.json"):
        entry = json.loads(path.read_text())
        entry["acknowledged_at"] = format_time(datetime(2000, 1, 1, tzinfo=timezone.utc))
        path.write_text(json.dumps(entry))
    pruned = call(capsys, 0, "retention", "apply")["result"]["journal"]
    assert pruned["count"] > 0 and not client.journal.entries()
    last = client.state_dir / "last-write.json"
    assert json.loads(last.read_text()) == {"request_id": later["request_id"], "commit_seq": later["commit_seq"]}

    _deliver_database(second_root / database.name, database)
    spooled = client.write("project.register", _project_args("b", "spooled"))
    assert spooled["error"]["code"] == "ledger_diverged"
    registered = client.register("project.register", _project_args("c", "registered"))
    assert registered["error"]["code"] == "ledger_diverged"
    for command in (("backup", "create"), ("retention", "apply"), ("reconcile", "--site", "test")):
        assert call(capsys, 3, *command)["error"]["code"] == "ledger_diverged"
    assert _sql(root, "SELECT key FROM projects ORDER BY key") == [("proj",)]

    assert call(capsys, 2, "repair", "diverged", "--reason", "older copy selected")["error"]["code"] == "usage"
    result = call(capsys, 0, "repair", "diverged", "--accept", "--reason", "older copy selected")["result"]
    parked = Path(result["saved_dir"])
    assert parked.parent == client.state_dir and parked.name.startswith("diverged-")
    assert json.loads((parked / "accept.json").read_text()) == result
    assert result["reason"] == "older copy selected" and result["previous_write"]["request_id"] == later["request_id"]
    assert (parked / "journal").is_dir()
    assert any(path.name.endswith(f"{spooled['request_id']}.json") for path in (parked / "spool").iterdir())
    assert any(path.name.endswith(f"{registered['request_id']}.json") for path in (parked / "register").iterdir())
    assert _write(client, "d", "accepted")["ok"]
    assert _sql(root, "SELECT key FROM projects ORDER BY key") == [("accepted",), ("proj",)]
    help_result = run_launched("rrun", ["repair", "diverged", "--help"], cwd=repo)
    assert help_result.returncode == 0 and "--accept --reason" in help_result.stdout


@pytest.mark.parametrize("named", [False, True], ids=["implicit", "named"])
@pytest.mark.parametrize("remote", [False, pytest.param(True, marks=pytest.mark.rclone)], ids=["dir", "rclone"])
def test_restore_and_replay_remain_available_after_refusal(
    desks, capsys, tool_env, tmp_path, monkeypatch, named, remote
):
    _, root, _, second_root, _, _ = desks
    if remote:
        relay = StandInRelay(tmp_path / "relay", "plain")
        monkeypatch.setenv("RCLONE_CONFIG", str(relay.config))
        layout(tmp_path, tool_env, targets=["rclone:" + relay.remote])
    client = _client()
    _write(client, "snapshot", "backed-up")
    backup = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    later = _write(client, "a", "later")
    _deliver_database(second_root / "store.sqlite3", root / "store.sqlite3")
    assert client.lease("observe.lock", {"site": "test", "holder": "holder"})["error"]["code"] == "ledger_diverged"
    args = [backup["name"]] if named else []
    restored = call(capsys, 0, "restore", *args, "--store-id", client.ledger.expected_store_id)["result"]
    assert (restored["backup"], restored["restored_commit_seq"]) == (backup["name"], backup["commit_seq"])
    assert _sql(root, "SELECT key FROM projects WHERE key = 'backed-up'") == [("backed-up",)]
    call(capsys, 0, "repair", "replay")
    assert _sql(root, "SELECT commit_seq FROM requests WHERE request_id = ?", (later["request_id"],)) == [
        (later["commit_seq"],)
    ]
    call(capsys, 0, "repair", "replay", "--close", "--reason", "Restored and replayed")
    _write(client, "b", "after-restore")


def test_discovery_respects_verified_and_excluded_backup_records(desks, capsys, tmp_path, tool_env):
    _, root, _, _, _, _ = desks
    recorded, unknown, pruned, unverified = [
        call(capsys, 0, "backup", "create")["result"]["targets"][0]["name"] for _ in range(4)
    ]
    _sql(root, "DELETE FROM backups WHERE name = ?", (unknown,))
    _sql(root, "UPDATE backups SET pruned_at = created_at WHERE name = ?", (pruned,))
    _sql(root, "UPDATE backups SET verified_at = NULL WHERE name = ?", (unverified,))

    original, extra = tmp_path / "backups", tmp_path / "extra"
    mapped = Path("ledgers") / root.name
    (extra / mapped).mkdir(parents=True)
    duplicate = extra / mapped / unknown
    shutil.copyfile(original / mapped / unknown, duplicate)
    layout(tmp_path, tool_env, targets=[f"dir:{extra}", f"dir:{original}"])
    restored = call(capsys, 0, "restore", "--to", str(tmp_path / "recorded"))["result"]
    assert restored["backup"] == recorded
    assert "ambiguous" in call(capsys, 3, "restore", unknown)["error"]["message"]
    duplicate.unlink()

    for excluded in (pruned, unverified):
        assert call(capsys, 3, "restore", excluded)["error"]["code"] == "restore_failed"
    _sql(root, "UPDATE backups SET pruned_at = created_at WHERE name = ?", (recorded,))
    assert call(capsys, 0, "restore")["result"]["backup"] == unknown


def test_retry_replay_close_after_commit_before_reply(desks, capsys):
    repo, root, _, second_root, _, _ = desks
    client = _client()
    backup_row = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    backup = str(Path(backup_row["target"].removeprefix("dir:")) / backup_row["name"])
    _write(client, "a", "first-lost")
    later = _write(client, "b", "second-lost")
    _deliver_database(second_root / "store.sqlite3", root / "store.sqlite3")
    call(capsys, 0, "restore", backup, "--store-id", client.ledger.expected_store_id)
    _launch(
        repo,
        "repair",
        "replay",
        "--close",
        "--reason",
        "I accept the missing writes",
        env={"RRUN_TEST": "checkpoint=serve.committed"},
        status=86,
    )
    (envelope,) = (client.state_dir / "register").glob("*.json")
    call(capsys, 0, "repair", "spool", "--resolve", envelope.name, "--reason", "Resume the interrupted close")
    close = json.loads((client.state_dir / "last-write.json").read_text())
    assert close["commit_seq"] < later["commit_seq"]
    assert _sql(root, "SELECT operation FROM requests WHERE request_id = ?", (close["request_id"],)) == [
        ("replay.close",)
    ]
    _write(client, "c", "after-close")


@pytest.mark.parametrize(
    "filename, content",
    [
        ("store (Example's conflicted copy 2026-12-10).sqlite3", b"SQLite format 3\0"),
        ("store.sqlite3-wal (Example's conflicted copy 2026-12-10)", b""),
        ("renamed-file", b"SQLite format 3\0"),
        ("moved-sidecar", b"7\x7f\x06\x83"),
    ],
)
def test_provider_conflict_names_and_sqlite_headers(desks, capsys, filename, content):
    _, root, _, _, _, _ = desks
    clash = root / filename
    clash.write_bytes(content)
    assert call(capsys, 3, "events")["error"]["code"] == "ledger_conflict"
    assert call(capsys, 3, "ledger", "ls")["error"]["code"] == "ledger_conflict"
    assert clash.read_bytes() == content
    clash.unlink()
    call(capsys, 0, "events")


@pytest.mark.parametrize("interrupted", [False, True])
def test_folding_wal_preserves_commits_when_copying_directory(desks, capsys, interrupted):
    repo, root, clone, second_root, second, _ = desks
    database = root / "store.sqlite3"
    wal = root / "store.sqlite3-wal"
    client = _client()
    if interrupted:
        process = run_launched(
            "gate.test_r7_handover:write_at_checkpoint",
            ["a", "wal"],
            env={"RRUN_TEST": "checkpoint=serve.committed"},
            cwd=repo,
        )
        assert process.returncode == 86, process.stdout + process.stderr
    else:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as reader:
            reader.execute("BEGIN")
            reader.execute("SELECT key FROM projects").fetchall()
            _write(client, "a", "wal")
            assert wal.stat().st_size > 0
            active = call(capsys, 0, "ledger", "ls")["result"]["items"][0]
            assert active["wal_remaining"] and not active["settled"]
    assert wal.stat().st_size > 0
    settled = call(capsys, 0, "ledger", "ls")["result"]["items"][0]
    assert settled["settled"] and settled["wal_folded"] and not settled["wal_remaining"]
    shutil.rmtree(second_root)
    shutil.copytree(root, second_root)
    projects = _sql(second_root, "SELECT key FROM projects ORDER BY key")
    assert projects == [("proj",), ("wal",)]
    _launch(clone, "events", env=second)


def test_quick_check_once_per_foreign_latest_and_duplicate_acknowledgement(desks, monkeypatch):
    _, root, clone, second_root, second, _ = desks
    local = _client()
    remote = run_launched("gate.test_r7_handover:write_at_checkpoint", ["a", "foreign"], cwd=clone, env=second)
    assert remote.returncode == 0, remote.stdout + remote.stderr
    _deliver_database(second_root / "store.sqlite3", root / "store.sqlite3")

    calls = []
    original = Handover.quick_check

    def checked(connection):
        calls.append(True)
        original(connection)

    monkeypatch.setattr(Handover, "quick_check", staticmethod(checked))
    lease = {"site": "test", "holder": "holder"}
    assert local.lease("observe.lock", lease)["ok"]
    assert local.lease("observe.lock", {**lease, "action": "renew"})["ok"]
    assert local.lease("observe.lock", {**lease, "action": "release"})["ok"]
    assert calls == [True]
    remote = run_launched("gate.test_r7_handover:write_at_checkpoint", ["b", "foreign-again"], cwd=clone, env=second)
    assert remote.returncode == 0, remote.stdout + remote.stderr
    _deliver_database(second_root / "store.sqlite3", root / "store.sqlite3")
    assert local.lease("observe.lock", lease)["ok"]
    assert calls == [True, True]

    envelope = local._request("project.register", _project_args("c", "older"))
    older = local.transport.send(envelope)
    assert older["ok"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        replies = list(pool.map(lambda pair: _write(local, *pair), (("d", "one"), ("e", "two"), ("f", "three"))))
    latest = max(replies, key=lambda reply: reply["commit_seq"])
    assert local.transport.send(envelope) == older
    mark = json.loads((local.state_dir / "last-write.json").read_text())
    assert mark == {"request_id": latest["request_id"], "commit_seq": latest["commit_seq"]}


def _when(path, predicate):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        saved = json.loads(path.read_text())
        if predicate(saved):
            return saved
        time.sleep(0.05)
    pytest.fail(f"waiter did not reach its expected state: {saved}")


def test_replacement_is_refused_inside_a_live_waiter(desks, capsys):
    repo, root, _, second_root, _, scheduler = desks
    script = repo / "run.sh"
    release = repo / "release-job"
    script.write_text(f'#!/bin/bash\nwhile [[ ! -e "{release}" ]]; do sleep .1; done\n')
    _commit(repo, "Keep the test job running until the handover check")
    run = call(capsys, 0, "submit", "submit.toml")["result"]
    database = root / "store.sqlite3"
    _deliver_database(database, second_root / database.name)
    client = _client()
    wait = _launch(repo, "wait", run["run_id"], "--deadline", "18s", "--poll", "2", "--detach")["result"]
    watch_id = wait["watch_id"]
    watch_file = client.state_dir.parents[1] / "watches" / f"{watch_id}.json"
    try:
        _when(watch_file, lambda record: record.get("last_observation") is not None)
        listed = call(capsys, 0, "ledger", "ls")["result"]["items"][0]
        assert not listed["settled"] and listed["active_waiters"] == [watch_id]
        _write(client, "a", "additional")
        _deliver_database(second_root / database.name, database)
        release.touch()
        ended = _when(watch_file, lambda record: record.get("verdict") is not None)
        assert ended["error"]["code"] == "ledger_diverged"
        assert _sql(root, "SELECT key FROM projects ORDER BY key") == [("proj",)]
    finally:
        release.touch()
        if json.loads(watch_file.read_text())["verdict"] is None:
            call(capsys, 0, "watch", "stop", watch_id)
        scheduler.wait("slurm", run["jobs"][0]["id"], "COMPLETED")


def test_no_checks_for_default_or_managed_ledgers(prepared, capsys):  # noqa: F811
    default_client = _client()
    _write(default_client, "a", "first")
    call(capsys, 0, "ledger", "init")
    (Path.cwd() / "rrun-project.toml").unlink()
    managed_client = _client()
    for client in (default_client, managed_client):
        root = client.ledger.path
        (root / "conflict.sqlite3").write_bytes(b"SQLite format 3\0")
        fake = client.state_dir / "last-write.json"
        fake.write_text('{"request_id":"absent","commit_seq":999}\n')
        _write(client, "b", "second")
        assert json.loads(fake.read_text())["commit_seq"] == 999
        assert not (client.state_dir / "last-quick-check.json").exists()
    row = call(capsys, 0, "ledger", "ls")["result"]["items"][0]
    assert "settled" not in row and "active_waiters" not in row


def test_forked_registration_at_backup_cutoff_is_reported_lost(desks, capsys):
    _, root, clone, _, second, _ = desks
    local = _client()
    lost = _write(local, "a", "only-local")
    remote = run_launched("gate.test_r7_handover:write_at_checkpoint", ["b", "only-remote"], cwd=clone, env=second)
    assert remote.returncode == 0, remote.stdout + remote.stderr
    row = _launch(clone, "backup", "create", env=second)["result"]["targets"][0]
    assert row["commit_seq"] == lost["commit_seq"]
    selected = str(Path(row["target"][4:]) / row["name"])
    call(capsys, 0, "restore", selected)
    result = call(capsys, 3, "repair", "replay")["result"]
    assert not any(entry["request_id"] == lost["request_id"] for entry in result["already_present"])
    assert [entry["request_id"] for entry in result["refused"]] == [lost["request_id"]]
    call(capsys, 0, "repair", "replay", "--close", "--reason", "accept the missing local registration")
    _write(local, "c", "after-close")
    assert _sql(root, "SELECT key FROM projects ORDER BY key") == [("after-close",), ("only-remote",), ("proj",)]


@pytest.mark.parametrize("staging", ["intact", "missing", "wrong-copy"])
def test_interrupted_in_project_restore_installs_selected_backup(desks, capsys, monkeypatch, staging):
    from rrun.store import maintenance

    _, root, _, _, _, _ = desks
    row = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    selected = str(Path(row["target"][4:]) / row["name"])
    _write(_client(), "a", "later")
    write_marker = maintenance._write_marker

    def interrupted(path, marker):
        write_marker(path, marker)
        if marker["phase"] == "pre_restore_copied":
            raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_write_marker", interrupted)
        call(capsys, 130, "restore", selected)
    staged = root / ".installing.sqlite3"
    assert staged.is_file()
    error = call(capsys, 4, "events")["error"]
    assert error["code"] == "maintenance" and "rrun restore" in error["fix"]
    if staging == "missing":
        staged.unlink()
    elif staging == "wrong-copy":
        shutil.copyfile(root / "store.sqlite3", staged)
    result = call(capsys, 0, "restore", selected)["result"]
    assert result["restored_commit_seq"] == row["commit_seq"]
    assert _sql(root, "SELECT key FROM projects") == [("proj",)]


def test_pending_divergence_acceptance_blocks_live_restore(desks, capsys, monkeypatch):
    from rrun.store import handover

    _, root, _, second_root, _, _ = desks
    client = _client()
    row = call(capsys, 0, "backup", "create")["result"]["targets"][0]
    selected = str(Path(row["target"][4:]) / row["name"])
    _write(client, "a", "later")
    _deliver_database(second_root / "store.sqlite3", root / "store.sqlite3")
    original = handover.atomic_json

    def interrupted(path, value):
        original(path, value)
        if path.name == "divergence-repair.json":
            raise KeyboardInterrupt

    accept = ("repair", "diverged", "--accept", "--reason", "accept older copy")
    with monkeypatch.context() as patch:
        patch.setattr(handover, "atomic_json", interrupted)
        call(capsys, 130, *accept)
    error = call(capsys, 3, "restore", selected)["error"]
    assert error["code"] == "ledger_diverged" and "repair diverged" in error["fix"]
    assert not (root / ".rrun-restore").exists()
    call(capsys, 0, *accept)
    call(capsys, 0, "restore", selected)
    call(capsys, 0, "repair", "replay", "--close", "--reason", "restored after acceptance")


def test_stopped_mcp_waiter_is_active_until_observation_drains(desks, capsys, monkeypatch):
    from threading import Event
    from rrun.commands import wait
    from rrun.mcp import tools

    repo, root, _, _, _, scheduler = desks
    submitted = call(capsys, 0, "submit", "submit.toml")["result"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    entered, release = Event(), Event()
    original = wait._poll

    def pause(*args):
        entered.set()
        assert release.wait(20)
        return original(*args)

    monkeypatch.setattr(wait, "_poll", pause)
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(tools.call, "wait", {"items": [submitted["run_id"]], "timeout": 30, "poll": 0.2}, None)
        try:
            assert entered.wait(10)
            (watch,) = _launch(repo, "watch", "ls")["result"]["items"]
            stopped = _launch(repo, "watch", "stop", watch["id"])["result"]
            assert stopped["verdict"] == "stopped" and not stopped["alive"] and "owner_active" not in stopped
            listed = _launch(repo, "ledger", "ls")["result"]["items"][0]
            assert listed["active_waiters"] == [watch["id"]] and not listed["settled"]
            before = _sql(root, "SELECT max(commit_seq) FROM requests")
        finally:
            release.set()
        assert waiting.result(15)["structuredContent"]["error"]["code"] == "wait_stopped"
    assert _sql(root, "SELECT max(commit_seq) FROM requests") > before
    settled = call(capsys, 0, "ledger", "ls")["result"]["items"][0]
    assert settled["settled"] and not settled["active_waiters"]
