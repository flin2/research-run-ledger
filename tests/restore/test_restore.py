# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import sqlite3
from pathlib import Path

import pytest

from rrun.store import Store
from support.launcher import run_launched
from support.sites import tool_env, write_config


def invoke(env, *args):
    result = run_launched("rrun", [*args, "--json"], env=env)
    return result.returncode, json.loads(result.stdout)


def test_restore_to_and_verify_leave_live_database_unchanged(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    with Store(root):
        pass
    code, backup = invoke(env, "backup", "create")
    assert code == 0
    name = backup["result"]["targets"][0]["name"]
    before = (root / "store.sqlite3").read_bytes()
    code, result = invoke(env, "restore", "--to", str(tmp_path / "restored"))
    assert code == 0
    assert result["result"]["backup"] == name
    assert result["result"]["commit_seq"] == 0
    assert (root / "store.sqlite3").read_bytes() == before
    code, result = invoke(env, "backup", "verify", name)
    assert code == 0 and result["result"]["verified"]
    assert (root / "store.sqlite3").read_bytes() == before


def test_restore_rejects_invalid_backup_without_touching_live(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    with Store(root):
        pass
    code, backup = invoke(env, "backup", "create")
    assert code == 0
    name = backup["result"]["targets"][0]["name"]
    connection = sqlite3.connect(target / name)
    with connection:
        connection.execute("UPDATE meta SET schema_version = 999")
    connection.close()
    before = (root / "store.sqlite3").read_bytes()
    code, result = invoke(env, "restore", "--to", str(tmp_path / "restored"))
    assert code == 3 and result["error"]["code"] == "restore_failed"
    assert not (tmp_path / "restored").exists()
    assert (root / "store.sqlite3").read_bytes() == before
    code, result = invoke(env, "backup", "verify")
    assert code == 3 and result["error"]["code"] == "restore_failed"


def test_restore_copies_and_verifies_manifests(tmp_path):
    from rrun.client import Client, InProcessTransport
    from rrun.endpoint.manifest import encode_manifest, manifest_digest

    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    entries = [{"path": "out", "type": "file", "size": 1, "sha256": "a" * 64, "exec": False}]
    data = encode_manifest(entries)
    digest = manifest_digest(entries)
    client = Client(tmp_path / "client", InProcessTransport(root), {"kind": "person", "user": "alice"})
    assert client.upload_manifest(data)["ok"]
    assert invoke(env, "backup", "create")[0] == 0
    code, _ = invoke(env, "restore", "--to", str(tmp_path / "restored"))
    assert code == 0
    relative = "manifests/{}/{}.jsonl.gz".format(digest[:2], digest)
    assert (tmp_path / "restored" / relative).read_bytes() == data
    (target / relative).unlink()
    code, result = invoke(env, "backup", "verify")
    assert code == 3 and result["error"]["code"] == "restore_failed"


def test_live_restore_checkpoint_and_resume(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    with Store(root):
        pass
    assert invoke(env, "backup", "create")[0] == 0
    before = (root / "store.sqlite3").read_bytes()
    stopped = run_launched("rrun", ["restore", "--json"], env=dict(env, RRUN_TEST="checkpoint=restore.paused"))
    assert stopped.returncode == 86
    assert (root / "store.sqlite3").read_bytes() == before
    code, result = invoke(env, "restore")
    assert code == 0
    assert result["result"]["restored_commit_seq"] == 0
    assert result["result"]["pre_restore"]
    assert (root / "pre-restore").is_dir()
    with sqlite3.connect(root / "store.sqlite3") as connection:
        assert connection.execute("SELECT count(*) FROM replay_window WHERE closed_at IS NULL").fetchone()[0] == 1


def test_failed_install_leaves_live_store_usable(tmp_path, monkeypatch):
    from rrun.client import Client, InProcessTransport
    from rrun.store.backup import create_dir_backup
    from rrun.store.restore import restore_live

    root, target = tmp_path / "store", "dir:" + str(tmp_path / "backups")
    Path(target[4:]).mkdir()
    with Store(root):
        create_dir_backup(root, target)
    before = (root / "store.sqlite3").read_bytes()

    def fail(*args):
        raise OSError("failed before installation")

    monkeypatch.setattr("rrun.store.maintenance._stage_database", fail)
    with pytest.raises(OSError, match="failed before installation"):
        restore_live(root, [target])
    assert (root / "store.sqlite3").read_bytes() == before
    client = Client(tmp_path / "client", InProcessTransport(root), {"kind": "person", "user": "alice"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]


def test_restorable_point_names_missing_manifest_and_missing_sequence(tmp_path):
    from rrun.client import Client, InProcessTransport
    from rrun.endpoint.manifest import encode_manifest, manifest_digest
    from rrun.store.restore import restorable_point

    root, state = tmp_path / "store", tmp_path / "client"
    client = Client(state, InProcessTransport(root), {"kind": "person", "user": "alice"})
    data = [{"path": "out", "type": "file", "size": 1, "sha256": "a" * 64, "exec": False}]
    digest = manifest_digest(data)
    assert client.upload_manifest(encode_manifest(data))["ok"]
    assert restorable_point(root, state, [], 0)["latest_restorable_commit_seq"] == 1
    relative = "manifests/{}/{}.jsonl.gz".format(digest[:2], digest)
    (root / relative).unlink()
    (state / relative).unlink()
    point = restorable_point(root, state, [], 0)
    assert point["latest_restorable_commit_seq"] == 0
    assert point["gaps"][0]["digest"] == digest
    assert point["gaps"][0]["reason"] == "manifest_missing"


def test_older_restore_refuses_a_write_a_previous_close_declared_lost(tmp_path, monkeypatch):
    from contextlib import closing

    from rrun.client import Client, InProcessTransport, replay
    from rrun.client import client as client_module
    from rrun.store.maintenance import install_database

    root, source = tmp_path / "store", tmp_path / "backup.sqlite3"
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    client_a = Client(tmp_path / "state-a", InProcessTransport(root), {"kind": "person", "user": "alice"})
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-b")
    client_b = Client(tmp_path / "state-b", InProcessTransport(root), {"kind": "person", "user": "bob"})
    with Store(root) as store:
        with closing(sqlite3.connect(source)) as destination:
            store.connection.backup(destination)
        assert client_a.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["commit_seq"] == 1
        assert client_a.write("project.register", {"project_id": "b" * 32, "key": "bravo"})["commit_seq"] == 2
        install_database(store, source)
        first = client_b.close_replay("client A is absent")
        assert first["commit_seq"] == 1 and first["result"]["never_replayed"] == []
        redo = client_b.write("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert redo["commit_seq"] == 2
        install_database(store, source)
        lost = replay(client_a)
        assert lost["history_available"] is True
        assert [item["code"] for item in lost["refused"]] == ["replay_previously_skipped"] * 2
        assert lost["refused"][0]["details"]["declaring_window"]["reason"] == "client A is absent"
        assert client_b.query("replay.status", {})["result"]["missing_commit_seqs"] == [1, 2]
        recovered = replay(client_b)
        assert [entry["reply"] for entry in recovered["applied"]] == [first, redo]
        assert [row[0] for row in store.connection.execute("SELECT project_id FROM projects")] == ["a" * 32]
        assert client_b.close_replay("both journals checked")["result"]["never_replayed"] == []


def test_missing_pre_restore_database_reports_history_unavailable(tmp_path):
    from contextlib import closing

    from rrun.client import Client, InProcessTransport, replay
    from rrun.store.maintenance import install_database

    root, source = tmp_path / "store", tmp_path / "backup.sqlite3"
    with Store(root) as store:
        with closing(sqlite3.connect(source)) as destination:
            store.connection.backup(destination)
    (root / "store.sqlite3").unlink()
    install_database(root, source, allow_other_store=True)
    client = Client(tmp_path / "client", InProcessTransport(root), {"kind": "person", "user": "alice"})
    assert replay(client)["history_available"] is False


def test_replay_protocol_accepts_old_entries_and_optional_window_stamp(tmp_path):
    from rrun.client import Client, InProcessTransport
    from rrun.store.protocol import validate_request
    from rrun.store.schema import format_time

    client = Client(tmp_path / "client", InProcessTransport(tmp_path / "store"), {"kind": "person", "user": "alice"})
    request = client._request("replay.close", {"reason": "done"})
    reply = {"protocol": 1, "request_id": request["request_id"], "ok": True, "result": {}, "commit_seq": 1}
    request["replay"] = {"commit_seq": 1, "reply": reply}
    assert validate_request(request) == request
    stamp = format_time()
    request["replay"]["replay_window"] = stamp
    reply["replay_window"] = stamp
    assert validate_request(request) == request


def test_live_restore_and_two_client_replay_reproduces_each_run(tmp_path, monkeypatch):
    from rrun.client import Client, InProcessTransport, replay
    from rrun.client import client as client_module
    from rrun.store.backup import create_dir_backup
    from rrun.store.restore import restore_live
    from rrun.store.schema import format_time

    root, target = tmp_path / "store", "dir:" + str(tmp_path / "backups")
    Path(target[4:]).mkdir()
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    a = Client(tmp_path / "state-a", InProcessTransport(root), {"kind": "person", "user": "alice"})
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-b")
    b = Client(tmp_path / "state-b", InProcessTransport(root), {"kind": "person", "user": "bob"})
    runs = ["alpha/20261205T1200Z-abcdef", "alpha/20261205T1201Z-abcdef"]
    with Store(root) as store:
        assert a.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
        actor = store.connection.execute("SELECT registered_by FROM projects").fetchone()[0]
        now = format_time()
        for run in runs:
            store.connection.execute(
                "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
                "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
                "VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
                (run, "a" * 32, run.split("/")[1], now, actor, now, now, now, now, now),
            )
        create_dir_backup(root, target)
        assert b.write("run.takeover", {"run_id": runs[0], "reason": "first"})["ok"]
        assert a.write("run.takeover", {"run_id": runs[1], "reason": "second"})["ok"]
        assert b.write("run.takeover", {"run_id": runs[1], "reason": "third"})["ok"]
        before = [tuple(row) for row in store.connection.execute("SELECT * FROM runs ORDER BY run_id")]
    restore_live(root, [target])
    assert replay(a)["held"]
    replay(b)
    replay(a)
    replay(b)
    with Store(root) as store:
        after = [tuple(row) for row in store.connection.execute("SELECT * FROM runs ORDER BY run_id")]
    assert after == before


def test_restore_explicit_backup_when_live_database_is_missing(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    with Store(root):
        pass
    code, backup = invoke(env, "backup", "create")
    assert code == 0
    name = backup["result"]["targets"][0]["name"]
    (root / "store.sqlite3").unlink()
    code, result = invoke(env, "restore", str(target / name))
    assert code == 0
    assert result["result"]["pre_restore"] is None


@pytest.mark.parametrize("unreadable", [False, True], ids=["missing", "unreadable"])
def test_live_restore_discovers_directory_backup(tmp_path, unreadable):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    unavailable = "dir:" + str(tmp_path / "unavailable")
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    assert invoke(env, "backup", "create")[0] == 0
    code, backup = invoke(env, "backup", "create")
    assert code == 0
    name = backup["result"]["targets"][0]["name"]
    database = root / "store.sqlite3"
    if unreadable:
        database.write_bytes(b"unreadable")
    else:
        database.unlink()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": [unavailable, "dir:" + str(target)]}})
    code, result = invoke(env, "restore")
    assert code == 0, result
    assert result["result"]["backup"] == name
    previous = result["result"]["pre_restore"]
    if unreadable:
        assert Path(previous).read_bytes() == b"unreadable"
    else:
        assert previous is None


@pytest.mark.rclone
def test_live_restore_discovers_rclone_backup_and_manifest(tmp_path):
    from support.relay import StandInRelay

    from rrun.client import Client, InProcessTransport
    from rrun.endpoint.manifest import encode_manifest, manifest_digest

    relay = StandInRelay(tmp_path / "relay", "plain")
    env = dict(tool_env(tmp_path), RCLONE_CONFIG=str(relay.config), RCLONE_CACHE_DIR=str(relay.cache))
    root, directory = tmp_path / "store", tmp_path / "backups"
    directory.mkdir()
    local, remote = "dir:" + str(directory), "rclone:" + relay.remote
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": [local]}})
    assert invoke(env, "backup", "create")[0] == 0
    data, digest = encode_manifest([]), manifest_digest([])
    relative = Path("manifests") / digest[:2] / (digest + ".jsonl.gz")
    client = Client(tmp_path / "client", InProcessTransport(root), {"kind": "person", "user": "alice"})
    assert client.upload_manifest(data)["ok"]
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": [remote]}})
    code, backup = invoke(env, "backup", "create")
    assert code == 0, backup
    name = backup["result"]["targets"][0]["name"]
    (root / "store.sqlite3").unlink()
    (root / relative).unlink()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": [local, remote]}})
    code, restored = invoke(env, "restore")
    assert code == 0, restored
    assert restored["result"]["backup"] == name
    assert restored["result"]["target"] == remote
    assert restored["result"]["restored_commit_seq"] == 1
    assert (root / relative).read_bytes() == data


def test_released_manifest_recovers_from_older_backup_with_two_clients(tmp_path, monkeypatch):
    from rrun.client import Client, InProcessTransport, replay
    from rrun.endpoint.manifest import encode_manifest, manifest_digest
    from rrun.store import StoreConfig
    from rrun.store.backup import create_dir_backup

    env = tool_env(tmp_path)
    root, snapshots, off_disk = tmp_path / "store", tmp_path / "snapshots", tmp_path / "off-disk"
    snapshots.mkdir()
    off_disk.mkdir()
    local, other = "dir:" + str(snapshots), "dir:" + str(off_disk)
    targets = [local, other]
    config = StoreConfig(backup_targets=tuple(targets), backup_off_disk=(other,))
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": targets, "off_disk": [other]}})
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    a = Client(tmp_path / "state-a", InProcessTransport(root, config), {"kind": "person", "user": "alice"})
    b = Client(tmp_path / "state-b", InProcessTransport(root, config), {"kind": "person", "user": "bob"})
    with Store(root):
        backup = create_dir_backup(root, local)
    data, digest = encode_manifest([]), manifest_digest([])
    relative = Path("manifests") / digest[:2] / (digest + ".jsonl.gz")
    put = a.upload_manifest(data)
    assert put["ok"] and put["commit_seq"] == 1
    assert not (a.state_dir / relative).exists()
    release = a.journal.entries()[-1]["reply"]
    assert release["result"] == {"released": True} and release["commit_seq"] == 2
    write = b.write("project.register", {"project_id": "a" * 32, "key": "alpha"})
    assert write["ok"] and write["commit_seq"] == 3
    (snapshots / relative).unlink()
    (root / relative).unlink()
    (root / "store.sqlite3").unlink()
    invalid = Path("manifests") / "ff" / ("f" * 64 + ".jsonl.gz")
    (off_disk / invalid).parent.mkdir()
    (off_disk / invalid).write_bytes(data)

    isolated = tmp_path / "restored"
    code, preview = invoke(env, "restore", "--to", str(isolated))
    assert code == 0 and preview["result"]["backup"] == backup["name"]
    assert (isolated / relative).read_bytes() == data
    assert not (isolated / invalid).exists()
    assert not (root / "store.sqlite3").exists()
    code, restored = invoke(env, "restore")
    assert code == 0 and restored["result"]["restored_commit_seq"] == 0
    assert (root / relative).read_bytes() == data
    recovered = replay(a)
    assert recovered["missing_manifests"] == []
    assert [entry["reply"] for entry in recovered["applied"]] == [put, release]
    assert [entry["reply"] for entry in replay(b)["applied"]] == [write]
    assert b.close_replay("both journals recovered")["result"]["never_replayed"] == []
    with Store(root) as store:
        assert [tuple(row) for row in store.connection.execute("SELECT commit_seq FROM requests ORDER BY 1")] == [
            (1,),
            (2,),
            (3,),
            (4,),
        ]
        assert store.connection.execute("SELECT digest FROM manifests").fetchone()[0] == digest


def test_live_restore_resumes_after_database_install(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    with Store(root):
        pass
    assert invoke(env, "backup", "create")[0] == 0
    stopped = run_launched("rrun", ["restore", "--json"], env=dict(env, RRUN_TEST="checkpoint=maintenance.installed"))
    assert stopped.returncode == 86
    assert (root / "maintenance.installing.json").exists()
    code, result = invoke(env, "restore")
    assert code == 0
    assert result["result"]["pre_restore"]
    assert len(list((root / "pre-restore").glob("*.sqlite3"))) == 1
    assert not (root / "maintenance.installing.json").exists()


def test_failed_atomic_install_restores_previous_database(tmp_path, monkeypatch):
    import os

    from rrun.client import Client, InProcessTransport
    from rrun.store.backup import create_dir_backup
    from rrun.store.restore import restore_live

    root, target = tmp_path / "store", "dir:" + str(tmp_path / "backups")
    Path(target[4:]).mkdir()
    client = Client(tmp_path / "client", InProcessTransport(root), {"kind": "person", "user": "alice"})
    with Store(root):
        create_dir_backup(root, target)
    assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
    replace = os.replace

    def fail_install(source, destination):
        if str(source).endswith(".installing.sqlite3"):
            raise OSError("install rename failed")
        return replace(source, destination)

    monkeypatch.setattr("rrun.store.maintenance.os.replace", fail_install)
    with pytest.raises(OSError, match="install rename failed"):
        restore_live(root, [target])
    assert not (root / "maintenance.installing.json").exists()
    assert client.write("project.register", {"project_id": "b" * 32, "key": "bravo"})["ok"]
    with sqlite3.connect(root / "store.sqlite3") as connection:
        assert connection.execute("SELECT count(*) FROM projects").fetchone()[0] == 2


def test_live_restore_keeps_verified_backup_registry(tmp_path):
    env = tool_env(tmp_path)
    root, target = tmp_path / "store", tmp_path / "backups"
    target.mkdir()
    write_config(env, values={"store": {"path": str(root)}, "backup": {"targets": ["dir:" + str(target)]}})
    with Store(root):
        pass
    code, backup = invoke(env, "backup", "create")
    assert code == 0
    name = backup["result"]["targets"][0]["name"]
    assert invoke(env, "restore")[0] == 0
    code, result = invoke(env, "backup", "verify")
    assert code == 0
    assert result["result"]["backup"] == name
