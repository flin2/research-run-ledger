# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Client retention and atomic release of manifest copies."""

from concurrent.futures import ThreadPoolExecutor
import sqlite3

import pytest

from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.client.manifest_release import state_identity
from rrun.endpoint.manifest import encode_manifest, manifest_digest
from rrun.store import StoreConfig
from rrun.store.backup import create_dir_backup


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr("rrun.store.offdisk.host_identity", lambda: "store-host")
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "first-host")
    (tmp_path / "backup").mkdir()
    target = "dir:" + str(tmp_path / "backup")
    config = StoreConfig(backup_targets=(target,))
    first = Client(tmp_path / "first", InProcessTransport(tmp_path / "store", config), {"kind": "script"})
    data = encode_manifest([])
    digest = manifest_digest([])
    assert first.upload_manifest(data)["ok"]
    path = first.state_dir / "manifests" / digest[:2] / (digest + ".jsonl.gz")
    return tmp_path, monkeypatch, first, digest, path, target


def _copies(root):
    with sqlite3.connect(root / "store" / "store.sqlite3") as db:
        return db.execute(
            "SELECT location_kind, host_id, client_id, released_at FROM manifest_copies "
            "WHERE location_kind = 'client_retained' ORDER BY host_id"
        ).fetchall()


@pytest.mark.parametrize("fetched_elsewhere", [False, True])
def test_retained_copy_requires_a_backup_for_release(setup, fetched_elsewhere):
    root, _, client, digest, path, _ = setup
    if fetched_elsewhere:
        with sqlite3.connect(root / "store" / "store.sqlite3") as db:
            db.execute(
                "INSERT INTO manifest_copies (digest, location_kind, location, host_id) "
                "VALUES (?, 'fetched', '/other', 'other-host')",
                (digest,),
            )
    assert path.exists()
    assert len(_copies(root)) == 1
    check = client.query(
        "manifest.release_check",
        {
            "digests": [digest],
            "client_id": client.client_id,
            "host_id": client.host_id,
            "state_id": state_identity(client.state_dir),
        },
    )
    assert check["result"]["eligible"][digest] is False
    reply = client.write("manifest.release", {"digest": digest, "state_id": state_identity(client.state_dir)})
    assert reply["result"]["released"] is False
    assert path.exists() and _copies(root)[0][3] is None


def test_backup_allows_release_once(setup):
    root, monkeypatch, client, digest, path, target = setup
    create_dir_backup(root / "store", target)
    client.transport.config = StoreConfig(backup_targets=(target,), backup_off_disk=(target,))
    client.flush()
    assert path.exists()
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    client.flush()
    assert not path.exists()
    assert _copies(root)[0][3] is not None
    with sqlite3.connect(root / "store" / "store.sqlite3") as db:
        assert db.execute("SELECT count(*) FROM requests WHERE operation = 'manifest.release'").fetchone()[0] == 1
    client.flush()
    with sqlite3.connect(root / "store" / "store.sqlite3") as db:
        assert db.execute("SELECT count(*) FROM requests WHERE operation = 'manifest.release'").fetchone()[0] == 1


def test_two_client_copies_do_not_allow_release(setup):
    root, monkeypatch, first, digest, first_path, _ = setup
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "second-host")
    second = Client(root / "second", InProcessTransport(root / "store"), {"kind": "script"})
    assert second.upload_manifest(encode_manifest([]))["ok"]
    second_path = second.state_dir / "manifests" / digest[:2] / (digest + ".jsonl.gz")
    assert first_path.exists() and second_path.exists()
    requests = [
        client._request("manifest.release", {"digest": digest, "state_id": state_identity(client.state_dir)})
        for client in (first, second)
    ]
    for client in (first, second):
        reply = client.transport.send(
            client._request(
                "manifest.release_check",
                {
                    "digests": [digest],
                    "client_id": client.client_id,
                    "host_id": client.host_id,
                    "state_id": state_identity(client.state_dir),
                },
            )
        )
        assert not reply["result"]["eligible"][digest]
    with ThreadPoolExecutor(max_workers=2) as pool:
        replies = list(pool.map(lambda pair: pair[0].transport.send(pair[1]), zip((first, second), requests)))
    assert all(reply["ok"] for reply in replies)
    assert all(reply["result"]["released"] is False for reply in replies)
    assert all(row[3] is None for row in _copies(root))


def test_delete_failure_reports_extra_copy(setup, monkeypatch, caplog):
    from pathlib import Path

    root, _, client, _, path, target = setup
    create_dir_backup(root / "store", target)
    client.transport.config = StoreConfig(backup_targets=(target,), backup_off_disk=(target,))
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    unlink = Path.unlink

    def fail_target(self, *args, **kwargs):
        if self == path:
            raise OSError("simulated deletion failure")
        return unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", fail_target)
    client.flush()
    assert path.exists()
    assert _copies(root)[0][3] is not None
    assert "simulated deletion failure" in caplog.text


def test_shared_state_is_one_copy(setup):
    root, monkeypatch, first, digest, shared_path, _ = setup
    from rrun.client import manifest_release

    original = manifest_release.release_retained
    monkeypatch.setattr(manifest_release, "release_retained", lambda client: None)
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "second-host")
    second = Client(first.state_dir, InProcessTransport(root / "store"), {"kind": "script"})
    assert second.upload_manifest(encode_manifest([]))["ok"]
    assert state_identity(first.state_dir) == state_identity(second.state_dir)
    for client in (first, second):
        reply = client.query(
            "manifest.release_check",
            {
                "digests": [digest],
                "client_id": client.client_id,
                "host_id": client.host_id,
                "state_id": state_identity(client.state_dir),
            },
        )
        assert not reply["result"]["eligible"][digest]
    assert shared_path.exists()
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "third-host")
    third = Client(root / "third", InProcessTransport(root / "store"), {"kind": "script"})
    assert third.upload_manifest(encode_manifest([]))["ok"]
    monkeypatch.setattr(manifest_release, "release_retained", original)
    first.flush()
    assert shared_path.exists()
    rows = _copies(root)
    assert all(row[3] is None for row in rows)
    second.flush()
    assert _copies(root) == rows


def test_shared_state_on_store_host_never_qualifies(setup):
    root, monkeypatch, first, digest, _, _ = setup
    from rrun.client import manifest_release

    monkeypatch.setattr(manifest_release, "release_retained", lambda client: None)
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "store-host")
    local = Client(first.state_dir, InProcessTransport(root / "store"), {"kind": "script"})
    assert local.upload_manifest(encode_manifest([]))["ok"]
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "third-host")
    third = Client(root / "third", InProcessTransport(root / "store"), {"kind": "script"})
    assert third.upload_manifest(encode_manifest([]))["ok"]
    reply = third.query(
        "manifest.release_check",
        {
            "digests": [digest],
            "client_id": third.client_id,
            "host_id": third.host_id,
            "state_id": state_identity(third.state_dir),
        },
    )
    assert not reply["result"]["eligible"][digest]
