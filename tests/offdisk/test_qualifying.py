# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
import json
import sqlite3
from types import SimpleNamespace

import pytest

from rrun.store.offdisk import qualifying_copies


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr("rrun.store.offdisk.host_identity", lambda: "store")
    connection = sqlite3.connect(tmp_path / "store.sqlite3")
    connection.execute(
        "CREATE TABLE manifest_copies (digest, location_kind, location, host_id, client_id, verified_at, released_at)"
    )
    yield connection
    connection.close()


def add(db, kind, location, host=None, client=None, verified="yes", released=None):
    db.execute(
        "INSERT INTO manifest_copies VALUES (?, ?, ?, ?, ?, ?, ?)",
        ("digest", kind, location, host, client, verified, released),
    )


def test_directory_requires_listing_verification_and_another_device(db, tmp_path, monkeypatch):
    directory = tmp_path / "one"
    target = "dir:" + str(directory)
    add(db, "backup_target", target)
    config = SimpleNamespace(backup_off_disk=(target,))
    assert not qualifying_copies(db, config, "digest")
    directory.mkdir()
    assert not qualifying_copies(db, config, "digest")
    path_type = type(directory)
    original_stat = path_type.stat

    def stat(path, *args, **kwargs):
        info = original_stat(path, *args, **kwargs)
        if path == directory:
            return SimpleNamespace(st_mode=info.st_mode, st_dev=info.st_dev + 1)
        return info

    monkeypatch.setattr(path_type, "stat", stat)
    assert not qualifying_copies(db, SimpleNamespace(backup_off_disk=()), "digest")
    assert len(qualifying_copies(db, config, "digest")) == 1
    db.execute("UPDATE manifest_copies SET verified_at = NULL")
    assert not qualifying_copies(db, config, "digest")


@pytest.mark.parametrize("remote_type,counts", [("local", False), ("s3", True), (None, False)])
def test_rclone_type(db, monkeypatch, remote_type, counts):
    add(db, "backup_target", "rclone:remote:path")
    result = SimpleNamespace(stdout=json.dumps({"remote": {"type": remote_type}}).encode())
    monkeypatch.setattr("rrun.store.offdisk.subprocess.run", lambda *a, **kw: result)
    assert bool(qualifying_copies(db, SimpleNamespace(backup_off_disk=()), "digest")) is counts


@pytest.mark.parametrize(
    "remotes,counts",
    [
        ({"remote": {"type": "alias", "remote": "/srv/backup"}}, False),
        ({"remote": {"type": "crypt", "remote": "disk:enc"}, "disk": {"type": "local"}}, False),
        ({"remote": {"type": "crypt", "remote": "cloud:enc"}, "cloud": {"type": "s3"}}, True),
        ({"remote": {"type": "alias", "remote": "missing:x"}}, False),
        ({"remote": {"type": "union", "upstreams": "a: b:"}}, False),
    ],
)
def test_rclone_wrappers_follow_their_backend(db, monkeypatch, remotes, counts):
    add(db, "backup_target", "rclone:remote:path")
    result = SimpleNamespace(stdout=json.dumps(remotes).encode())
    monkeypatch.setattr("rrun.store.offdisk.subprocess.run", lambda *a, **kw: result)
    assert bool(qualifying_copies(db, SimpleNamespace(backup_off_disk=()), "digest")) is counts


@pytest.mark.parametrize("kind", ["client_retained", "fetched"])
def test_host_and_exclusion(db, kind):
    add(db, kind, "/one", "other", "client")
    config = SimpleNamespace(backup_off_disk=())
    assert qualifying_copies(db, config, "digest")
    assert not qualifying_copies(db, config, "digest", excluding=(kind, "/one", "other", "client"))
    db.execute("UPDATE manifest_copies SET host_id = 'store'")
    assert not qualifying_copies(db, config, "digest")
    db.execute("UPDATE manifest_copies SET host_id = NULL")
    assert not qualifying_copies(db, config, "digest")


def test_unavailable_rclone_and_released_copies_do_not_count(db, monkeypatch):
    add(db, "backup_target", "rclone:remote:path")
    add(db, "fetched", "/released", "other", released="yes")

    def fail(*args, **kwargs):
        raise FileNotFoundError("rclone unavailable")

    monkeypatch.setattr("rrun.store.offdisk.subprocess.run", fail)
    assert not qualifying_copies(db, SimpleNamespace(backup_off_disk=()), "digest")


def test_shared_location_is_counted_once_and_store_host_disqualifies_it(db):
    add(db, "client_retained", "shared", "other-one", "one")
    add(db, "client_retained", "shared", "other-two", "two")
    config = SimpleNamespace(backup_off_disk=())
    assert len(qualifying_copies(db, config, "digest")) == 1
    assert not qualifying_copies(db, config, "digest", excluding=("client_retained", "shared", "other-one", "one"))
    add(db, "client_retained", "shared", "store", "three", released="yes")
    assert not qualifying_copies(db, config, "digest")


def test_unverified_retained_copy_does_not_count(db):
    add(db, "client_retained", "missing-body", "other", "client", verified=None)
    assert not qualifying_copies(db, SimpleNamespace(backup_off_disk=()), "digest")
