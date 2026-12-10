# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import pytest
from support.relay import StandInRelay

from rrun.store import Store
from rrun.store.backup import create_remote_backup
from test_backup_manifest import request


@pytest.mark.rclone
def test_remote_backup_and_manifest(tmp_path, monkeypatch):
    relay = StandInRelay(tmp_path / "relay", "plain")
    monkeypatch.setenv("RCLONE_CONFIG", str(relay.config))
    monkeypatch.setenv("RCLONE_CACHE_DIR", str(relay.cache))
    target = "rclone:" + relay.remote
    digest, data, message = request()
    with Store(tmp_path / "store") as store:
        assert store.serve(message)["ok"]
        result = create_remote_backup(store.path, target)
        assert (relay.backing / result["name"]).stat().st_size == result["size"]
        assert (relay.backing / "manifests" / digest[:2] / (digest + ".jsonl.gz")).read_bytes() == data
        assert store.connection.execute("SELECT verified_at FROM manifest_copies").fetchone()[0]


@pytest.mark.rclone
def test_remote_verification_failure_is_not_recorded(tmp_path, monkeypatch):
    relay = StandInRelay(tmp_path / "relay", "plain")
    monkeypatch.setenv("RCLONE_CONFIG", str(relay.config))
    monkeypatch.setenv("RCLONE_CACHE_DIR", str(relay.cache))
    monkeypatch.setattr("rrun.store.backup._remote_digest", lambda _: (1, "wrong"))
    with Store(tmp_path / "store") as store:
        with pytest.raises(ValueError, match="verification failed"):
            create_remote_backup(store.path, "rclone:" + relay.remote)
        assert store.connection.execute("SELECT count(*) FROM backups").fetchone()[0] == 0
