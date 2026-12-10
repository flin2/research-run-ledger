# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import base64
from pathlib import Path
import uuid

from rrun.endpoint import manifest
from rrun.store import Store, StoreConfig
from rrun.store.backup import create_dir_backup
from rrun.store.schema import format_time


def request():
    entries = [{"path": "file", "type": "file", "size": 2, "sha256": "a" * 64, "exec": False}]
    data = manifest.encode_manifest(entries)
    digest = manifest.manifest_digest(entries)
    return (
        digest,
        data,
        {
            "protocol": 1,
            "request_id": str(uuid.uuid4()),
            "op": "manifest.put",
            "client": {"client_id": "c", "host_id": "h"},
            "actor": {"kind": "person", "user": "alice"},
            "observed_at": format_time(),
            "args": {
                "digest": digest,
                "file_count": 1,
                "byte_total": 2,
                "role": "seal",
                "manifest_b64": base64.b64encode(data).decode(),
            },
        },
    )


def test_arrival_copy_and_incremental_backup(tmp_path):
    target = "dir:" + str(tmp_path / "target")
    Path(target[4:]).mkdir()
    digest, data, message = request()
    with Store(tmp_path / "store", StoreConfig(backup_targets=(target,))) as store:
        assert store.serve(message)["ok"]
        dest = tmp_path / "target" / "manifests" / digest[:2] / (digest + ".jsonl.gz")
        assert dest.read_bytes() == data
        assert store.connection.execute("SELECT verified_at FROM manifest_copies").fetchone()[0]
        before = dest.stat().st_mtime_ns
        create_dir_backup(store.path, target)
        assert dest.stat().st_mtime_ns == before
        assert (
            store.connection.execute(
                "SELECT count(*) FROM manifest_copies WHERE location_kind = 'backup_target'"
            ).fetchone()[0]
            == 1
        )


def test_failed_copy_does_not_fail_write(tmp_path):
    target_path = tmp_path / "not-a-dir"
    target_path.write_text("x")
    digest, _, message = request()
    with Store(tmp_path / "store", StoreConfig(backup_targets=("dir:" + str(target_path),))) as store:
        assert store.serve(message)["ok"]
        assert store.connection.execute("SELECT digest FROM manifests").fetchone()[0] == digest
        assert (
            store.connection.execute(
                "SELECT count(*) FROM manifest_copies WHERE location_kind = 'backup_target'"
            ).fetchone()[0]
            == 0
        )
