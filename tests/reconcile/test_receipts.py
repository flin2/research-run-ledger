# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Receipt transfer and idempotent recording."""

import base64
import json

import pytest

from observe.support_runs import seed
from rrun.endpoint import manifest
from rrun.endpoint.reconcile import receipts
from rrun.endpoint.seal import seal
from rrun.store import Store
from seal.test_store import request


def test_endpoint_reads_latest_receipt_and_refuses_symlink(tmp_path):
    for name in ("state", "output", "logs"):
        (tmp_path / name).mkdir()
    (tmp_path / "launch.json").write_text(json.dumps({"expect": []}))
    assert receipts({"run_directory": str(tmp_path)}, None) == {"receipt": None}
    seal(str(tmp_path))
    seal(str(tmp_path))
    result = receipts({"run_directory": str(tmp_path)}, None)
    assert result["number"] == 2
    assert (
        base64.b64decode(result["manifest_b64"])
        == (tmp_path / "state" / result["receipt"]["manifest_file"]).read_bytes()
    )
    path = tmp_path / "state" / "seal.2.json"
    path.unlink()
    path.symlink_to(tmp_path / "launch.json")
    with pytest.raises(OSError):
        receipts({"run_directory": str(tmp_path)}, None)


def test_receipt_is_idempotent_across_distinct_requests(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id = ?", (run,))
        entries = [{"path": "output", "type": "dir"}, {"path": "logs", "type": "dir"}]
        digest = manifest.manifest_digest(entries)
        body = manifest.encode_manifest(entries)
        assert store.serve(
            request(
                "manifest.put",
                {
                    "digest": digest,
                    "file_count": 2,
                    "byte_total": 0,
                    "role": "seal",
                    "manifest_b64": base64.b64encode(body).decode(),
                },
            )
        )["ok"]
        assert store.serve(request("observe.lock", {"site": "cluster1", "holder": "holder"}))["ok"]
        args = {
            "holder": "holder",
            "run_id": run,
            "receipt_number": 2,
            "digest": digest,
            "file_count": 2,
            "byte_total": 0,
            "expectations": "none",
            "unmet_patterns": [],
            "seal_job": None,
            "sealed_at": "2026-12-06T00:00:00.000000Z",
        }
        denied = store.serve(request("reconcile.seal", dict(args, holder="other")))
        assert denied["error"]["code"] == "reconcile_lock_lost"
        first = store.serve(request("reconcile.seal", args))
        assert first["ok"], first
        assert first["result"]["recorded"] is True
        count = store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        second = store.serve(request("reconcile.seal", args))
        assert second["ok"] and second["result"]["recorded"] is False
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == count
        mismatch = store.serve(request("reconcile.seal", dict(args, digest="0" * 64)))
        assert not mismatch["ok"]


def test_transfer_records_once_through_client(tmp_path):
    from rrun.client.client import Client
    from rrun.client.transport import InProcessTransport
    from rrun.commands.reconcile import record_latest_seal

    run_dir = tmp_path / "tree"
    for name in ("state", "output", "logs"):
        (run_dir / name).mkdir(parents=True, exist_ok=True)
    (run_dir / "launch.json").write_text(json.dumps({"expect": []}))
    seal(str(run_dir))
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, _ = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id = ?", (run,))

    class Session:
        def request(self, op, args, timeout):
            assert op == "reconcile_receipts"
            return receipts(args, None)

    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    assert client.lease("observe.lock", {"site": "cluster1", "holder": "holder"})["ok"]
    assert record_latest_seal(client, Session(), run, str(run_dir), 10, "holder")["recorded"]
    with Store(store_path) as store:
        before = store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    assert record_latest_seal(client, Session(), run, str(run_dir), 10, "holder") is None
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == before


def test_large_manifest_is_transferred_in_chunks(tmp_path, monkeypatch):
    from rrun.client.client import Client
    from rrun.client.transport import InProcessTransport
    from rrun.commands.reconcile import record_latest_seal
    from rrun.endpoint import reconcile as endpoint

    run_dir = tmp_path / "tree"
    for name in ("state", "output", "logs"):
        (run_dir / name).mkdir(parents=True, exist_ok=True)
    (run_dir / "launch.json").write_text(json.dumps({"expect": []}))
    (run_dir / "output" / "file").write_text("result")
    seal(str(run_dir))
    monkeypatch.setattr(endpoint, "_MAX_MANIFEST", 1)

    class Session:
        def request(self, op, args, timeout):
            return endpoint.OPS[op](args, None)

    store_path = tmp_path / "store"
    with Store(store_path) as store:
        run, _ = seed(store, tmp_path / "site")
        store.connection.execute("UPDATE jobs SET outcome='succeeded' WHERE run_id=?", (run,))
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    assert client.lease("observe.lock", {"site": "cluster1", "holder": "holder"})["ok"]
    assert record_latest_seal(client, Session(), run, str(run_dir), 10, "holder")["recorded"]
