# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Seal store validation and replay."""

import base64
import uuid

from observe.support_runs import seed
from rrun.endpoint import manifest
from rrun.store import Store
from rrun.store.schema import format_time


def request(op, args):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": "client-1", "host_id": "host"},
        "actor": {"kind": "person", "user": "alice"},
        "observed_at": format_time(),
        "args": args,
    }


def test_terminal_seal_replay_and_retrieval_reset(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        entries = [{"path": "output", "type": "dir"}, {"path": "logs", "type": "dir"}]
        digest = manifest.manifest_digest(entries)
        encoded = manifest.encode_manifest(entries)
        put = {
            "digest": digest,
            "file_count": 2,
            "byte_total": 0,
            "role": "seal",
            "manifest_b64": base64.b64encode(encoded).decode("ascii"),
        }
        assert store.serve(request("manifest.put", put))["ok"]
        args = {
            "run_id": run,
            "digest": digest,
            "file_count": 2,
            "byte_total": 0,
            "expectations": "none",
            "unmet_patterns": [],
            "seal_job": None,
            "sealed_at": format_time(),
        }
        denied = store.serve(request("seal.record", args))
        assert denied["error"]["code"] == "seal_jobs_active"
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id = ?", (run,))
        bad = store.serve(request("seal.record", dict(args, file_count=3)))
        assert bad["error"]["code"] == "seal_manifest_mismatch"
        req = request("seal.record", args)
        first = store.serve(req)
        assert first["ok"], first
        assert store.serve(req) == first
        store.connection.execute("UPDATE runs SET retrieval_state = 'complete' WHERE run_id = ?", (run,))
        second = store.serve(request("seal.record", args))
        assert second["ok"], second
        row = store.connection.execute("SELECT * FROM runs WHERE run_id = ?", (run,)).fetchone()
        assert (row["current_seal_number"], row["retrieval_state"], row["retrieval_seal_number"]) == (2, "none", 2)
        assert (
            store.connection.execute(
                "SELECT superseded_by FROM seals WHERE run_id = ? AND seal_number = 1", (run,)
            ).fetchone()[0]
            == 2
        )
