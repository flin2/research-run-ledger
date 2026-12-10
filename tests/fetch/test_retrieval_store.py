# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Retrieval facts and ordered seals."""

import base64

from observe.support_runs import seed
from rrun.endpoint import manifest
from rrun.store import Store
from rrun.store.schema import format_time
from seal.test_store import request


def test_retrieval_facts_and_superseded_seals(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")
        entries = [{"path": "output", "type": "dir"}, {"path": "logs", "type": "dir"}]
        digest = manifest.manifest_digest(entries)
        put = {
            "digest": digest,
            "file_count": 2,
            "byte_total": 0,
            "role": "seal",
            "manifest_b64": base64.b64encode(manifest.encode_manifest(entries)).decode("ascii"),
        }
        assert store.serve(request("manifest.put", put))["ok"]
        store.connection.execute("UPDATE jobs SET outcome = 'succeeded' WHERE run_id = ?", (run,))
        seal = {
            "run_id": run,
            "digest": digest,
            "file_count": 2,
            "byte_total": 0,
            "expectations": "none",
            "unmet_patterns": [],
            "seal_job": None,
            "sealed_at": format_time(),
        }
        assert store.serve(request("seal.record", seal))["ok"]
        base = {
            "run_id": run,
            "seal_number": 1,
            "seal_digest": digest,
            "kind": "partial",
            "selection_digest": "c" * 64,
            "rest_disposition": "on_site",
            "destination": "/results/partial",
            "mover": "builtin",
            "transfer_attempt": None,
            "transfer_receipt": None,
            "problems": [],
        }

        def record(**changes):
            reply = store.serve(request("retrieval.record", {**base, **changes}))
            assert reply["ok"], reply
            return reply["result"]

        def fact():
            return store.connection.execute("SELECT retrieval_state FROM runs WHERE run_id = ?", (run,)).fetchone()[0]

        assert record()["recorded"]
        assert fact() == "partial"
        assert not record()["recorded"]
        assert store.connection.execute("SELECT count(*) FROM retrievals").fetchone()[0] == 1
        record(kind="complete", selection_digest=None, rest_disposition=None, destination="/results/full")
        assert fact() == "complete"
        record(destination="/results/other")
        assert fact() == "complete"
        record(kind="failed", destination="/results/broken", problems=[{"path": "output/x", "problem": "mismatched"}])
        assert fact() == "complete"
        assert store.connection.execute("SELECT path, problem FROM retrieval_problems").fetchone()[:] == (
            "output/x",
            "mismatched",
        )
        assert store.serve(request("seal.record", seal))["ok"]
        assert fact() == "none"
        record(destination="/results/historic")
        assert fact() == "none"
        record(seal_number=2, kind="complete", selection_digest=None, rest_disposition=None, destination="/results/new")
        assert fact() == "complete"
        # Gap 7: a repeated fetch of an already recorded copy revises `not_needed`.
        store.connection.execute("UPDATE runs SET retrieval_state = 'not_needed' WHERE run_id = ?", (run,))
        new_full = {"seal_number": 2, "kind": "complete", "selection_digest": None, "rest_disposition": None}
        assert not record(**new_full, destination="/results/new")["recorded"]
        assert fact() == "complete"
        assert store.connection.execute("PRAGMA foreign_key_check").fetchall() == []
