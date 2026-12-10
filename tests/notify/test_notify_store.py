# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Notification delivery records are independent of verdict events."""

import base64
from datetime import datetime, timedelta, timezone
import sys
from types import SimpleNamespace
import uuid

import pytest

from observe.support_runs import seed
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.endpoint import manifest
from rrun.notify import deliver
from rrun.store import Store
from rrun.store.schema import format_time


def make_request(op, args, client=None):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": client or {"client_id": "client-1", "host_id": "workstation-one"},
        "actor": {"kind": "person", "user": "alice"},
        "observed_at": format_time(),
        "args": args,
    }


def register_args():
    return {"project_id": "a" * 32, "key": "alpha"}


def failed_verdict(store, root, at=None):
    run, _ = seed(store, root)
    observed_at = format_time(at)
    lease = {"site": "cluster1", "holder": "test"}
    assert store.serve(make_request("observe.lock", lease))["ok"]
    observation = {
        "scheduler": "slurm",
        "observed_at": observed_at,
        "complete": True,
        "covered": [[run, "payload"]],
        "executions": [
            {
                "job_id": "37",
                "index": None,
                "restart": 0,
                "state": "failed",
                "evidence": {"scheduler_state": "FAILED", "exit_receipt": 1},
            }
        ],
    }
    write = make_request("observe.apply", {**lease, "observation": observation})
    reply = store.serve({**write, "observed_at": observed_at})
    assert reply["ok"], reply
    return run


def test_claim_and_record_are_owned_and_idempotent(tmp_path):
    with Store(tmp_path / "store") as store:
        assert store.serve(make_request("project.register", register_args()))["ok"]
        event_id = store.connection.execute("SELECT event_id FROM events").fetchone()[0]
        key = {"event_id": event_id, "hook_event": "run.finished"}
        first = make_request("notify.claim", key)
        assert store.serve(first)["result"]["claimed"]
        assert store.serve(first)["result"]["claimed"]
        other = {"client_id": "client-2", "host_id": "workstation-two"}
        assert not store.serve(make_request("notify.claim", key, client=other))["result"]["claimed"]
        assert store.serve(make_request("notify.claim", {**key, "hook_event": "run.failed"}))["result"]["claimed"]
        failed = {**key, "attempt": 1, "error": "exit 1"}
        assert not store.serve(make_request("notify.record", failed, client=other))["result"]["recorded"]
        assert store.serve(make_request("notify.record", failed))["result"]["recorded"]
        assert not store.serve(make_request("notify.record", failed))["result"]["recorded"]
        assert store.serve(make_request("notify.record", {**key, "attempt": 2, "error": None}))["result"]["recorded"]
        row = store.connection.execute(
            "SELECT * FROM notification_deliveries WHERE hook_event_name='run.finished'"
        ).fetchone()
        assert row["attempts"] == 2 and row["last_error"] is None and row["delivered_at"]
        assert not store.serve(make_request("notify.record", {**key, "attempt": 3, "error": None}))["result"][
            "recorded"
        ]


def test_hook_delivery_retry_and_timeout(tmp_path, monkeypatch):
    import json

    with Store(tmp_path / "store") as store:
        failed_verdict(store, tmp_path / "site")

        class LocalClient:
            state_dir = tmp_path
            client_id = "client-1"

            def query(self, op, args):
                return store.serve(make_request(op, args))

            def write(self, op, args):
                return store.serve(make_request(op, args))

        target = tmp_path / "received.json"
        script = "import json,sys; open(sys.argv[1], 'w').write(sys.stdin.read())"
        config = SimpleNamespace(values={"notify": {"run": {"failed": [sys.executable, "-c", script, str(target)]}}})
        assert deliver(LocalClient(), config) == []
        payload = json.loads(target.read_text())
        assert payload["hook_event"] == "run.failed" and payload["kind"] == "run.headline"
        target.unlink()
        assert deliver(LocalClient(), config) == []
        assert not target.exists()
        store.connection.execute("DELETE FROM notification_deliveries")
        store.connection.commit()
        config.values["notify"]["run"]["failed"] = [sys.executable, "-c", "import sys; sys.exit(2)"]
        assert deliver(LocalClient(), config)[0]["attempt"] == 1
        config.values["notify"]["run"]["failed"] = [sys.executable, "-c", script, str(target)]
        assert deliver(LocalClient(), config) == []
        assert store.connection.execute("SELECT attempts FROM notification_deliveries").fetchone()[0] == 2
        store.connection.execute("DELETE FROM notification_deliveries")
        store.connection.commit()
        monkeypatch.setattr("rrun.notify.TIMEOUT_SECONDS", 0.01)
        config.values["notify"]["run"]["failed"] = [sys.executable, "-c", "import time; time.sleep(1)"]
        assert deliver(LocalClient(), config)[0]["attempt"] == 1
        assert "timed out" in store.connection.execute("SELECT last_error FROM notification_deliveries").fetchone()[0]


def test_unset_hooks_and_retry_limit(tmp_path):
    from rrun.common.sites import ABSENT

    class LocalClient:
        state_dir = tmp_path
        client_id = "client-1"

        def query(self, op, args):
            return store.serve(make_request(op, args))

        def write(self, op, args):
            return store.serve(make_request(op, args))

    with Store(tmp_path / "store") as store:
        failed_verdict(store, tmp_path / "site")
        config = SimpleNamespace(values={"notify": {"run": {"failed": ABSENT}}})
        assert deliver(LocalClient(), config) == []
        config.values["notify"]["run"]["failed"] = [sys.executable, "-c", "raise SystemExit(7)"]
        assert [deliver(LocalClient(), config)[0]["attempt"] for _ in range(3)] == [1, 2, 3]
        assert deliver(LocalClient(), config) == []
        row = store.connection.execute("SELECT attempts, delivered_at FROM notification_deliveries").fetchone()
        assert row["attempts"] == 3 and row["delivered_at"] is None


@pytest.mark.parametrize("verdict", ["old", "resubmitted", "current", "client_ahead"])
def test_new_hook_delivers_only_recent_current_verdict(tmp_path, verdict):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        shift = {"old": timedelta(days=-8), "client_ahead": timedelta(hours=1)}.get(verdict, timedelta(days=-1))
        at = datetime.now(timezone.utc) + shift
        run = failed_verdict(store, tmp_path / "site", at)
        if verdict == "resubmitted":
            entries = [{"path": "output", "type": "dir"}]
            summary = {"digest": manifest.manifest_digest(entries), "file_count": 1, "byte_total": 0}
            body = base64.b64encode(manifest.encode_manifest(entries)).decode("ascii")
            assert store.serve(make_request("manifest.put", {**summary, "role": "seal", "manifest_b64": body}))["ok"]
            seal = {
                **summary,
                "run_id": run,
                "expectations": "none",
                "unmet_patterns": [],
                "seal_job": None,
                "sealed_at": format_time(),
            }
            assert store.serve(make_request("seal.record", seal))["ok"]
            retry = {
                "run_id": run,
                "overrides": {},
                "seal_resources": {},
                "make_seal": False,
                "takeover": "retry failed task",
            }
            reply = store.serve(make_request("resubmit.register", retry))
            assert reply["ok"], reply
            assert store.serve(make_request("run.show", {"handle": run}))["result"]["headline"] == "queued"

    target = tmp_path / "notifications"
    script = "import sys; open(sys.argv[1], 'a').write(sys.stdin.read()+'\\n')"
    config = SimpleNamespace(values={"notify": {"run": {"failed": [sys.executable, "-c", script, str(target)]}}})
    client = Client(tmp_path / "new-client", InProcessTransport(store_path), {"kind": "script"})
    assert deliver(client, config) == []
    assert deliver(client, config) == []
    if verdict in ("current", "client_ahead"):
        assert len(target.read_text().splitlines()) == 1
    else:
        assert not target.exists()
