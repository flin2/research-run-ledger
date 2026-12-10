# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Site reconciliation leases through the public store protocol."""

from datetime import datetime, timedelta, timezone
import uuid

from rrun.store import Store
from rrun.store.schema import format_time


def request(op, args, when):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": "example", "host_id": None},
        "actor": {"kind": "script"},
        "observed_at": format_time(when),
        "args": args,
    }


def test_acquire_renew_busy_expiry_and_release(tmp_path, monkeypatch):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    clock = [now]
    monkeypatch.setattr("rrun.store.handlers.observe.format_time", lambda value=None: format_time(value or clock[0]))
    with Store(tmp_path / "store") as store:

        def call(holder, action, seconds=0):
            clock[0] = now + timedelta(seconds=seconds)
            return store.serve(
                request(
                    "observe.lock",
                    {"site": "example", "holder": holder, "action": action},
                    now + timedelta(seconds=seconds),
                )
            )

        assert call("one", "acquire")["ok"]
        busy = call("two", "acquire", 1)
        assert busy["error"]["code"] == "reconcile_busy"
        assert busy["error"]["retry"]
        assert busy["error"]["details"]["holder"] == "one"
        assert call("one", "renew", 60)["ok"]
        assert call("two", "acquire", 121)["error"]["code"] == "reconcile_busy"
        assert call("two", "acquire", 180)["ok"]
        assert call("one", "release", 181)["error"]["code"] == "reconcile_busy"
        assert call("two", "release", 181)["result"]["released"]
        assert call("two", "renew", 182)["error"]["code"] == "reconcile_lock_lost"
        assert store.serve(request("observe.last", {"site": "example"}, now))["result"]["observation"] is None


def test_lease_uses_store_clock_and_restore_clears_it(tmp_path):
    import sqlite3
    from rrun.store.maintenance import install_database

    now = datetime.now(timezone.utc)
    with Store(tmp_path / "store") as store:
        reply = store.serve(request("observe.lock", {"site": "example", "holder": "one"}, now - timedelta(hours=1)))
        assert reply["ok"] and "commit_seq" not in reply
        acquired = datetime.strptime(reply["result"]["acquired_at"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(
            tzinfo=timezone.utc
        )
        assert abs((acquired - now).total_seconds()) < 5
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0
        backup = tmp_path / "backup.sqlite3"
        with sqlite3.connect(backup) as destination:
            store.connection.backup(destination)
        install_database(store, backup)
        assert store.connection.execute("SELECT COUNT(*) FROM locks").fetchone()[0] == 0
