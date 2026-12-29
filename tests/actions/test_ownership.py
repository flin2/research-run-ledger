# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Ownership checks and takeover writes."""

import uuid

from rrun.store import Store
from rrun.store.schema import format_time


RUN = "alpha/20261205T1200Z-abcdef"


def request(op, args, user, host="0123456789abcdef"):
    return {
        "protocol": 1,
        "request_id": str(uuid.uuid4()),
        "op": op,
        "client": {"client_id": "client-of-" + host, "host_id": host},
        "actor": {"kind": "person", "user": user},
        "observed_at": format_time(),
        "args": args,
    }


def test_ownership_and_takeover(tmp_path):
    with Store(tmp_path / "store") as store:
        assert store.serve(request("project.register", {"project_id": "a" * 32, "key": "alpha"}, "alice"))["ok"]
        db = store.connection
        owner = db.execute("SELECT registered_by FROM projects").fetchone()[0]
        now = format_time()
        db.execute(
            "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
            "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
            "VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
            (RUN, "a" * 32, RUN.split("/")[1], now, owner, now, now, now, now, now),
        )
        assert store.serve(request("run.require_owner", {"run_id": RUN}, "alice"))["result"]["changed"] is False
        denied = store.serve(request("run.require_owner", {"run_id": RUN}, "bob"))
        assert denied["error"]["code"] == "takeover_required"
        assert denied["error"]["details"]["owner"]["user"] == "alice"
        assert "--takeover REASON" in denied["error"]["fix"]
        assert denied["error"]["message"] == "run is owned by alice (person); pass --takeover REASON"
        elsewhere = store.serve(request("run.require_owner", {"run_id": RUN}, "alice", "host-2"))["error"]["message"]
        assert elsewhere.startswith("run is owned by alice (person) on another workstation (01234567);")
        assert db.execute("SELECT COUNT(*) FROM takeovers").fetchone()[0] == 0
        takeover = request("run.require_owner", {"run_id": RUN, "reason": "continue"}, "bob")
        assert store.serve(takeover)["result"]["changed"] is True
        assert store.serve(takeover)["result"]["changed"] is True
        assert (
            store.serve(request("run.require_owner", {"run_id": RUN, "reason": "again"}, "bob"))["result"]["changed"]
            is False
        )
        assert db.execute("SELECT COUNT(*) FROM takeovers").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM events WHERE kind = 'run.takeover'").fetchone()[0] == 1
        assert (
            store.serve(request("run.require_owner", {"run_id": RUN}, "alice"))["error"]["code"] == "takeover_required"
        )
