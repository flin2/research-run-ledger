# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Regression checks for wait verdicts and observation leases."""

from types import SimpleNamespace

from rrun.commands import wait


def test_stored_failure_decides_during_site_failure(monkeypatch):
    row = {
        "site_key": "site",
        "run_id": "run",
        "launch_state": "submitted",
        "jobs_state": "failed",
        "outputs_state": "open",
        "current_seal_digest": None,
        "expectations_state": None,
        "retrieval_state": "none",
        "retrieval_seal_digest": None,
        "site_data_state": "present",
    }
    monkeypatch.setattr(wait, "_resolve", lambda *args: row)
    monkeypatch.setattr(wait, "reconcile_sites", lambda *args, **kwargs: {"sites": {"site": {"checked": False}}})
    assert wait._poll(None, None, {"items": ["run"]}, 1)[0]["verdict"] == "failed"


def test_busy_lease_does_not_mean_unreachable(monkeypatch):
    row = {
        "site_key": "site",
        "run_id": "run",
        "launch_state": "submitted",
        "jobs_state": "running",
        "outputs_state": "open",
        "current_seal_digest": None,
        "expectations_state": None,
        "retrieval_state": "none",
        "retrieval_seal_digest": None,
        "site_data_state": "present",
    }
    monkeypatch.setattr(wait, "_resolve", lambda *args: row)
    monkeypatch.setattr(
        wait, "reconcile_sites", lambda *args, **kwargs: {"sites": {"site": {"checked": False, "status": "busy"}}}
    )
    result = wait._poll(None, None, {"items": ["run"]}, 1, expired=True)[0]
    assert result["verdict"] == "deadline"


def test_busy_lease_gives_bare_job_no_evidence(monkeypatch):
    monkeypatch.setattr(wait, "observe_sites", lambda *args, **kwargs: {"site": {"status": "busy", "bare": {}}})
    result = wait._poll(None, None, {"items": ["site:42"]}, 1)[0]
    assert result["verdict"] is None and result["state"] is None and result["reachable"]
    result = wait._poll(None, None, {"items": ["site:42"]}, 1, expired=True)[0]
    assert result["verdict"] == "deadline"


def test_submission_bound_has_one_hour_margin():
    from rrun.commands.observe import _since

    assert _since([]) == 0
    assert _since(["2026-01-01T01:00:00.000000Z", "2026-01-01T03:00:00.000000Z"]) == 1767225600


def test_poll_cut_by_deadline_keeps_previous_reachability(monkeypatch):
    clock = [0.0]
    calls = []

    def poll(client, config, request, timeout, expired=False):
        calls.append(timeout)
        if len(calls) == 1:
            return [{"id": "site:42", "state": "running", "verdict": None, "basis": None, "reachable": True}]
        clock[0] = 10.0  # the last poll's budget ran out at the deadline
        return [{"id": "site:42", "state": None, "verdict": None, "basis": None, "reachable": False}]

    saved = {}
    monkeypatch.setattr(wait, "_now", lambda: clock[0])
    monkeypatch.setattr(wait, "_poll", poll)
    monkeypatch.setattr(wait, "_heartbeat", lambda *args: None)
    monkeypatch.setattr(wait, "_update", lambda watch_id, **fields: saved.update(fields) or True)
    monkeypatch.setattr(wait, "_read", lambda root, watch_id: saved)
    monkeypatch.setattr(wait, "_root", lambda: None)

    class Stop:
        def wait(self, seconds):
            clock[0] += seconds

        def set(self):
            pass

    class Thread:
        def __init__(self, *args, **kwargs):
            pass

        def start(self):
            pass

        def join(self):
            pass

    monkeypatch.setattr(wait, "threading", SimpleNamespace(Event=Stop, Thread=Thread))
    record = {"id": "w", "poll": 9.99, "deadline_time": 10.0, "request": {"items": ["site:42"]}}
    assert wait._owner(record, None, None, None)["verdict"] == "deadline"


def test_mixed_run_and_bare_job_share_one_reconcile(monkeypatch):
    row = {
        "run_id": "run",
        "site_key": "site",
        "launch_state": "submitted",
        "jobs_state": "succeeded",
        "outputs_state": "open",
        "current_seal_digest": None,
        "expectations_state": None,
        "retrieval_state": "none",
        "retrieval_seal_digest": None,
        "site_data_state": "present",
    }
    monkeypatch.setattr(wait, "_resolve", lambda *args: row)
    calls = []

    def reconcile(client, config, **kwargs):
        calls.append(kwargs)
        return {
            "sites": {"site": {"checked": True, "bare": {"42": [{"index": None, "restart": 0, "state": "succeeded"}]}}}
        }

    monkeypatch.setattr(wait, "reconcile_sites", reconcile)
    monkeypatch.setattr(
        wait, "observe_sites", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("extra session"))
    )
    result = wait._poll(None, None, {"items": ["run", "site:42"]}, 10)
    assert result[1]["verdict"] == "done"
    assert len(calls) == 1 and calls[0]["bare_jobs"] == ["site:42"]
