# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store and command tests for run annotations and dispositions."""

import pytest

from observe.support_runs import seed
from seal.test_store import request
from rrun.cli import _parser
from rrun.commands import actions
from rrun.store import Store
from fetch.test_fetch import setup_fetch as fetch_fixture  # noqa: F401
from rrun.commands.fetch import fetch


def test_annotations_and_abandon(tmp_path):
    with Store(tmp_path / "store") as store:
        run, _ = seed(store, tmp_path / "site")

        def write(op, **args):
            return store.serve(request("run." + op, {"run_id": run, **args}))

        assert write("note", text="first")["ok"]
        first = write("pin", reason="keep")["result"]
        again = write("pin", reason="other")["result"]
        assert first["pinned"] and not again["pinned"] and again["pin"]["reason"] == "keep"
        show = store.serve(request("run.show", {"handle": run}))["result"]
        assert show["pin"]["reason"] == "keep" and show["notes"][0]["text"] == "first"
        assert write("unpin")["result"]["removed"]
        assert not write("unpin")["result"]["removed"]
        assert write("not_needed", reason="skip")["error"]["code"] == "repair_not_sealed"
        assert write("abandon", reason="stop")["error"]["code"] == "takeover_required"
        denied = write("abandon", reason="stop", takeover="work")
        assert denied["error"]["code"] == "abandon_jobs_active"
        assert store.connection.execute("SELECT count(*) FROM takeovers").fetchone()[0] == 0
        store.connection.execute("UPDATE jobs SET outcome='cancelled' WHERE run_id=?", (run,))
        assert write("abandon", reason="stop", takeover="work")["result"]["abandoned"]
        assert store.connection.execute("SELECT launch_state, abandon_reason FROM runs").fetchone()[:] == (
            "abandoned",
            "stop",
        )
        assert store.connection.execute("SELECT count(*) FROM takeovers").fetchone()[0] == 1


def test_not_needed_then_fetch(fetch_fixture):  # noqa: F811
    t = fetch_fixture
    result = t.store.serve(request("run.not_needed", {"run_id": t.run, "reason": "no copy"}))
    assert result["result"]["seal_number"] == 1
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "not_needed"
    fetch(t.args)
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "complete"
    assert t.store.serve(request("run.not_needed", {"run_id": t.run, "reason": "skip again"}))["ok"]
    assert fetch(t.args)["files"] == "reused"
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "complete"


@pytest.mark.parametrize(
    "argv,op,values",
    [
        (["note", "example/handle", "hello"], "run.note", {"text": "hello"}),
        (["pin", "example/handle", "--reason", "keep"], "run.pin", {"reason": "keep"}),
        (["unpin", "example/handle"], "run.unpin", {}),
        (
            ["abandon", "example/handle", "--reason", "stop", "--takeover", "mine"],
            "run.abandon",
            {"reason": "stop", "takeover": "mine"},
        ),
        (["repair", "not-needed", "example/handle", "--reason", "skip"], "run.not_needed", {"reason": "skip"}),
    ],
)
def test_command_registration(monkeypatch, argv, op, values):
    calls = []

    class Client:
        def query(self, operation, args):
            return {"ok": True, "result": {"run": {"run_id": "full"}}}

        def write(self, operation, args):
            calls.append((operation, args))
            return {"ok": True, "result": {"done": True}}

    monkeypatch.setattr(actions, "build_client", lambda args: Client())
    args = _parser().parse_args(argv)
    assert args.handler(args) == {"done": True}
    assert calls == [(op, {"run_id": "full", **values})]
