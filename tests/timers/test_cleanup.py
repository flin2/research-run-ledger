# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import sqlite3
from argparse import Namespace
from pathlib import Path

from clean.test_clean_integration import _fetch, _ready
from rrun.cli import main
from rrun.commands.admin import build_client
from rrun.commands.reconcile import _scheduled_cleanup
from rrun.sites.config import load_ledger_config, store_config
from submit.test_integration import prepared  # noqa: F401


def _enable(tool_env, sites='["test"]'):
    path = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/config.toml"
    path.write_text(path.read_text() + f"\n[kinds.validation]\nauto_clean_after_days=1\nauto_clean_sites={sites}\n")


def _old(base, run):
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        db.execute("UPDATE runs SET registered_at='2020-01-01T00:00:00.000000Z' WHERE run_id=?", (run,))


def _cleanup():
    config = load_ledger_config()
    return _scheduled_cleanup(build_client(Namespace(actor=None), config), config, None)


def test_unset_and_enabled_only_old_configured_site(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _, base = prepared
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    _old(base, run)
    assert _cleanup() == []
    _enable(tool_env, '["another"]')
    assert _cleanup() == []
    path = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/config.toml"
    path.write_text(path.read_text().replace('["another"]', '["test"]'))
    policy = store_config(load_ledger_config()).kinds["validation"]
    assert (policy.auto_clean_after_days, policy.auto_clean_sites) == (1, ("test",))
    assert main(["reconcile", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert [(r["run_id"], r["cleaned"]) for r in result["scheduled_cleanup"]] == [(run, True)]
    assert _cleanup() == []


def test_too_young_and_attestation_blocked(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _, base = prepared
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    _enable(tool_env)
    assert _cleanup() == []
    _old(base, run)
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    site.write_text(site.read_text() + "\n[capabilities]\nattest_writers_stopped=true\n")
    row = _cleanup()[0]
    assert not row["cleaned"]
    assert "clean_writers_active" in {item["code"] for item in row["blockers"]}


def test_two_timer_ticks_store_no_rejection_for_a_blocked_run(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    _, _, base = prepared
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _enable(tool_env)
    _old(base, run)
    config = load_ledger_config()
    client = build_client(Namespace(actor="kind=system"), config)
    journal_before = set(client.journal.dir.glob("*.json"))
    rejected_before = set(client.spool.rejected_dir.glob("*.json"))
    for _ in range(2):
        (row,) = _scheduled_cleanup(client, config, None)
        assert not row["cleaned"]
        assert row["blockers"]
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM requests WHERE operation = 'clean.begin'").fetchone()[0] == 0
    assert set(client.journal.dir.glob("*.json")) == journal_before
    assert set(client.spool.rejected_dir.glob("*.json")) == rejected_before


def test_abandoned_unsealed_not_discarded(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    _, _, base = prepared
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _enable(tool_env)
    _old(base, run)
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        db.execute("DELETE FROM seals WHERE run_id=?", (run,))
        db.execute(
            "UPDATE runs SET launch_state='abandoned', abandon_reason='test', outputs_state='open', "
            "current_seal_number=NULL, current_seal_digest=NULL, expectations_state=NULL, retrieval_state='none', "
            "retrieval_seal_number=NULL, retrieval_seal_digest=NULL WHERE run_id=?",
            (run,),
        )
    row = _cleanup()[0]
    assert not row["cleaned"]
    blocker = next(item for item in row["blockers"] if item["code"] == "clean_outputs_open")
    assert "--discard-unsealed" in blocker["fix"]


def test_policy_filters_kinds_and_pages(monkeypatch):
    from types import SimpleNamespace

    from rrun.commands import clean
    from rrun.sites import config as config_module

    config = SimpleNamespace(values={"store": {"home": "local"}})
    policy = SimpleNamespace(auto_clean_after_days=1, auto_clean_sites=("site-a",))
    monkeypatch.setattr(
        config_module,
        "resolve_ledger",
        lambda config: SimpleNamespace(
            home=config.values["store"]["home"], store_config=SimpleNamespace(kinds={"validation": policy})
        ),
    )
    calls = []

    def apply(client, config, args, handle, row, *, scheduled):
        assert scheduled
        calls.append((handle, args.attest_stopped, args.discard_unsealed))
        row["cleaned"] = True

    monkeypatch.setattr(clean, "_run", apply)

    class Client:
        def query(self, operation, args):
            if operation == "run.resolve":
                return {"ok": True, "result": {"run": {"site_data_state": "present"}}}
            items = [
                {
                    "run_id": "yes",
                    "kind": "validation",
                    "site": "site-a",
                    "registered_at": "2020-01-01T00:00:00.000000Z",
                },
                {"run_id": "kind", "kind": "probe", "site": "site-a", "registered_at": "2020-01-01T00:00:00.000000Z"},
                {
                    "run_id": "site",
                    "kind": "validation",
                    "site": "site-b",
                    "registered_at": "2020-01-01T00:00:00.000000Z",
                },
                {
                    "run_id": "young",
                    "kind": "validation",
                    "site": "site-a",
                    "registered_at": "9998-01-01T00:00:00.000000Z",
                },
            ]
            return {
                "ok": True,
                "result": {
                    "items": items if args["cursor"] is None else [],
                    "cursor": "next" if args["cursor"] is None else None,
                },
            }

    rows = _scheduled_cleanup(Client(), config, None)
    assert [row["run_id"] for row in rows] == ["yes"]
    assert calls == [("yes", None, None)]
    config.values["store"]["home"] = "remote"
    assert _scheduled_cleanup(Client(), config, None) == []


def test_attestation_site_does_not_resume_reserved_cleanup(monkeypatch):
    from types import SimpleNamespace

    from rrun.commands import clean
    from rrun.sites import config as config_module

    config = SimpleNamespace(values={"store": {"home": "local"}})
    policy = SimpleNamespace(auto_clean_after_days=1, auto_clean_sites=("site-a",))
    monkeypatch.setattr(
        config_module,
        "resolve_ledger",
        lambda config: SimpleNamespace(
            home=config.values["store"]["home"], store_config=SimpleNamespace(kinds={"validation": policy})
        ),
    )
    monkeypatch.setattr(
        clean.inspect,
        "_site",
        lambda *_: (SimpleNamespace(tables={"capabilities": {"attest_writers_stopped": True}}), None),
    )
    monkeypatch.setattr(clean, "_run", lambda *_: (_ for _ in ()).throw(AssertionError("must not resume")))

    class Client:
        def query(self, operation, args):
            if operation == "run.resolve":
                return {"ok": True, "result": {"run": {"site_data_state": "cleaning"}}}
            return {
                "ok": True,
                "result": {
                    "items": [
                        {
                            "run_id": "r",
                            "kind": "validation",
                            "site": "site-a",
                            "registered_at": "2020-01-01T00:00:00.000000Z",
                        }
                    ],
                    "cursor": None,
                },
            }

    row = _scheduled_cleanup(Client(), config, None)[0]
    assert not row["cleaned"]
    assert row["blockers"][0]["code"] == "clean_writers_active"


def test_system_actor_cleans_with_a_recorded_takeover(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _, base = prepared
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _fetch(repo, run, host_id="other-host", state_home=base / "second")
    _enable(tool_env)
    _old(base, run)
    config = load_ledger_config()
    (row,) = _scheduled_cleanup(build_client(Namespace(actor="kind=system"), config), config, None)
    assert row["cleaned"], row
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        reasons = [r[0] for r in db.execute("SELECT reason FROM takeovers WHERE run_id=?", (run,))]
    assert reasons == ["scheduled cleanup: validation runs on test after 1 days"]
