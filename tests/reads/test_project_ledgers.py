# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""CLI reads and action routing after a project's ledger cutover."""

import shlex
import sqlite3
from pathlib import Path

import pytest

from cli.test_admin import invoke, setup  # noqa: F401
from rrun.cli import _parser, main
from rrun.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands import reads
from rrun.common.output import decode_cursor
from rrun.store import Store
from rrun.store.schema import format_time
from support.sites import write_config


def _save_run(directory, project_id, number, label, site):
    runname = f"20260101T0000Z-{number:06x}"
    run_id = f"alpha/{runname}"
    at = format_time()
    with Store(directory) as store, store.connection as db:
        actor = db.execute("SELECT registered_by FROM projects WHERE project_id=?", (project_id,)).fetchone()[0]
        db.execute(
            "INSERT INTO runs (run_id,project_id,runname,kind,label,registered_at,submitted_by,site_key,"
            "launch_state,jobs_state,launch_changed_at,jobs_changed_at,outputs_changed_at,"
            "retrieval_changed_at,site_data_changed_at) VALUES (?,?,?,'probe',?,?,?,?,'submitted','running',?,?,?,?,?)",
            (run_id, project_id, runname, label, at, actor, site, at, at, at, at, at),
        )
        db.execute(
            "INSERT INTO jobs (run_id,job_name,ordinal,role,outcome,observed_at) VALUES (?,?,0,'payload','running',?)",
            (run_id, label + "-job", at),
        )
    return run_id


@pytest.fixture
def cutover(setup):  # noqa: F811
    env, repo, default = setup
    managed = repo.parent / "ledgers"
    write_config(env, values={"store": {"path": str(default), "ledgers": str(managed)}})
    project_id = invoke(setup, "project", "init", "--key", "alpha")["result"]["project"]["id"]
    old_runs = [
        _save_run(default, project_id, 1, "shared", "old"),
        _save_run(default, project_id, 2, "earlier", "old"),
    ]
    binding = invoke(setup, "ledger", "init", "--name", "experiments")["result"]
    assert binding["earlier_default_runs"] == len(old_runs)
    bound = managed / f"experiments-{binding['ledger']['id']}"
    new_runs = [
        _save_run(bound, project_id, 3, "shared", "new"),
        _save_run(bound, project_id, 4, "current", "new"),
    ]
    return setup, old_runs, new_runs, bound


def test_two_ledger_pages_with_limits_filters_and_pinned_identity(cutover):
    workspace, old_runs, new_runs, bound = cutover
    first = invoke(workspace, "ls", "--all", "-n", "1")["result"]
    assert first["items"][0]["ledger"] == "experiments"
    assert decode_cursor(first["cursor"])["store_id"] == bound.name.rsplit("-", 1)[-1]
    page = invoke(workspace, "ls", "--all", "-n", "2", "--cursor", first["cursor"])["result"]
    assert [r["ledger"] for r in page["items"]] == ["experiments", "default"]
    assert {r["run_id"] for r in first["items"] + page["items"][:1]} == set(new_runs)
    with Store(workspace[2]) as store:
        default_id = store.store_id
    assert decode_cursor(page["cursor"])["store_id"] == default_id
    last = invoke(workspace, "ls", "--all", "-n", "2", "--cursor", page["cursor"])["result"]
    assert {r["run_id"] for r in page["items"][1:] + last["items"]} == set(old_runs)
    assert last["cursor"] is None

    boundary = invoke(workspace, "ls", "--all", "-n", "2")["result"]
    assert decode_cursor(boundary["cursor"]) == {
        "tag": "ledgers.runs.list",
        "ledger": "default",
        "store_id": default_id,
        "cursor": None,
    }
    filtered = invoke(workspace, "ls", "--all", "--site", "old", "--project", "alpha", "--label", "shared")["result"]
    assert [r["run_id"] for r in filtered["items"]] == old_runs[:1]
    assert filtered["cursor"] is None
    invalid = invoke(workspace, "ls", "-n", "0", "--cursor", boundary["cursor"], code=2)
    assert invalid["error"]["code"] == "bad_request"
    workspace[2].rename(workspace[2].with_name("former-default"))
    with Store(workspace[2]):
        pass
    error = invoke(workspace, "ls", "--cursor", boundary["cursor"], code=3)["error"]
    assert error["code"] == "ledger_mismatch"


def test_show_report_summary_and_single_ledger_events(cutover):
    workspace, old_runs, new_runs, bound = cutover
    for name, run, ledger in (
        ("earlier", old_runs[1], "default"),
        ("current", new_runs[1], "experiments"),
        ("./shared", new_runs[0], "experiments"),
    ):
        result = invoke(workspace, "show", name)["result"]
        assert result["run"]["run_id"] == run and result["ledger"] == ledger
        parsed = _parser().parse_args(shlex.split(result["next"])[1:])
        assert parsed.command == "job" and parsed.target == run
        assert parsed.ledger == ("default" if ledger == "default" else bound.name)
    error = invoke(workspace, "show", "shared", code=2)["error"]
    assert error["code"] == "ambiguous_handle"
    assert "experiments" in error["message"] and "default" in error["message"]
    cross = invoke(workspace, "show", "./earlier", code=2)["error"]
    assert cross["code"] == "run_not_found"
    explicit = invoke(workspace, "--ledger", "default", "show", "./shared")["result"]
    assert explicit["run"]["run_id"] == old_runs[0]
    jobs = invoke(workspace, "show", "earlier", "--jobs")["result"]
    assert [row["job_name"] for row in jobs["items"]] == ["earlier-job"]
    assert jobs["ledger"] == jobs["items"][0]["ledger"] == "default"
    report_path = workspace[1] / "earlier.html"
    report = invoke(workspace, "report", "earlier", "--html", "--output", str(report_path))["result"]
    assert report["ledger"] == "default"
    assert "Ledger: default" in report_path.read_text()
    assert "earlier-job" in report_path.read_text()
    error = invoke(workspace, "report", "shared", "--html", "--output", str(report_path), code=2)["error"]
    assert error["code"] == "ambiguous_handle"
    summary = invoke(workspace, "summary")["result"]["items"]
    assert [(row["ledger"], row["headlines"]) for row in summary] == [
        ("experiments", {"running": 2}),
        ("default", {"running": 2}),
    ]
    events = invoke(workspace, "events")["result"]
    assert events == invoke(workspace, "--ledger", "experiments", "events")["result"]


def test_actions_only_hint_and_never_flush_the_other_ledger(cutover):
    workspace, old_runs, new_runs, bound = cutover
    default = workspace[2]
    state = Path(workspace[0]["XDG_STATE_HOME"]) / "rrun"
    client = Client(state, InProcessTransport(default), {"kind": "script"})
    client.spool.put(client._request("run.note", {"run_id": old_runs[1], "text": "pending in default"}))

    cleanup = invoke(workspace, "clean", "earlier", code=3)["result"]["runs"][0]
    assert cleanup["blockers"][0]["code"] == "run_not_found"
    assert "--ledger default" in cleanup["blockers"][0]["message"]
    assert cleanup["targets"] == [] and not cleanup["cleaned"]
    for args in (
        ("note", "earlier", "should not write"),
        ("wait", "earlier"),
        ("cancel", "earlier", "--reason", "mistaken input"),
        ("fetch", "earlier"),
        ("resubmit", "earlier", "--failed"),
        ("submit", "--resume", "earlier"),
    ):
        error = invoke(workspace, *args, code=2)["error"]
        assert error["code"] == "run_not_found"
        assert "--ledger default" in error["message"]
    assert len(client.spool.pending()) == 1
    with sqlite3.connect(default / "store.sqlite3") as db:
        assert not db.execute("SELECT 1 FROM notes").fetchall()
    invoke(workspace, "note", "shared", "go to the selected ledger")
    with sqlite3.connect(bound / "store.sqlite3") as db:
        assert db.execute("SELECT run_id FROM notes").fetchall() == [(new_runs[0],)]
    assert "--ledger" not in invoke(workspace, "note", "missing", "no match", code=2)["error"]["message"]
    reverse = invoke(workspace, "--ledger", "default", "note", "current", "wrong ledger", code=2)["error"]
    assert f"--ledger {bound.name}" in reverse["message"]


def test_report_refuses_a_default_store_replaced_after_matching(cutover, monkeypatch, capsys):
    workspace, _, _, _ = cutover
    env, repo, default = workspace
    for name in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(name, env[name])
    monkeypatch.chdir(repo)
    build_query = reads._ledger_query

    def query_until_replacement(config, ledger, identity, **options):
        query = build_query(config, ledger, identity, **options)

        def send(operation, values):
            result = query(operation, values)
            if ledger.name == "default" and operation == "run.show":
                default.rename(default.with_name("original-default"))
                with Store(default):
                    pass
            return result

        return send

    monkeypatch.setattr(reads, "_ledger_query", query_until_replacement)
    output = repo / "report.html"
    assert main(["report", "earlier", "--html", "--output", str(output), "--json"]) == 3
    assert "ledger_mismatch" in capsys.readouterr().out
    assert not output.exists()
