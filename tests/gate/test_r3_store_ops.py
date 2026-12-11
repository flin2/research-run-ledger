# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R3 store operations gate.

| Checkpoint | Package test |
| --- | --- |
| backup.validated | backup/test_backup_commands.py::test_cli_checkpoint_list_and_pruning |
| restore.paused | restore/test_restore.py::test_live_restore_checkpoint_and_resume |
| maintenance.installed | restore/test_restore.py::test_live_restore_resumes_after_database_install |
"""

import ast
from contextlib import closing
from pathlib import Path
import socket
import re
import sqlite3

import pytest

from client.test_replay import ACTOR_A, ACTOR_B, _backup, _insert_run, _table_state
from gate.test_r2_loop import call, fetch, shape, site
from rrun.client import Client, InProcessTransport, Unreachable, replay
from rrun.client import client as client_module
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401
from support.sites import write_config


TESTS = Path(__file__).resolve().parents[1]
CHECKPOINTS = {
    "backup.validated": "backup/test_backup_commands.py::test_cli_checkpoint_list_and_pruning",
    "restore.paused": "restore/test_restore.py::test_live_restore_checkpoint_and_resume",
    "maintenance.installed": "restore/test_restore.py::test_live_restore_resumes_after_database_install",
}


def run_tables(path):
    """Compare all rows of every table directly keyed by run ID."""
    with closing(sqlite3.connect(path)) as db:
        tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        result = {}
        for table in tables:
            columns = [row[1] for row in db.execute('PRAGMA table_info("{}")'.format(table))]
            if "run_id" in columns:
                columns = [column for column in columns if column != "received_at"]
                selected = ", ".join('"{}"'.format(column) for column in columns)
                result[table] = sorted(db.execute('SELECT {} FROM "{}"'.format(selected, table)).fetchall(), key=repr)
        return result


@pytest.mark.parametrize("managed", [False, True], ids=["default", "managed"])
def test_r2_runs_backup_and_restore(prepared, capsys, monkeypatch, tool_env, managed):  # noqa: F811
    repo, _scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    (base / "backups").mkdir()
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={
            "store": {"home": "local", "path": str(base / "store"), "ledgers": str(base / "ledgers")},
            "backup": {"targets": ["dir:" + str(base / "backups")]},
        },
    )
    root = base / "store"
    if managed:
        ledger = call(capsys, 0, "ledger", "init")["result"]["ledger"]
        root = base / "ledgers" / f"{ledger['name']}-{ledger['id']}"
        (repo / "rrun-project.toml").unlink()
        git(repo, "add", "rrun-project.toml", ".rrun/project.toml")
        git(repo, "commit", "-qm", "bind project ledger")
    shape(repo)
    runs = []
    for driver in ("slurm", "torque"):
        site(tool_env, base, driver)
        run = call(capsys, 0, "submit", "submit.toml")["result"]["run_id"]
        assert call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
        fetched = fetch(repo, run, "other-host", base / ("state-" + driver))
        assert (Path(fetched["destination"]) / "output" / "result").read_text() == "joined"
        runs.append(run)
    assert len(set(runs)) == 2
    original = run_tables(root / "store.sqlite3")
    assert {row[0] for row in original["runs"]} == set(runs)
    assert call(capsys, 0, "store", "stats")["result"]["database_bytes"] > 0
    call(capsys, 0, "backup", "create")
    listing = call(capsys, 0, "backup", "list")["result"]["targets"][0]["backups"]
    assert listing and listing[0]["size"] > 0
    before = (root / "store.sqlite3").read_bytes()
    call(capsys, 0, "restore", "--to", str(base / "restored"))
    assert (root / "store.sqlite3").read_bytes() == before
    assert run_tables(base / "restored/store.sqlite3") == original
    call(capsys, 0, "restore")
    assert run_tables(root / "store.sqlite3") == original


@pytest.mark.parametrize("managed", [False, True], ids=["default", "managed"])
def test_two_clients_replay_and_spool(tmp_path, monkeypatch, capsys, tool_env, managed):
    root = tmp_path / "store"
    (tmp_path / "backups").mkdir()
    write_config(
        tool_env,
        values={
            "store": {"path": str(root), "ledgers": str(tmp_path / "ledgers")},
            "backup": {"targets": ["dir:" + str(tmp_path / "backups")]},
        },
    )
    selection = []
    if managed:
        ledger = call(capsys, 0, "ledger", "create", "alpha")["result"]["ledger"]
        name = f"{ledger['name']}-{ledger['id']}"
        root = tmp_path / "ledgers" / name
        selection = ["--ledger", name]
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    a = Client(tmp_path / "state-a", InProcessTransport(root), ACTOR_A)
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-b")
    b = Client(tmp_path / "state-b", InProcessTransport(root), ACTOR_B)
    run = "alpha/20261205T1200Z-abcdef"
    with Store(root) as store:
        assert a.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
        _insert_run(store, run)
    call(capsys, 0, *selection, "backup", "create")
    assert b.write("run.takeover", {"run_id": run, "reason": "first"})["ok"]
    assert a.write("run.takeover", {"run_id": run, "reason": "second"})["ok"]
    with Store(root) as store:
        _backup(store.connection, tmp_path / "expected.sqlite3")
    with monkeypatch.context() as patch:

        def offline(_request):
            raise Unreachable("offline")

        patch.setattr(b.transport, "send", offline)
        pending = b.write("project.register", {"project_id": "b" * 32, "key": "bravo"})
    assert pending["error"]["code"] == "write_spooled"
    assert len(b.spool.pending()) == 1
    request = b.spool.read(b.spool.pending()[0])
    expected_root = tmp_path / "expected-store"
    expected_root.mkdir()
    with closing(sqlite3.connect(tmp_path / "expected.sqlite3")) as source:
        _backup(source, expected_root / "store.sqlite3")
    assert InProcessTransport(expected_root).send(request)["ok"]
    call(capsys, 0, *selection, "restore")
    assert replay(a)["held"]
    replay(b)
    replay(a)
    assert _table_state(root / "store.sqlite3") == _table_state(tmp_path / "expected.sqlite3")
    assert b.close_replay("both journals recovered")["ok"]
    b.flush()
    assert not b.spool.pending()
    assert run_tables(root / "store.sqlite3") == run_tables(expected_root / "store.sqlite3")
    actual = _table_state(root / "store.sqlite3")
    expected = _table_state(expected_root / "store.sqlite3")
    for table in expected.keys() - {"requests", "meta", "clients"}:
        assert actual[table] == expected[table], table
    with sqlite3.connect(root / "store.sqlite3") as db:
        assert db.execute("SELECT count(*) FROM projects WHERE project_id=?", ("b" * 32,)).fetchone()[0] == 1
        assert (
            db.execute("SELECT count(*) FROM requests WHERE request_id=?", (pending["request_id"],)).fetchone()[0] == 1
        )


@pytest.mark.parametrize(("name", "test"), CHECKPOINTS.items())
def test_checkpoint_package_coverage(name, test):
    path, function = test.split("::")
    source = (TESTS / path).read_text(encoding="utf-8")
    module = ast.parse(source)
    node = next(item for item in module.body if isinstance(item, ast.FunctionDef) and item.name == function)
    assert name in ast.get_source_segment(source, node)


def test_checkpoint_list_matches_plan():
    plan = TESTS.parent / "_plan/Plan.md"
    if not plan.exists():
        pytest.skip("private plan is not included in public releases")
    table = plan.read_text(encoding="utf-8").split("### Checkpoints", 1)[1].split("\n### ", 1)[0]
    expected = {
        match.group(1) for line in table.splitlines() if "R3.G" in line and (match := re.match(r"\| `([^`]+)`", line))
    }
    assert set(CHECKPOINTS) == expected
