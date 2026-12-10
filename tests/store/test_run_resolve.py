# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Resolution and complete records through the store protocol."""

import pytest

from rrun.store import Store
from test_protocol import insert_run, make_request, register_args


@pytest.fixture
def populated(tmp_path):
    with Store(tmp_path / "store") as store:
        for project_id, key in (("a" * 32, "alpha"), ("b" * 32, "bravo")):
            assert store.serve(make_request("project.register", register_args(project_id, key)))["ok"]
        first = "alpha/20260101T0000Z-abcdef"
        second = "bravo/20260101T0000Z-abcdef"
        third = "alpha/20260102T0000Z-123456"
        for run_id, project_id, at, label in (
            (first, "a" * 32, "2026-01-02T00:00:00.000000Z", "first"),
            (second, "b" * 32, "2026-01-03T00:00:00.000000Z", "shared"),
            (third, "a" * 32, "2026-01-01T00:00:00.000000Z", "shared"),
        ):
            insert_run(store.connection, project_id, run_id)
            store.connection.execute(
                "UPDATE runs SET registered_at = ?, label = ? WHERE run_id = ?", (at, label, run_id)
            )
        db = store.connection
        db.execute("INSERT INTO run_storage_places VALUES (?, 'scratch', '/site/scratch')", (first,))
        db.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, array_spec, outcome) "
            "VALUES (?, 'compute', 0, 'payload', '1-2', 'running')",
            (first,),
        )
        db.executemany(
            "INSERT INTO tasks (run_id, job_name, task_index, outcome) VALUES (?, 'compute', ?, 'pending')",
            [(first, 2), (first, 1)],
        )
        db.execute("INSERT INTO job_resources VALUES (?, 'compute', 'memory', '4G', '5G')", (first,))
        yield store, first, second, third


def resolve(store, handle, project_id=None):
    return store.serve(make_request("run.resolve", {"handle": handle, "project_id": project_id}))


def test_resolves_handle_forms_and_project_scope(populated):
    store, first, second, third = populated
    for handle, project_id, expected in (
        ("@last", None, second),
        ("@last", "a" * 32, first),
        ("alpha/@last", None, first),
        ("bravo/@last", None, second),
        ("alpha/shared", None, third),
        ("bravo/shared", None, second),
        ("alpha/abcdef", None, first),
        ("bravo/abcdef", None, second),
        ("alpha/20260101T0000Z-abcdef", "a" * 32, first),
        (first, None, first),
        ("20260102T0000Z-123456", None, third),
        ("first", None, first),
        ("1234", None, third),
        ("abcdef", "a" * 32, first),
        ("shared", "a" * 32, third),
        ("20260101T0000Z-abcdef", "b" * 32, second),
    ):
        reply = resolve(store, handle, project_id)
        assert reply["ok"], reply
        assert reply["result"]["run"]["run_id"] == expected
        assert "commit_seq" not in reply


@pytest.mark.parametrize(
    "handle,project,code",
    [
        ("abcdef", None, "ambiguous_handle"),
        ("alpha/2026", None, "ambiguous_handle"),
        ("alpha/@last", "b" * 32, "run_not_found"),
        ("alpha/first/extra", None, "invalid_handle"),
        ("alpha/", None, "invalid_handle"),
        ("unknown/foo", None, "run_not_found"),
        ("shared", None, "ambiguous_handle"),
        ("20260101T0000Z-abcdef", None, "ambiguous_handle"),
        ("missing", None, "run_not_found"),
        ("abc", None, "run_not_found"),
        ("first", "b" * 32, "run_not_found"),
        ("@last", "c" * 32, "run_not_found"),
    ],
)
def test_failed_resolution_names_handle(populated, handle, project, code):
    store, *_ = populated
    error = resolve(store, handle, project)["error"]
    assert error["code"] == code
    assert error["details"]["handle"] == handle
    assert not store.connection.in_transaction


def test_full_related_records(populated):
    store, first, *_ = populated
    result = resolve(store, first)["result"]
    db = store.connection
    assert set(result) == {"run", "project_key", "storage_places", "jobs"}
    assert result["run"] == dict(db.execute("SELECT * FROM runs WHERE run_id = ?", (first,)).fetchone())
    assert result["project_key"] == "alpha"
    assert result["storage_places"] == [
        dict(row) for row in db.execute("SELECT * FROM run_storage_places WHERE run_id = ?", (first,))
    ]
    job = result["jobs"][0]
    assert {k: v for k, v in job.items() if k not in {"tasks", "resources"}} == dict(
        db.execute("SELECT * FROM jobs WHERE run_id = ?", (first,)).fetchone()
    )
    assert job["tasks"] == [
        dict(row) for row in db.execute("SELECT * FROM tasks WHERE run_id = ? ORDER BY task_index", (first,))
    ]
    assert job["resources"] == [
        dict(row) for row in db.execute("SELECT * FROM job_resources WHERE run_id = ?", (first,))
    ]
    assert resolve(store, "@last")["result"]["jobs"] == []


@pytest.mark.parametrize(
    "args",
    [
        {},
        {"handle": "x"},
        {"handle": 1, "project_id": None},
        {"handle": "x", "project_id": 2},
        {"handle": "x", "project_id": None, "extra": 1},
    ],
)
def test_bad_arguments(populated, args):
    store, *_ = populated
    assert store.serve(make_request("run.resolve", args))["error"]["code"] == "bad_request"


def test_last_tie_break(populated):
    store, first, _, third = populated
    store.connection.execute("UPDATE runs SET registered_at='2026-02-01T00:00:00Z' WHERE project_id=?", ("a" * 32,))
    assert resolve(store, "alpha/@last")["result"]["run"]["run_id"] == min(first, third)


def test_show_job_and_wait_agree(populated, tmp_path, monkeypatch):
    from types import SimpleNamespace

    from rrun.codes import LedgerError
    from rrun.commands import inspect, reads, wait
    from rrun.sites.project import init_project

    store, first, second, third = populated

    class Client:
        def query(self, operation, args):
            return store.serve(make_request(operation, args))

    client = Client()
    monkeypatch.setattr(
        reads, "_query", lambda args, operation, values: store.serve(make_request(operation, values))["result"]
    )
    args = SimpleNamespace(run=None, jobs=False, events=False, manifest=False, cursor=None, limit=50)
    for key, project_last in (("alpha", first), ("bravo", second)):
        directory = tmp_path / key
        directory.mkdir()
        init_project(directory, key=key)
        monkeypatch.chdir(directory)
        for handle, expected in (
            ("@last", second),
            ("./@last", project_last),
            ("alpha/@last", first),
            ("bravo/shared", second),
            ("alpha/shared", third),
            ("alpha/abcdef", first),
            (first, first),
        ):
            args.run = handle
            assert reads.show(args)["run"]["run_id"] == expected
            assert inspect._run(client, handle)["run"]["run_id"] == expected
            assert wait._resolve(client, handle, None)["run_id"] == expected
        for action in (lambda: inspect._run(client, "shared"), lambda: wait._resolve(client, "shared", None)):
            with pytest.raises(LedgerError) as error:
                action()
            assert error.value.code == "ambiguous_handle"
