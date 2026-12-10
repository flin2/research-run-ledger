# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Project handle rewriting across the client command entry points."""

from types import SimpleNamespace

import pytest

from rrun.codes import LedgerError
from rrun.commands import inspect, reads, wait
from rrun.sites.project import init_project, expand_run_handle


class Client:
    def __init__(self):
        self.handles = []

    def query(self, operation, args):
        self.handles.append(args["handle"])
        return {"ok": True, "result": {"run": {"run_id": args["handle"]}}}


def test_local_project_handle_commands(tmp_path, monkeypatch):
    client = Client()
    for key in ("alpha", "bravo"):
        directory = tmp_path / key
        directory.mkdir()
        init_project(directory, key=key)
        monkeypatch.chdir(directory)
        expected = key + "/@last"
        assert expand_run_handle("./@last") == expected
        assert inspect._run(client, "./@last")["run"]["run_id"] == expected
        assert wait._resolve(client, "./@last", None)["run_id"] == expected
        monkeypatch.setattr(reads, "_query", lambda args, op, values: values)
        args = SimpleNamespace(run="./@last", jobs=False, events=False, manifest=False, cursor=None, limit=50)
        assert reads.show(args)["handle"] == expected
    monkeypatch.chdir(tmp_path)
    for function in (
        lambda: expand_run_handle("./@last"),
        lambda: inspect._run(client, "./@last"),
        lambda: wait._resolve(client, "./@last", None),
        lambda: reads.show(args),
    ):
        with pytest.raises(LedgerError) as error:
            function()
        assert error.value.code == "project_not_found"
    assert expand_run_handle("cluster1:123") == "cluster1:123"


def test_scoped_label_with_colon_is_not_a_bare_job(monkeypatch):
    class Resolved(Exception):
        pass

    def resolved(*args):
        raise Resolved(args[-1])

    monkeypatch.setattr(inspect, "_context", lambda args: (None, None))
    monkeypatch.setattr(inspect, "_run", resolved)
    with pytest.raises(Resolved):
        inspect.job(SimpleNamespace(target="alpha/name:variant"))
    monkeypatch.setattr(wait, "load_ledger_config", lambda: None)
    monkeypatch.setattr(wait, "build_client", lambda *args: None)
    monkeypatch.setattr(wait, "_resolve", resolved)
    args = SimpleNamespace(_watch=None, items=["alpha/name:variant"], deadline="1s", poll=1)
    with pytest.raises(Resolved):
        wait.wait(args)
