# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R0 protocol gate against the in-process and command-line stores.

In-process coverage lives in tests/client/test_client.py.

Lost replies are covered by test_dropped_reply_resends_same_request_and_journals_once.

Ordered flushing is covered by test_unreachable_writes_spool_then_flush_in_filename_order.
"""

from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from rrun.client import Client, InProcessTransport, SubprocessTransport, Unreachable
from rrun.commands import admin
from rrun.store import Store
from rrun.store.maintenance import install_database
from support.launcher import TESTS


ACTOR = {"kind": "person", "user": "alice"}


def args(index):
    return {"project_id": format(index + 1, "032x"), "key": "project-{}".format(index)}


class SwitchTransport:
    def __init__(self, inner):
        self.inner = inner
        self.reachable = True
        self.launch_checkpoint = False
        self.stopped = None
        self.sent = []

    def send(self, request):
        if not self.reachable:
            raise Unreachable("store offline")
        if request["op"] == "project.register":
            self.sent.append(request.copy())
            if self.launch_checkpoint:
                import os

                env = os.environ.copy()
                env["RRUN_TEST"] = "checkpoint=serve.committed"
                env["RRUN_TEST_HOST_ID"] = "host-a"
                self.stopped = subprocess.run(
                    [sys.executable, str(TESTS / "support" / "launcher.py"), "rrun", "serve"],
                    input=json.dumps(request) + "\n",
                    capture_output=True,
                    text=True,
                    env=env,
                    check=False,
                )
                self.launch_checkpoint = False
                assert self.stopped.returncode == 86, self.stopped.stderr
                assert self.stopped.stdout == ""
                raise Unreachable("service stopped before reply")
        return self.inner.send(request)


@pytest.fixture
def path(store_kind, tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    for name, directory in (("HOME", "home"), ("XDG_CONFIG_HOME", "config"), ("XDG_STATE_HOME", "xdg-state")):
        monkeypatch.setenv(name, str(tmp_path / directory))
    config = tmp_path / "config" / "rrun"
    config.mkdir(parents=True)
    (config / "config.toml").write_text("[store]\npath = {}\n".format(json.dumps(str(store_path))), encoding="utf-8")
    if store_kind == "serve":
        executable = Path(sys.executable).parent / "rrun"
        if not executable.is_file():
            executable = shutil.which("rrun")
        assert executable, "rrun console script is unavailable"
        inner = SubprocessTransport([str(executable), "serve"])
    else:
        inner = InProcessTransport(store_path)
    return store_path, SwitchTransport(inner)


def counts(store_path):
    with Store(store_path) as store:
        return tuple(
            store.connection.execute("SELECT COUNT(*) FROM " + table).fetchone()[0] for table in ("requests", "events")
        )


@pytest.mark.parametrize("store_kind", ["serve"])
def test_stored_reply_after_lost_response(path, tmp_path):
    store_path, transport = path
    client = Client(tmp_path / "state", transport, ACTOR)
    transport.launch_checkpoint = True
    first = client.write("project.register", args(0))
    assert first["error"]["code"] == "write_spooled"
    (name,) = client.spool.pending()
    original = client.spool.read(name)
    with Store(store_path) as store:
        saved = json.loads(store.connection.execute("SELECT reply_json FROM requests").fetchone()[0])
    assert saved["commit_seq"] == 1
    assert counts(store_path) == (1, 1)
    result = client.flush()
    entry = client.journal.entries()[0]
    assert result.results[original["request_id"]][0] == "applied"
    assert transport.sent == [original, original]
    assert entry["reply"] == saved
    assert entry["commit_seq"] == saved["commit_seq"]
    assert len(client.journal.entries()) == 1
    assert client.spool.pending() == []
    assert counts(store_path) == (1, 1)


@pytest.mark.parametrize("store_kind", ["serve"])
def test_offline_spool_flushes_in_order(path, tmp_path):
    store_path, transport = path
    client = Client(tmp_path / "state", transport, ACTOR)
    transport.reachable = False
    replies = [client.write("project.register", args(i)) for i in range(2)]
    assert [reply["error"]["code"] for reply in replies] == ["write_spooled"] * 2
    names = client.spool.pending()
    assert len(names) == 2 and names == sorted(names)
    pending = [client.spool.read(name)["request_id"] for name in names]
    assert pending == [reply["request_id"] for reply in replies]
    transport.reachable = True
    report = client.flush()
    entries = client.journal.entries()
    assert [entry["request"]["request_id"] for entry in entries] == pending
    assert [entry["commit_seq"] for entry in entries] == [1, 2]
    assert all(report.results[rid][0] == "applied" for rid in pending)
    assert client.spool.pending() == []
    assert counts(store_path) == (2, 2)


@pytest.mark.parametrize("store_kind", ["in-process", "serve"])
def test_restore_replays_before_outstanding_write(path, tmp_path, monkeypatch):
    store_path, transport = path
    client = Client(tmp_path / "state-a", transport, ACTOR)
    source = tmp_path / "backup.sqlite3"
    with Store(store_path) as store, closing(sqlite3.connect(source)) as backup:
        store.connection.backup(backup)
    acknowledged = client.write("project.register", args(0))
    assert acknowledged["commit_seq"] == 1
    transport.reachable = False
    outstanding = client.write("project.register", args(1))
    assert outstanding["error"]["code"] == "write_spooled"
    transport.reachable = True
    install_database(store_path, source)
    blocked = transport.send(client._request("project.register", args(2)))
    assert blocked["error"]["code"] == "maintenance"
    monkeypatch.setattr(admin, "build_client", lambda args: client)
    report = admin.repair_replay(SimpleNamespace(close=False, reason=None))
    assert [item["commit_seq"] for item in report["applied"]] == [1]
    assert report["applied"][0]["reply"] == acknowledged
    assert len(client.spool.pending()) == 1
    assert client.close_replay("all journals replayed")["commit_seq"] == 2
    entries = client.journal.entries()
    assert [entry["commit_seq"] for entry in entries] == [1, 2, 3]
    assert entries[-1]["request"]["request_id"] == outstanding["request_id"]
    assert client.spool.pending() == []
    assert client.flush().results == {}
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 2
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 2
        assert (
            store.connection.execute(
                "SELECT COUNT(*) FROM requests WHERE request_id = ?", (outstanding["request_id"],)
            ).fetchone()[0]
            == 1
        )
