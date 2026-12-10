# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Replay-window ordering, maintenance exclusion, and interrupted installation tests."""

from contextlib import closing
import fcntl
import shutil
import sqlite3
import threading
import uuid

import pytest

from rrun.codes import LedgerError
from rrun.store import Store, maintenance
from rrun.store.locks import FileLock, install_marker_path
from rrun.store.maintenance import install_database
from rrun.store.schema import format_time
from support.launcher import run_launched


ACTOR = {"kind": "person", "user": "alice"}


def _request(op, args, *, replay=None, request_id=None):
    request = {
        "protocol": 1,
        "request_id": str(uuid.uuid4()) if request_id is None else request_id,
        "op": op,
        "client": {"client_id": "client-a", "host_id": "host-a"},
        "actor": dict(ACTOR),
        "observed_at": format_time(),
        "args": args,
    }
    if replay is not None:
        request["replay"] = {"commit_seq": replay}
    return request


def _backup(connection, path):
    with closing(sqlite3.connect(path)) as destination:
        connection.backup(destination)


def _install_target(args):
    store_path, source = args
    with Store(store_path) as store:
        install_database(store, source)
    return 0


def test_replay_holds_gaps_then_closes_and_resumes_writes(tmp_path):
    store_path = tmp_path / "store"
    source = tmp_path / "restore.sqlite3"
    with Store(store_path) as store:
        assert store.serve(_request("project.register", {"project_id": "a" * 32, "key": "alpha"}))["commit_seq"] == 1
        _backup(store.connection, source)
        second_request = _request("project.register", {"project_id": "b" * 32, "key": "bravo"})
        third_request = _request("project.register", {"project_id": "c" * 32, "key": "charlie"})
        fourth_request = _request("project.register", {"project_id": "d" * 32, "key": "delta"})
        fifth_request = _request("project.register", {"project_id": "e" * 32, "key": "echo"})
        assert store.serve(second_request)["commit_seq"] == 2
        assert store.serve(third_request)["commit_seq"] == 3
        assert store.serve(fourth_request)["commit_seq"] == 4
        assert store.serve(fifth_request)["commit_seq"] == 5

        install_database(store, source)
        before = store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
        maintenance = store.serve(_request("project.register", {"project_id": "f" * 32, "key": "foxtrot"}))
        assert maintenance["error"]["code"] == "maintenance"
        assert maintenance["error"]["retry"] is True
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == before

        held = store.serve(dict(fifth_request, replay={"commit_seq": 5}))
        assert held["error"]["code"] == "replay_out_of_order"
        assert held["error"]["retry"] is True
        assert store.serve(_request("replay.status", {}))["result"]["missing_commit_seqs"] == [
            2,
            3,
            4,
            5,
        ]

        replayed_second = store.serve(dict(second_request, replay={"commit_seq": 2}))
        assert replayed_second["ok"] is True
        assert replayed_second["commit_seq"] == 2
        assert store.serve(dict(third_request, replay={"commit_seq": 3}))["commit_seq"] == 3
        assert store.serve(dict(fourth_request, replay={"commit_seq": 4}))["commit_seq"] == 4
        assert store.serve(dict(fifth_request, replay={"commit_seq": 5}))["commit_seq"] == 5
        assert store.serve(dict(fifth_request, replay={"commit_seq": 5})) == store.serve(
            dict(fifth_request, replay={"commit_seq": 5})
        )

        never_arrived = _request("project.register", {"project_id": "9" * 32, "key": "golf"}, replay=7)
        assert store.serve(never_arrived)["error"]["code"] == "replay_out_of_order"
        status = store.serve(_request("replay.status", {}))["result"]
        closed = store.serve(
            _request("replay.close", {"reason": "restore is complete", "window_opened_at": status["opened_at"]})
        )
        assert closed["ok"] is True
        assert closed["result"]["never_replayed"] == [6, 7]
        assert closed["commit_seq"] == 8

        status = store.serve(_request("replay.status", {}))["result"]
        assert status["open"] is False
        assert status["missing_commit_seqs"] == []
        assert status["never_replayed"] == [6, 7]
        stored_count = store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
        closed_duplicate = store.serve(dict(third_request, replay={"commit_seq": 3}))
        assert closed_duplicate["error"]["code"] == "replay_window_closed"
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == stored_count
        after_close = store.serve(dict(never_arrived, replay={"commit_seq": 7}))
        assert after_close["error"]["code"] == "replay_window_closed"
        assert store.serve(_request("project.register", {"project_id": "f" * 32, "key": "foxtrot"}))["commit_seq"] == 9


def test_replay_is_refused_without_a_window_and_install_rejects_open_window(tmp_path):
    source = tmp_path / "source.sqlite3"
    with Store(tmp_path / "store") as store:
        _backup(store.connection, source)
        request = _request("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert store.serve(dict(request, replay={"commit_seq": 1}))["error"]["code"] == "bad_request"
        close = _request("replay.close", {"reason": "nothing to replay", "window_opened_at": format_time()})
        refused = store.serve(close)
        assert refused["error"]["code"] == "replay_window_changed"
        assert "commit_seq" not in refused
        install_database(store, source)
        with pytest.raises(LedgerError) as raised:
            install_database(store, source)
        assert raised.value.code == "replay_window_open"


def test_invalid_install_source_is_refused(tmp_path):
    with Store(tmp_path / "store") as store:
        invalid = tmp_path / "invalid.sqlite3"
        invalid.write_text("not sqlite", encoding="utf-8")
        with pytest.raises(LedgerError) as raised:
            install_database(store, invalid)
        assert raised.value.code == "install_source_invalid"


@pytest.mark.parametrize("damaged", [False, True], ids=["missing", "damaged"])
def test_install_replaces_missing_or_damaged_live_database(tmp_path, damaged):
    store_path = tmp_path / "store"
    source = tmp_path / "source.sqlite3"
    with Store(store_path) as store:
        store_id = store.store_id
        _backup(store.connection, source)
        database = store.database_path

    originals = {"": b"corrupt database header", "-wal": b"wal bytes", "-shm": b"shm bytes"}
    if damaged:
        for suffix, content in originals.items():
            database.with_name(database.name + suffix).write_bytes(content)
    else:
        database.unlink()

    with pytest.raises(LedgerError) as raised:
        install_database(store_path, source)
    assert raised.value.code == "install_source_invalid"
    if not damaged:
        assert not database.exists()

    result = install_database(store_path, source, allow_other_store=True)
    with Store(store_path) as restored:
        assert restored.store_id == store_id
        assert restored.serve(_request("replay.status", {}))["result"]["open"]

    if damaged:
        for suffix, content in originals.items():
            with open(result["pre_restore"] + suffix, "rb") as preserved:
                assert preserved.read() == content
    else:
        assert result["pre_restore"] is None
        assert not (store_path / "pre-restore").exists()


def test_install_includes_commits_from_source_wal(tmp_path):
    source_home = tmp_path / "source"
    with Store(source_home):
        pass
    with Store(source_home) as source, Store(tmp_path / "store") as store:
        request = _request("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert source.serve(request)["commit_seq"] == 1
        uri = source.database_path.as_uri() + "?immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as main_only:
            assert main_only.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0

        result = install_database(store, source.database_path, allow_other_store=True)
        assert result["restored_commit_seq"] == 1
        assert store.connection.execute("SELECT key FROM projects").fetchone()[0] == "alpha"


def test_install_resumes_before_copy_when_source_is_identical(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    source = tmp_path / "source.sqlite3"
    with Store(store_path) as store:
        database = store.database_path
    shutil.copyfile(database, source)

    def stop_before_copy(*args, **kwargs):
        raise RuntimeError("interrupted before pre-restore copy")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_pre_restore_copy", stop_before_copy)
        with pytest.raises(RuntimeError, match="interrupted before pre-restore copy"):
            install_database(store_path, source)
    assert install_marker_path(store_path).exists()
    assert list((store_path / "pre-restore").glob("store-*.sqlite3")) == []

    result = install_database(store_path, source)
    copies = list((store_path / "pre-restore").glob("store-*.sqlite3"))
    assert [str(path) for path in copies] == [result["pre_restore"]]
    with closing(sqlite3.connect(copies[0])) as preserved:
        assert preserved.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0


def test_install_resumes_after_rename_before_marker_update(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    source = tmp_path / "source.sqlite3"
    with Store(store_path) as store:
        _backup(store.connection, source)
        request = _request("project.register", {"project_id": "a" * 32, "key": "alpha"})
        assert store.serve(request)["commit_seq"] == 1

    write_marker = maintenance._write_marker

    def stop_after_rename(path, marker):
        if marker["phase"] == "renamed":
            raise RuntimeError("interrupted after rename")
        write_marker(path, marker)

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_write_marker", stop_after_rename)
        with pytest.raises(RuntimeError, match="interrupted after rename"):
            install_database(store_path, source)

    pre_restore = list((store_path / "pre-restore").glob("store-*.sqlite3"))
    assert len(pre_restore) == 1
    with closing(sqlite3.connect(pre_restore[0])) as preserved:
        assert preserved.execute("SELECT key FROM projects").fetchone()[0] == "alpha"
    result = install_database(store_path, source)
    assert result["pre_restore"] == str(pre_restore[0])
    assert result["restored_commit_seq"] == 0
    assert list((store_path / "pre-restore").glob("store-*.sqlite3")) == pre_restore


def test_store_opening_during_install_writes_to_installed_database(tmp_path, monkeypatch):
    store_path = tmp_path / "store"
    source = tmp_path / "source.sqlite3"
    with Store(store_path) as store:
        _backup(store.connection, source)

    recording_identity = threading.Event()
    resume_open = threading.Event()
    installed = threading.Event()
    allow_write = threading.Event()
    failures = []
    replies = []
    original_signature = Store._signature

    def signature(store):
        if threading.current_thread() is opener and not recording_identity.is_set():
            recording_identity.set()
            assert resume_open.wait(5)
        return original_signature(store)

    def open_and_write():
        try:
            with Store(store_path) as store:
                assert allow_write.wait(5)
                replies.append(store.serve(_request("project.register", {"project_id": "a" * 32, "key": "alpha"})))
        except BaseException as exc:
            failures.append(exc)

    def install_and_close():
        try:
            install_database(store_path, source)
            with Store(store_path) as store:
                status = store.serve(_request("replay.status", {}))["result"]
                close = _request("replay.close", {"reason": "replay complete", "window_opened_at": status["opened_at"]})
                assert store.serve(close)["ok"]
        except BaseException as exc:
            failures.append(exc)
        finally:
            installed.set()

    monkeypatch.setattr(Store, "_signature", signature)
    opener = threading.Thread(target=open_and_write)
    installer = threading.Thread(target=install_and_close)
    opener.start()
    try:
        assert recording_identity.wait(5)
        try:
            with FileLock(store_path / "maintenance.lock", fcntl.LOCK_EX, nonblocking=True):
                opening_locked = False
        except BlockingIOError:
            opening_locked = True
        installer.start()
        if not opening_locked:
            assert installed.wait(5)
        resume_open.set()
        assert installed.wait(5)
    finally:
        resume_open.set()
        allow_write.set()
        opener.join(timeout=5)
        if installer.ident is not None:
            installer.join(timeout=5)

    assert failures == []
    assert replies[0]["commit_seq"] == 2
    with Store(store_path) as store:
        assert store.connection.execute("SELECT key FROM projects").fetchone()[0] == "alpha"


def test_maintenance_lock_returns_retryable_reply_while_held(tmp_path):
    store_path = tmp_path / "store"
    with Store(store_path) as store:
        lock = FileLock(store_path / "maintenance.lock", fcntl.LOCK_EX)
        try:
            reply = store.serve(_request("project.register", {"project_id": "a" * 32, "key": "alpha"}))
        finally:
            lock.release()
        assert reply["error"]["code"] == "maintenance"
        assert reply["error"]["retry"] is True
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0


def test_install_waits_for_an_inflight_sqlite_writer(tmp_path):
    store_path = tmp_path / "store"
    source = tmp_path / "source.sqlite3"
    with Store(store_path) as store, closing(store.open_connection()) as writer:
        _backup(store.connection, source)
        writer.execute("BEGIN IMMEDIATE")
        finished = threading.Event()
        failures = []

        def install():
            try:
                install_database(store_path, source)
            except BaseException as exc:
                failures.append(exc)
            finally:
                finished.set()

        thread = threading.Thread(target=install)
        thread.start()
        assert not finished.wait(0.05)
        writer.execute("ROLLBACK")
        thread.join(timeout=5)

        assert finished.is_set()
        assert failures == []


def test_install_checkpoint_resumes_without_second_pre_restore_copy(tmp_path):
    store_path = tmp_path / "store"
    source = tmp_path / "source.sqlite3"
    with Store(store_path) as store:
        _backup(store.connection, source)
        store.serve(_request("project.register", {"project_id": "a" * 32, "key": "alpha"}))

    stopped = run_launched(
        "store.test_replay:_install_target",
        [str(store_path), str(source)],
        env={"RRUN_TEST": "checkpoint=maintenance.installed"},
    )
    assert stopped.returncode == 86
    marker = install_marker_path(store_path)
    assert marker.is_file()
    pre_restore = list((store_path / "pre-restore").glob("store-*.sqlite3"))
    assert len(pre_restore) == 1

    with Store(store_path) as store:
        blocked = store.serve(_request("project.register", {"project_id": "b" * 32, "key": "bravo"}))
        assert blocked["error"]["code"] == "maintenance"
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0
        resumed = install_database(store, source)
        status = store.serve(_request("replay.status", {}))["result"]
    assert resumed["pre_restore"] == str(pre_restore[0])
    assert not marker.exists()
    assert status["open"] is True
    assert status["restored_commit_seq"] == 0
    assert list((store_path / "pre-restore").glob("store-*.sqlite3")) == pre_restore
