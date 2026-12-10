# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Client, subprocess service, spool, journal and checkpoint tests."""

import fcntl
import io
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from rrun.client import Client, InProcessTransport, SubprocessTransport, Unreachable
from rrun.client import client as client_module
from rrun.client.journal import Journal
from rrun.client.machine import host_identity
from rrun.client.spool import Spool
from rrun.codes import LedgerError, lookup
from rrun.endpoint import manifest as endpoint_manifest
from rrun import store as store_module
from rrun.store import Store
from rrun.store.protocol import reply_error
from rrun.store.serve import serve_main
from rrun.store.schema import format_time
from support.launcher import ROOT, run_launched


ACTOR = {"kind": "person", "user": "alice"}


class ToggleTransport:
    def __init__(self, store_path: Path, reachable: bool = False) -> None:
        self.local = InProcessTransport(store_path)
        self.reachable = reachable

    def send(self, request):
        if not self.reachable:
            raise Unreachable("test store is offline")
        return self.local.send(request)


class DropOnceTransport:
    def __init__(self, store_path: Path) -> None:
        self.local = InProcessTransport(store_path)
        self.dropped = False

    def send(self, request):
        reply = self.local.send(request)
        if request["op"] == "project.register" and not self.dropped:
            self.dropped = True
            raise Unreachable("reply was dropped")
        return reply


class RecordingUnreachableTransport:
    def __init__(self) -> None:
        self.operations = []

    def send(self, request):
        self.operations.append(request["op"])
        raise Unreachable("test store is offline")


def _register_args(index: int = 0) -> dict[str, str]:
    return {"project_id": format(index + 1, "032x"), "key": "project-{}".format(index)}


def _insert_run(store_path: Path, run_id: str) -> None:
    with Store(store_path) as store:
        actor_id = store.connection.execute(
            "SELECT registered_by FROM projects WHERE project_id = ?", ("1".zfill(32),)
        ).fetchone()[0]
        at = format_time()
        runname = run_id.split("/", 1)[1]
        store.connection.execute(
            "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
            "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, "
            "site_data_changed_at) VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
            (run_id, "1".zfill(32), runname, at, actor_id, at, at, at, at, at),
        )


def _project_count(store_path: Path, project_id: str) -> int:
    with Store(store_path) as store:
        return store.connection.execute("SELECT COUNT(*) FROM projects WHERE project_id = ?", (project_id,)).fetchone()[
            0
        ]


def test_unreachable_writes_spool_then_flush_in_filename_order(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    transport = ToggleTransport(store_path)
    client = Client(tmp_path / "state", transport, ACTOR)

    results = [client.write("project.register", _register_args(i)) for i in range(3)]

    assert [result["error"]["code"] for result in results] == ["write_spooled"] * 3
    assert lookup("write_spooled").exit_class == 6
    assert lookup("write_spooled").retry is True
    names = client.spool.pending()
    assert len(names) == 3
    assert names == sorted(names)
    transport.reachable = True

    client.query("store.hello", {})

    entries = client.journal.entries()
    assert [entry["request"]["args"]["project_id"] for entry in entries] == [format(i + 1, "032x") for i in range(3)]
    assert [entry["commit_seq"] for entry in entries] == [1, 2, 3]
    assert client.spool.pending() == []


def test_client_sends_to_real_subprocess_serve(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    transport = SubprocessTransport([sys.executable, "-m", "rrun.store.serve", "--store", str(store_path)])
    client = Client(tmp_path / "state", transport, ACTOR)

    reply = client.write("project.register", _register_args())

    assert reply["ok"] is True
    assert reply["commit_seq"] == 1
    assert client.spool.pending() == []
    assert client.journal.entries()[0]["reply"] == reply


def test_subprocess_kind_reply_round_trips_unicode_line_separator(tmp_path: Path) -> None:
    transport = SubprocessTransport([sys.executable, "-m", "rrun.store.serve", "--store", str(tmp_path / "store")])
    client = Client(tmp_path / "state", transport, ACTOR)
    kind = "before\u2028after"

    reply = client.query("kinds.effective", {"kind": kind})

    assert reply["error"]["code"] == "bad_request"
    assert reply["error"]["details"]["kind"] == kind


def test_dropped_reply_resends_same_request_and_journals_once(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    transport = DropOnceTransport(store_path)
    client = Client(tmp_path / "state", transport, ACTOR)

    first = client.write("project.register", _register_args())
    assert first["error"]["code"] == "write_spooled"
    pending = client.spool.pending()
    request_id = client.spool.read(pending[0])["request_id"]

    report = client.flush()

    assert report.results[request_id][0] == "applied"
    assert client.spool.pending() == []
    assert len(client.journal.entries()) == 1
    assert _project_count(store_path, format(1, "032x")) == 1
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


def test_register_resends_same_request_and_never_spools(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    client = Client(tmp_path / "state", DropOnceTransport(store_path), ACTOR)

    reply = client.register("project.register", _register_args())

    assert reply["ok"] is True
    assert client.spool.pending() == []
    assert len(client.journal.entries()) == 1
    assert client.journal.entries()[0]["reply"] == reply
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1

    offline = Client(tmp_path / "offline-state", ToggleTransport(store_path), ACTOR)
    with pytest.raises(LedgerError) as unreachable:
        offline.register("project.register", _register_args(1))
    assert unreachable.value.code == "store_unreachable"
    request_id = unreachable.value.details["request_id"]
    assert request_id in str(unreachable.value)
    assert offline.spool.pending() == []
    offline.transport.reachable = True
    retried = offline.register("project.register", _register_args(1), request_id=request_id)
    assert retried["ok"] is True
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 2


def test_register_retry_journals_the_envelope_that_committed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store_path = tmp_path / "store"
    state_dir = tmp_path / "state"
    dropped = []
    saved_on_send = []

    class DropBothReplies(InProcessTransport):
        def send(self, request):
            if request["op"] != "project.register":
                return super().send(request)
            saved_on_send.append(
                [json.loads(path.read_text(encoding="utf-8")) for path in (state_dir / "register").glob("*.json")]
            )
            super().send(request)
            dropped.append(request)
            raise Unreachable("reply dropped after commit")

    client = Client(state_dir, DropBothReplies(store_path), ACTOR)
    monkeypatch.setattr(client_module, "format_time", lambda: "2026-12-05T12:00:00.000000Z")
    with pytest.raises(LedgerError) as unreachable:
        client.register("project.register", _register_args())
    request_id = unreachable.value.details["request_id"]
    envelopes = list((state_dir / "register").glob("*.json"))
    saved = [json.loads(path.read_text(encoding="utf-8")) for path in envelopes]

    monkeypatch.setattr(client_module, "format_time", lambda: "2026-12-05T12:00:01.000000Z")
    retry = Client(state_dir, InProcessTransport(store_path), ACTOR)
    reply = retry.register("project.register", _register_args(), request_id=request_id)

    assert reply["ok"] is True
    entry = retry.journal.entries()[0]
    assert entry["request"] == dropped[0] == dropped[1]
    assert saved_on_send == [saved, saved]
    assert saved == [dropped[0]]
    assert (retry.journal.dir / envelopes[0].name).is_file()
    assert not envelopes[0].exists()
    with Store(store_path) as store:
        observed_at = store.connection.execute("SELECT client_observed_at FROM requests").fetchone()
        assert observed_at[0] == entry["request"]["observed_at"]


def test_concurrent_registration_retries_share_one_journal_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store_path = tmp_path / "store"
    state_dir = tmp_path / "state"
    transport = ToggleTransport(store_path)
    origin = Client(state_dir, transport, ACTOR)
    with pytest.raises(LedgerError) as unreachable:
        origin.register("project.register", _register_args())
    request_id = unreachable.value.details["request_id"]
    transport.reachable = True

    barrier = threading.Barrier(2)
    find_existing = Journal._existing

    def find_before_either_retry_publishes(journal, rid):
        existing = find_existing(journal, rid)
        barrier.wait(timeout=10)
        return existing

    monkeypatch.setattr(Journal, "_existing", find_before_either_retry_publishes)

    def retry_registration():
        client = Client(state_dir, transport, ACTOR)
        return client.register("project.register", _register_args(), request_id=request_id)

    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(retry_registration)
        second = executor.submit(retry_registration)
        assert first.result() == second.result()

    assert len(list(origin.journal.dir.glob("*.json"))) == 1
    assert list((state_dir / "register").glob("*.json")) == []


def test_register_retry_refuses_id_without_saved_envelope(tmp_path: Path) -> None:
    client = Client(tmp_path / "state", InProcessTransport(tmp_path / "store"), ACTOR)
    request_id = client._request("project.register", _register_args())["request_id"]

    with pytest.raises(LedgerError, match="no saved registration envelope") as missing:
        client.register("project.register", _register_args(), request_id=request_id)

    assert missing.value.details["request_id"] == request_id
    assert client.journal.entries() == []


@pytest.mark.parametrize("via_service", [False, True])
def test_store_open_contention_spools_then_applies_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, via_service: bool
) -> None:
    store_path = tmp_path / "store"
    monkeypatch.setattr(store_module, "BUSY_TIMEOUT_MS", 1)
    transport = InProcessTransport(store_path)

    def send_via_service(request):
        stdout = io.StringIO()
        assert serve_main(io.StringIO(json.dumps(request)), stdout, str(store_path)) == 0
        return json.loads(stdout.getvalue())

    if via_service:
        monkeypatch.setattr(transport, "send", send_via_service)
    client = Client(tmp_path / "state", transport, ACTOR)
    with Store(store_path) as store, closing(store.open_connection()) as writer:
        writer.execute("BEGIN IMMEDIATE")
        reply = client.write("project.register", _register_args())
        assert reply["error"]["code"] == "write_spooled"
        assert reply["error"]["details"]["reason"] == "store_busy"
        assert len(client.spool.pending()) == 1

    report = client.flush()
    assert report.results[reply["request_id"]][0] == "applied"
    assert client.flush().results == {}
    assert len(client.journal.entries()) == 1
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


@pytest.mark.parametrize("rejected", [False, True])
def test_flush_cleans_journaled_request_after_store_reply_expires(tmp_path: Path, rejected: bool) -> None:
    store_path = tmp_path / "store"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR)
    if rejected:
        assert client.write("project.register", _register_args())["ok"]
    args = _register_args()
    if rejected:
        args["project_id"] = "b" * 32
    request = client._request("project.register", args)
    name = client.spool.put(request)
    reply = client.transport.send(request)
    assert reply["ok"] is (not rejected)
    client.journal.record(name, request, reply)
    with Store(store_path) as store:
        store.connection.execute("UPDATE requests SET reply_json = NULL WHERE request_id = ?", (request["request_id"],))

    report = client.flush()

    assert report.remaining == 0
    assert client.journal.entries()[-1]["reply"] == reply


@pytest.mark.parametrize("via_client", [False, True])
def test_state_creation_syncs_each_new_directory_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, via_client: bool
) -> None:
    root = tmp_path / "existing"
    root.mkdir()
    state_dir = root / "outer" / "inner" / "state"
    parents = [root, root / "outer", root / "outer" / "inner"]
    synced = []
    fsync = os.fsync

    def track_directory_sync(fd):
        info = os.fstat(fd)
        if stat.S_ISDIR(info.st_mode):
            synced.append((info.st_dev, info.st_ino))
        fsync(fd)

    monkeypatch.setattr(os, "fsync", track_directory_sync)
    if via_client:
        Client(state_dir, InProcessTransport(tmp_path / "store"), ACTOR)
    else:
        Spool(state_dir)

    assert [(path.stat().st_dev, path.stat().st_ino) for path in parents] == synced[:3]


def test_shared_state_assigns_one_client_per_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state = tmp_path / "state"
    transport = InProcessTransport(tmp_path / "store")
    monkeypatch.setattr(client_module, "host_identity", lambda: None)
    unknown = Client(state, transport, ACTOR)
    assert (state / "client_id").read_text().strip() == unknown.client_id

    host_id = "host-a"
    monkeypatch.setattr(client_module, "host_identity", lambda: host_id)
    first = Client(state, transport, ACTOR)
    assert first.write("project.register", _register_args(0))["ok"]
    host_id = "host-b"
    second = Client(state, transport, ACTOR)
    assert second.write("project.register", _register_args(1))["ok"]

    assert len({unknown.client_id, first.client_id, second.client_id}) == 3
    assert (state / "clients" / "host-a").read_text().strip() == first.client_id
    assert (state / "clients" / "host-b").read_text().strip() == second.client_id
    assert Client(state, transport, ACTOR).client_id == second.client_id
    entries = second.journal.entries()
    assert [entry["request"]["client"] for entry in entries] == [
        {"client_id": first.client_id, "host_id": "host-a"},
        {"client_id": second.client_id, "host_id": "host-b"},
    ]
    assert second.spool.pending() == []


def test_client_host_mismatch_keeps_write_pending(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module, "host_identity", lambda: "host-a")
    client = Client(tmp_path / "state", InProcessTransport(tmp_path / "store"), ACTOR)
    assert client.write("project.register", _register_args(0))["ok"]

    client.host_id = "host-b"
    reply = client.write("project.register", _register_args(1))
    assert reply["error"]["code"] == "write_spooled"
    (name,) = client.spool.pending()
    assert client.spool.read(name)["request_id"] == reply["request_id"]
    report = client.flush()
    error = report.results[reply["request_id"]][1]["error"]
    assert error["code"] == report.stopped_code == "client_host_mismatch"
    assert error["retry"] is False
    assert "state directory" in error["fix"]
    assert list(client.spool.rejected_dir.iterdir()) == []
    assert len(client.journal.entries()) == 1


def test_query_still_attempts_read_after_an_unreachable_flush(tmp_path: Path) -> None:
    transport = RecordingUnreachableTransport()
    client = Client(tmp_path / "state", transport, ACTOR)
    client.spool.put(client._request("project.register", _register_args()))

    with pytest.raises(LedgerError, match=r"kinds\.effective.*test store is offline") as unreachable:
        client.query("kinds.effective", {})

    assert unreachable.value.code == "store_unreachable"
    assert unreachable.value.exit_class == 4
    assert unreachable.value.details["operation"] == "kinds.effective"
    assert transport.operations == ["store.hello", "kinds.effective"]
    assert len(client.spool.pending()) == 1


def _contended_write_target(args) -> int:
    state_dir, store_path = args
    client = Client(state_dir, InProcessTransport(store_path), ACTOR)
    client.spool.lock_timeout = 0
    print(json.dumps(client.write("project.register", _register_args())))
    return 0


def test_write_stays_spooled_when_another_process_holds_the_flush_lock(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR)
    client.spool.lock_timeout = 0
    descriptor = os.open(client.spool.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        result = run_launched("client.test_client:_contended_write_target", [client.state_dir, store_path])
        report = client.flush()
    finally:
        os.close(descriptor)

    assert result.returncode == 0, result.stderr
    reply = json.loads(result.stdout)
    assert reply["error"]["code"] == "write_spooled"
    assert reply["error"]["details"]["reason"] == "busy"
    assert reply["error"]["details"]["reason_message"] == report.stopped
    assert report.stopped_code == "busy"
    assert report.remaining == 1
    assert client.spool.read(client.spool.pending()[0])["request_id"] == reply["request_id"]

    report = client.flush()
    assert report.results[reply["request_id"]][0] == "applied"
    assert client.flush().results == {}
    assert client.spool.pending() == []
    assert len(client.journal.entries()) == 1
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


@pytest.mark.parametrize("code", ["internal", "protocol_mismatch"])
@pytest.mark.parametrize("older_write", [False, True])
def test_write_stays_spooled_when_store_stops_flush(tmp_path: Path, code: str, older_write: bool) -> None:
    message = "test store stopped the flush"

    class FailingWriteTransport(InProcessTransport):
        def send(self, request):
            if request["op"] == "store.hello":
                return super().send(request)
            return reply_error(request["request_id"], LedgerError(code, message))

    client = Client(tmp_path / "state", FailingWriteTransport(tmp_path / "store"), ACTOR)
    if older_write:
        earlier = client.spool.put(client._request("project.register", _register_args(1)))

    reply = client.write("project.register", _register_args())

    assert reply["error"]["code"] == "write_spooled"
    details = reply["error"]["details"]
    assert details["reason"] == code
    assert details["reason_message"] == message
    name = details["spool_file"]
    assert client.spool.pending() == ([earlier, name] if older_write else [name])
    assert client.spool.read(name)["request_id"] == reply["request_id"]
    assert client.journal.entries() == []


def test_serve_main_returns_one_bad_request_line_for_non_json() -> None:
    stdout = io.StringIO()

    result = serve_main(io.StringIO("{not json"), stdout, "/unused/store")

    assert result == 0
    assert len(stdout.getvalue().splitlines()) == 1
    assert json.loads(stdout.getvalue())["error"]["code"] == "bad_request"


def test_held_write_does_not_block_later_write_and_applies_after_dependency(tmp_path: Path) -> None:
    store_path = tmp_path / "store"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR)
    held = client.write(
        "run.takeover",
        {"run_id": "project-0/20261205T1200Z-abcdef", "reason": "resume"},
    )

    assert held["error"]["code"] == "write_spooled"
    later = client.write("project.register", _register_args())
    assert later["ok"] is True
    assert len(client.spool.pending()) == 1
    _insert_run(store_path, "project-0/20261205T1200Z-abcdef")

    report = client.flush()

    assert report.remaining == 0
    assert [entry["commit_seq"] for entry in client.journal.entries()] == [1, 2]
    assert client.journal.entries()[1]["request"]["op"] == "run.takeover"


def test_protocol_mismatch_keeps_spool_and_bad_request_is_rejected_without_journal(
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "store"
    client = Client(tmp_path / "state", InProcessTransport(store_path), ACTOR)
    mismatch = client._request("project.register", _register_args())
    mismatch_name = client.spool.put(mismatch)
    mismatch["protocol"] = 99
    (client.spool.dir / mismatch_name).write_text(json.dumps(mismatch), encoding="utf-8")

    report = client.flush()

    assert report.stopped_code == "protocol_mismatch"
    assert client.spool.pending() == [mismatch_name]
    assert client.journal.entries() == []

    (client.spool.dir / mismatch_name).unlink()
    bad = client._request("project.register", {"project_id": "1".zfill(32)})
    bad_name = client.spool.put(bad)
    report = client.flush()

    assert report.remaining == 0
    assert report.rejected == [bad_name]
    assert client.journal.entries() == []
    saved = json.loads((client.spool.rejected_dir / bad_name).read_text(encoding="utf-8"))
    assert saved["reply"]["error"]["code"] == "bad_request"


def test_two_process_flushes_send_once_and_origin_gets_the_reply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_dir = tmp_path / "state"
    client = Client(state_dir, InProcessTransport(tmp_path / "store"), ACTOR)
    origin_flush = client.flush
    log_path = tmp_path / "sent.jsonl"
    server_path = tmp_path / "stub_serve.py"
    server_path.write_text(
        "import json,sys,time\n"
        "request=json.loads(sys.stdin.readline())\n"
        "with open(sys.argv[1], 'a', encoding='utf-8') as stream:\n"
        "    stream.write(request['request_id'] + '\\n')\n"
        "time.sleep(0.2)\n"
        "print(json.dumps({'protocol':1,'request_id':request['request_id'],'ok':True,"
        "'result':{},'commit_seq':1}))\n",
        encoding="utf-8",
    )
    worker = (
        "import sys; from rrun.client.spool import Spool; "
        "from rrun.client.journal import Journal; "
        "from rrun.client.transport import SubprocessTransport; "
        "state,server,log=sys.argv[1:]; "
        "Spool(state).flush(SubprocessTransport([sys.executable,server,log]),Journal(state))"
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), str(ROOT), env.get("PYTHONPATH", "")])
    command = [sys.executable, "-c", worker, str(state_dir), str(server_path), str(log_path)]

    def flush_after_other_processes():
        first = subprocess.Popen(command, env=env, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        time.sleep(0.03)
        second = subprocess.Popen(command, env=env, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        first_out, first_err = first.communicate(timeout=10)
        second_out, second_err = second.communicate(timeout=10)
        assert first.returncode == 0, first_err.decode()
        assert second.returncode == 0, second_err.decode()
        assert first_out == second_out == b""
        return origin_flush()

    monkeypatch.setattr(client, "flush", flush_after_other_processes)
    reply = client.write("project.register", _register_args())

    assert reply["ok"] is True
    assert log_path.read_text(encoding="utf-8").splitlines() == [reply["request_id"]]
    assert client.spool.pending() == []
    assert [entry["reply"] for entry in client.journal.entries()] == [reply]


@pytest.mark.parametrize("code", ["project_key_taken", "bad_request"])
def test_write_gets_rejection_recorded_by_another_flush(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    state_dir = tmp_path / "state"
    transport = InProcessTransport(tmp_path / "store")
    other = Client(state_dir, transport, ACTOR)
    assert other.register("project.register", _register_args())["ok"]
    client = Client(state_dir, transport, ACTOR)
    origin_flush = client.flush

    def flush_after_other_client():
        assert other.flush().remaining == 0
        return origin_flush()

    monkeypatch.setattr(client, "flush", flush_after_other_client)
    args = {"project_id": "b" * 32}
    if code == "project_key_taken":
        args["key"] = _register_args()["key"]
    reply = client.write("project.register", args)

    assert reply["error"]["code"] == code
    assert client.spool.pending() == []


def _checkpoint_write_target(args) -> int:
    state_dir, store_path, key = args
    client = Client(state_dir, InProcessTransport(store_path), ACTOR)
    client.write(
        "project.register",
        {"project_id": ("a" if key == "alpha" else "b") * 32, "key": key},
    )
    return 0


def _checkpoint_query_target(args) -> int:
    state_dir, store_path = args
    client = Client(state_dir, InProcessTransport(store_path), ACTOR)
    client.query("store.hello", {})
    return 0


def _identity_target(_args) -> int:
    print(json.dumps({"host_id": host_identity()}))
    return 0


@pytest.mark.parametrize(
    "checkpoint_name",
    ["client.spooled", "serve.committed", "client.acknowledged"],
)
def test_checkpoints_recover_with_one_applied_write(tmp_path: Path, checkpoint_name: str) -> None:
    state_dir = tmp_path / "state"
    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    result = run_launched(
        "client.test_client:_checkpoint_write_target",
        [str(state_dir), str(store_path), "alpha"],
        env={"RRUN_TEST": "checkpoint={}".format(checkpoint_name)},
    )

    assert result.returncode == 86
    recovered = run_launched(
        "client.test_client:_checkpoint_query_target",
        [str(state_dir), str(store_path)],
    )
    assert recovered.returncode == 0, recovered.stderr
    client = Client(state_dir, InProcessTransport(store_path), ACTOR)
    assert client.spool.pending() == []
    assert len(client.journal.entries()) == 1
    assert client.journal.entries()[0]["commit_seq"] == 1
    with Store(store_path) as store:
        assert store.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
        assert store.connection.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 1


def test_launcher_injects_host_identity_but_production_reads_real_identity(tmp_path: Path) -> None:
    injected = run_launched(
        "client.test_client:_identity_target",
        env={"RRUN_TEST_HOST_ID": "stand-in-host"},
    )
    assert injected.returncode == 0
    assert json.loads(injected.stdout) == {"host_id": "stand-in-host"}

    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), str(ROOT)])
    env["RRUN_TEST_HOST_ID"] = "must-not-be-read"
    command = [
        sys.executable,
        "-c",
        "import json; from rrun.client.machine import host_identity; print(json.dumps({'host_id': host_identity()}))",
    ]
    real = subprocess.run(command, env=env, capture_output=True, text=True, check=False)

    assert real.returncode == 0
    assert json.loads(real.stdout) == {"host_id": host_identity()}


def test_unknown_operation_is_refused_and_manifest_journal_keeps_digest_only(
    tmp_path: Path,
) -> None:
    client = Client(tmp_path / "state", InProcessTransport(tmp_path / "store"), ACTOR)
    with pytest.raises(LedgerError) as unknown:
        client.write("not.supported", {})
    assert unknown.value.code == "store_operation_unknown"
    assert lookup(unknown.value.code).exit_class == 2
    assert client.spool.pending() == []

    entries = [
        {"path": "output", "type": "dir"},
        {
            "path": "output/result.txt",
            "type": "file",
            "size": 1,
            "sha256": "a" * 64,
            "exec": False,
        },
    ]
    encoded = endpoint_manifest.encode_manifest(entries)
    digest = endpoint_manifest.manifest_digest(entries)

    reply = client.upload_manifest(encoded)

    assert reply["ok"] is True
    entry = client.journal.entries()[0]
    assert entry["request"]["args"]["digest"] == digest
    assert "manifest_b64" not in entry["request"]["args"]
    retained = tmp_path / "state" / "manifests" / digest[:2] / (digest + ".jsonl.gz")
    assert retained.read_bytes() == encoded
    assert reply["result"]["digest"] == digest


def test_interrupt_during_first_hello_keeps_registration_spooled(tmp_path: Path) -> None:
    class InterruptFirstHello(InProcessTransport):
        interrupted = False

        def send(self, request):
            if request["op"] == "store.hello" and not self.interrupted:
                self.interrupted = True
                raise KeyboardInterrupt
            return super().send(request)

    state_dir = tmp_path / "state"
    transport = InterruptFirstHello(tmp_path / "store")
    first = Client(state_dir, transport, ACTOR)
    with pytest.raises(KeyboardInterrupt):
        first.write("project.register", _register_args())
    (name,) = first.spool.pending()
    registration = first.spool.read(name)
    assert registration["op"] == "project.register"
    assert registration["args"] == _register_args()

    next_client = Client(state_dir, transport, ACTOR)
    assert next_client.query("store.hello", {})["ok"]
    assert next_client.spool.pending() == []
    assert next_client.journal.entries()[0]["request"] == registration


def test_unadvertised_write_is_saved_as_rejected(tmp_path: Path) -> None:
    client = Client(tmp_path / "state", InProcessTransport(tmp_path / "store"), ACTOR)
    with pytest.raises(LedgerError) as caught:
        client.write("example.unsupported", {})
    assert caught.value.code == "store_operation_unknown"
    assert client.spool.pending() == []
    assert client.journal.entries() == []
    (path,) = client.spool.rejected_dir.glob("*.json")
    rejected = json.loads(path.read_text())
    assert rejected["request"]["op"] == "example.unsupported"
    assert rejected["reply"]["error"]["code"] == "store_operation_unknown"
    assert rejected["reply"]["request_id"] == rejected["request"]["request_id"]


@pytest.mark.parametrize("tail, error", [(b"\n{}\n", "single reply line"), (b"\xe2\x80", "UTF-8")])
def test_subprocess_transport_rejects_invalid_reply(tmp_path: Path, tail: bytes, error: str) -> None:
    script = tmp_path / "two_lines.py"
    script.write_text(
        "import json,sys\nrequest=json.loads(sys.stdin.readline())\n"
        "reply = json.dumps({'request_id':request['request_id'],'ok':True}).encode()\n"
        f"sys.stdout.buffer.write(reply + {tail!r})\n",
        encoding="utf-8",
    )
    request = {"request_id": "test-request"}
    transport = SubprocessTransport([sys.executable, str(script)])

    with pytest.raises(Unreachable, match=error):
        transport.send(request)
