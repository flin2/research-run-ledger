# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import contextlib
import hashlib
import os
import pwd
import socket
import subprocess
import sys
import time

import pytest

from endpoint.driver import FRAMING, start_session
from support.py38 import find_python38

PACKAGE = "rrun.endpoint"
PY38 = find_python38()


@pytest.fixture(params=[pytest.param(PY38, id="python38"), pytest.param(sys.executable, id="controller-python")])
def interpreter(request):
    return request.param


def _start(interpreter, tmp_path, **kwargs):
    return start_session(interpreter, PACKAGE, cwd=tmp_path, **kwargs)


def _reply(session, request_id):
    frame = session.read_frame()
    assert frame is not None
    assert frame[0] == "reply"
    assert frame[1]["id"] == request_id
    return frame[1]


def _ok_reply(session, request_id):
    reply = _reply(session, request_id)
    assert reply.get("ok"), reply
    return reply


def _expected_payload(size):
    return bytes(index % 251 for index in range(size))


@pytest.mark.parametrize("home_kind", ["absolute", "relative", "unset"])
def test_hello_reports_interpreter_and_account_identity(interpreter, tmp_path, monkeypatch, home_kind):
    home = tmp_path / "empty-home"
    home.mkdir()
    if home_kind == "absolute":
        monkeypatch.setenv("HOME", str(home))
    elif home_kind == "relative":
        monkeypatch.setenv("HOME", "relative-home")
    else:
        monkeypatch.delenv("HOME", raising=False)
    session = _start(
        interpreter,
        tmp_path,
        env_overrides={"USER": "different-user", "LOGNAME": "different-login"},
    )
    try:
        assert session.first_frame[0] == "hello"
        hello = session.first_frame[1]
        version = subprocess.run(
            [interpreter, "-c", "import sys; print('{}.{}.{}'.format(*sys.version_info[:3]))"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        account = pwd.getpwuid(os.getuid())
        assert hello["python"].startswith(version)
        assert hello["user"] == account.pw_name
        assert hello["home"] == (str(home) if home_kind == "absolute" else account.pw_dir)
        assert hello["host"]
        assert hello["host_source"] in ("hostname -f", "getfqdn")
        assert hello["pid"] == session.process.pid
        assert session.close() == 0
    finally:
        session.terminate()


def test_echo_ping_unknown_and_internal_error(interpreter, tmp_path):
    session = _start(interpreter, tmp_path, hello_overrides={"test": {"probe": "visible"}})
    try:
        nested = {"unicode": "naïve 雪", "list": [1, {"deep": [True, None]}]}
        request_id = session.request("echo", nested)
        assert _ok_reply(session, request_id) == {"id": request_id, "ok": True, "result": nested}
        request_id = session.request("ping")
        assert _ok_reply(session, request_id) == {"id": request_id, "ok": True, "result": {}}
        request_id = session.request("test_value", {"name": "probe"})
        assert _ok_reply(session, request_id)["result"] == "visible"
        request_id = session.request("missing")
        reply = _reply(session, request_id)
        assert reply["error"]["code"] == "unknown_op"
        request_id = session.request("fail")
        reply = _reply(session, request_id)
        assert reply["error"]["code"] == "endpoint_internal"
        assert "ValueError" in reply["error"]["message"]
        assert "Traceback" in reply["error"]["detail"]
        assert session.close() == 0
    finally:
        session.terminate()


def test_deadline_returns_remote_timeout_and_exits(interpreter, tmp_path):
    session = _start(interpreter, tmp_path)
    try:
        started = time.monotonic()
        request_id = session.request("sleep", {"seconds": 5}, deadline_seconds=0.5)
        reply = _reply(session, request_id)
        elapsed = time.monotonic() - started
        assert reply["error"]["code"] == "remote_timeout"
        assert "sleep" in reply["error"]["message"]
        assert elapsed < 3
        assert session.wait() == 92
    finally:
        session.terminate()


def test_expired_request_waiting_for_worker_does_not_run(interpreter, tmp_path):
    session = _start(interpreter, tmp_path)
    target = tmp_path / "expired-touch"
    try:
        for _ in range(8):
            session.request("sleep", {"seconds": 1})
        expired_id = session.request("touch", {"path": str(target)}, deadline_seconds=0.05)
        for _ in range(9):
            kind, reply = session.read_frame(timeout=3)
            assert kind == "reply"
            if reply["id"] == expired_id:
                break
        assert reply["id"] == expired_id
        assert reply.get("error", {}).get("code") == "remote_timeout", reply
        assert session.wait(timeout=3) == FRAMING.EXIT_REMOTE_TIMEOUT
        assert not target.exists()
    finally:
        session.terminate()


def test_endpoint_exits_if_controller_closes_pipes_during_request(interpreter, tmp_path):
    session = _start(interpreter, tmp_path, read_replies=False)
    try:
        session.request("sleep", {"seconds": 0.3})
        session.process.stdout.close()
        session.close_stdin()
        assert session.wait(timeout=3) == FRAMING.EXIT_PROTOCOL
    finally:
        session.terminate()


def test_short_operation_answers_while_another_runs(interpreter, tmp_path):
    session = _start(interpreter, tmp_path)
    try:
        slow_id = session.request("sleep", {"seconds": 1.5})
        fast_id = session.request("ping")
        first = session.read_frame(timeout=2)
        assert first[0] == "reply"
        assert first[1]["id"] == fast_id
        second = session.read_frame(timeout=3)
        assert second[0] == "reply"
        assert second[1]["id"] == slow_id
        assert session.close() == 0
    finally:
        session.terminate()


@pytest.mark.parametrize("bad_end", [False, True], ids=["cut-body", "wrong-end"])
def test_incomplete_touch_frame_is_not_applied(interpreter, tmp_path, bad_end):
    session = _start(interpreter, tmp_path)
    target = tmp_path / "should-not-exist"
    body = {"id": 1, "op": "touch", "args": {"path": str(target)}, "deadline_seconds": None}
    frame = FRAMING.encode(session.boundary, "request", body)
    if bad_end:
        frame = frame[: -len((f"\n{session.boundary} end\n").encode("ascii"))] + b"\nwrong end\n"
        session.write_stdin(frame)
    else:
        header_end = frame.index(b"\n") + 1
        session.write_stdin(frame[: header_end + 3])
    session.close_stdin()
    try:
        assert session.wait() == 91
        assert not target.exists()
    finally:
        session.terminate()


def test_requested_checkpoint_exits_immediately(interpreter, tmp_path):
    session = _start(interpreter, tmp_path, hello_overrides={"checkpoints": ["chosen"]})
    try:
        session.request("stop_at", {"name": "chosen"})
        frame = session.read_frame()
        assert frame == ("checkpoint", {"name": "chosen"})
        assert session.wait() == 86
    finally:
        session.terminate()


def test_unrequested_checkpoint_returns_normally(interpreter, tmp_path):
    session = _start(interpreter, tmp_path)
    try:
        request_id = session.request("stop_at", {"name": "not-listed"})
        reply = _reply(session, request_id)
        assert reply["result"] == {"name": "not-listed"}
        assert session.close() == 0
    finally:
        session.terminate()


def test_idle_limit_closes_session(interpreter, tmp_path):
    session = _start(interpreter, tmp_path, hello_overrides={"idle_seconds": 1})
    try:
        assert session.read_frame(timeout=3) == ("closing", {"reason": "idle"})
        assert session.wait() == 93
    finally:
        session.terminate()


def test_close_exits_cleanly(interpreter, tmp_path):
    session = _start(interpreter, tmp_path)
    try:
        assert session.close() == 0
    finally:
        session.terminate()


def test_second_channel_transfers_payload_both_directions(interpreter, tmp_path):
    size = 1024 * 1024
    payload = _expected_payload(size)
    expected_hash = hashlib.sha256(payload).hexdigest()
    control = _start(interpreter, tmp_path)
    attached = None
    try:
        open_id = control.request("channel_open")
        address = _ok_reply(control, open_id)["result"]
        attached = _start(interpreter, tmp_path, attach=address, send_hello=True, wait_for_initial=False)
        pull_id = control.request("pull", {"token": address["token"], "size": size})
        assert attached.read_initial() is not None
        attached.write_stdin(payload)
        attached.close_stdin()
        pull_reply = _reply(control, pull_id)
        assert pull_reply["result"] == {"sha256": expected_hash, "count": size}
        assert attached.wait() == 0

        open_id = control.request("channel_open")
        address = _ok_reply(control, open_id)["result"]
        attached = _start(interpreter, tmp_path, attach=address, send_hello=True, wait_for_initial=False)
        push_id = control.request("push", {"token": address["token"], "size": size})
        assert attached.read_initial() is not None
        attached.close_stdin()
        pushed = attached.read_raw(size)
        assert pushed == payload
        assert _reply(control, push_id)["result"] == {"sha256": expected_hash, "count": size}
        assert attached.wait() == 0
        assert control.close() == 0
    finally:
        if attached is not None:
            attached.terminate()
        control.terminate()


@contextlib.contextmanager
def _attached_channel(interpreter, tmp_path, address, stdio):
    """Start an attached endpoint on pipes, or on one socket for stdin and stdout as some sshd builds give it."""
    if stdio == "pipes":
        attached = _start(interpreter, tmp_path, attach=address)
        try:
            with attached.process.stdin, attached.process.stdout, attached.process.stderr:
                yield attached
        finally:
            attached.terminate()
        return
    controller, child = socket.socketpair()
    with controller, child:
        attached = _start(interpreter, tmp_path, attach=address, socket_stdio=(controller, child))
        try:
            with attached.process.stdin, attached.process.stdout, attached.process.stderr:
                yield attached
        finally:
            attached.terminate()


# Over SSH the workstation sees end of stream only once the attached process exits.
# So these tests keep its stdin open and expect it to exit by itself after the op closes.
# On macOS poll() reports a half-close as POLLHUP; the relay must still forward stdin and notice the later close.
@pytest.mark.parametrize("stdio", ["pipes", "socket"])
@pytest.mark.parametrize("ack_eof", [True, False], ids=["ack-after-eof", "delayed-close"])
def test_second_channel_push_reaches_eof_before_stdin_closes(interpreter, tmp_path, stdio, ack_eof):
    payload = _expected_payload(2048)
    control = _start(interpreter, tmp_path)
    try:
        address = _ok_reply(control, control.request("channel_open"))["result"]
        with _attached_channel(interpreter, tmp_path, address, stdio) as attached:
            kind, hello = attached.read_initial()
            assert kind == "hello" and hello["attached"] is True
            args = {"token": address["token"], "size": len(payload)}
            # The op half-closes, then waits for an acknowledgement or a moment before it closes.
            args.update({"ack_eof": True} if ack_eof else {"close_delay": 0.5})
            push_id = control.request("push", args, deadline_seconds=15)
            assert attached.read_raw(len(payload), timeout=5) == payload
            assert attached.read_to_end(timeout=5) == b""
            if ack_eof:
                attached.write_stdin(b"\0")
            assert _ok_reply(control, push_id)["result"] == {
                "sha256": hashlib.sha256(payload).hexdigest(),
                "count": len(payload),
            }
            assert attached.wait(timeout=5) == 0
        assert control.close() == 0
    finally:
        control.terminate()


def test_second_channel_refuses_wrong_token(interpreter, tmp_path):
    control = _start(interpreter, tmp_path)
    attached = None
    try:
        open_id = control.request("channel_open")
        address = _ok_reply(control, open_id)["result"]
        wrong = {"address": address["address"], "token": "0" * 32}
        attached = _start(interpreter, tmp_path, attach=wrong, send_hello=True, wait_for_initial=False)
        pull_id = control.request("pull", {"token": address["token"], "size": 1})
        refused = attached.read_initial(timeout=5)
        assert refused[0] == "closing"
        assert refused[1]["reason"] == "attach_refused"
        assert attached.wait() == 91
        reply = _reply(control, pull_id)
        assert reply["error"]["code"] == "channel_refused"
        assert control.close() == 0
    finally:
        if attached is not None:
            attached.terminate()
        control.terminate()


def test_session_leaves_no_files_and_ignores_working_directory_json(interpreter, tmp_path):
    work_dir = tmp_path / "work"
    home = tmp_path / "home"
    work_dir.mkdir()
    home.mkdir()
    shadow = work_dir / "json.py"
    shadow.write_text("raise RuntimeError('shadowed standard library')\n", encoding="utf-8")
    session = start_session(
        interpreter,
        PACKAGE,
        cwd=work_dir,
        home=home,
        env_overrides={"USER": "wrong", "LOGNAME": "wrong", "HOME": str(home)},
    )
    try:
        request_id = session.request("ping")
        assert _reply(session, request_id)["result"] == {}
        assert session.close() == 0
        assert sorted(path.name for path in work_dir.iterdir()) == ["json.py"]
        assert list(home.iterdir()) == []
    finally:
        session.terminate()


def test_code_protocol_two_exits_as_protocol_error(interpreter, tmp_path):
    session = _start(interpreter, tmp_path, code_protocol=2, send_hello=False, wait_for_initial=False)
    try:
        assert session.wait() == 91
    finally:
        session.terminate()


def test_hello_protocol_two_closes_as_protocol_error(interpreter, tmp_path):
    session = _start(interpreter, tmp_path, hello_overrides={"protocol": 2})
    try:
        assert session.first_frame[0] == "closing"
        assert session.first_frame[1]["reason"] == "protocol"
        assert session.wait() == 91
    finally:
        session.terminate()
