# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import hashlib
import os
import pwd
import shlex
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

import rrun.endpoint as endpoint_package
from rrun.common import checkpoints, runner
from rrun.common.output import ToolError
from rrun.common.session import Session, endpoint_modules
from rrun.common.transport import InProcessTransport, LocalProcessTransport
from support.py38 import find_python38

TESTOPS = Path(__file__).parent / "endpoint" / "testops.py"


@pytest.fixture(
    params=[pytest.param(find_python38(), id="python38"), pytest.param(sys.executable, id="controller-python")]
)
def interpreter(request):
    return request.param


def _modules():
    return endpoint_modules(endpoint_package) | {"testops": TESTOPS.read_text(encoding="utf-8")}


def _open(interpreter, tmp_path, **kwargs):
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    return Session.open(
        LocalProcessTransport(interpreter, home=home, cwd=tmp_path),
        user=pwd.getpwuid(os.getuid()).pw_name,
        hostnames=["*"],
        package=endpoint_package.__name__,
        modules=_modules(),
        ops=["testops"],
        **kwargs,
    )


def _payload(size):
    return bytes(index % 251 for index in range(size))


def test_local_op_and_identity(interpreter, tmp_path):
    with _open(interpreter, tmp_path) as session:
        value = {"unicode": "naïve 雪", "nested": [1, {"ok": True}]}
        assert session.hello["user"] == pwd.getpwuid(os.getuid()).pw_name
        assert session.hello["host"]
        assert session.request("echo", value, timeout=10) == value


def test_concurrent_requests_allocate_distinct_ids(interpreter, tmp_path):
    barrier = threading.Barrier(16)
    with _open(interpreter, tmp_path) as session:

        def ping(_index):
            barrier.wait(timeout=10)
            return session.request("ping", timeout=10)

        with ThreadPoolExecutor(max_workers=16) as pool:
            replies = list(pool.map(ping, range(16)))
    assert replies == [{}] * 16


@pytest.mark.parametrize("identity", [{"user": "wrong"}, {"host": "other.example"}])
def test_wrong_identity_is_refused(interpreter, tmp_path, identity):
    user = pwd.getpwuid(os.getuid()).pw_name
    transport = LocalProcessTransport(interpreter, cwd=tmp_path)
    with pytest.raises(ToolError) as raised:
        Session.open(
            transport,
            user=user if identity.get("user") != "wrong" else "expected-user",
            hostnames=["host.example"] if identity.get("host") else ["*"],
            package=endpoint_package.__name__,
            modules=endpoint_modules(endpoint_package),
            ops=[],
        )
    assert raised.value.code == "identity_mismatch"
    assert raised.value.exit_class == "refused"
    assert "expected" in raised.value.message
    assert "saw" in raised.value.message


def test_bounded_and_unbounded_requests(interpreter, tmp_path):
    session = _open(interpreter, tmp_path)
    try:
        with pytest.raises(ToolError) as raised:
            session.request("sleep", {"seconds": 5}, timeout=0.5)
        assert raised.value.code == "remote_timeout"
        assert raised.value.exit_class == "unreachable"
    finally:
        session.close()
    with _open(interpreter, tmp_path) as session:
        assert session.request("sleep", {"seconds": 1.5}, timeout=None) == {"seconds": 1.5}


def test_keepalive_during_long_request(interpreter, tmp_path):
    with _open(interpreter, tmp_path, idle_seconds=1) as session:
        assert session.request("sleep", {"seconds": 2}) == {"seconds": 2}
        assert session.request("echo", {"value": 3}, timeout=5) == {"value": 3}


def test_keepalive_between_requests(interpreter, tmp_path):
    with _open(interpreter, tmp_path, idle_seconds=1) as session:
        time.sleep(3)
        assert session.request("ping", timeout=5) == {}


@pytest.fixture(
    params=[
        pytest.param(find_python38(), id="python38"),
        pytest.param(sys.executable, id="controller-python"),
        pytest.param(None, id="in-process"),
    ]
)
def payload_session(request, tmp_path):
    if request.param is not None:
        return _open(request.param, tmp_path)
    return _open_inprocess()


def _open_inprocess():
    return Session.open(
        InProcessTransport(),
        user=pwd.getpwuid(os.getuid()).pw_name,
        hostnames=["*"],
        package="endpoint",
        modules={},
        ops=["testops"],
    )


def test_second_channel_transfers_while_control_answers(payload_session):
    size = 10 * 1024 * 1024
    expected = _payload(size)
    expected_hash = hashlib.sha256(expected).hexdigest()
    session = payload_session
    channel = None
    ping_count = 0
    try:
        channel = session.open_channel()
        with ThreadPoolExecutor(max_workers=1) as pool, closing(channel):
            pull = pool.submit(session.request, "pull", {"token": channel.token, "size": size}, timeout=None)
            offset = 0
            while offset < size:
                end = min(size, offset + 65536)
                channel.write(expected[offset:end])
                offset = end
                if offset % (1024 * 1024) == 0:
                    assert session.request("ping", timeout=5) == {}
                    ping_count += 1
            channel.close_write()
            assert pull.result(timeout=30) == {"sha256": expected_hash, "count": size}
        channel = session.open_channel()
        with ThreadPoolExecutor(max_workers=1) as pool, closing(channel):
            push = pool.submit(session.request, "push", {"token": channel.token, "size": size}, timeout=None)
            received = bytearray()
            while len(received) < size:
                part = channel.read(min(65536, size - len(received)))
                assert part
                received.extend(part)
                if len(received) % (1024 * 1024) == 0:
                    assert session.request("ping", timeout=5) == {}
                    ping_count += 1
            channel.close_write()
            assert push.result(timeout=30) == {"sha256": expected_hash, "count": size}
        assert bytes(received) == expected
        assert ping_count >= 3
    finally:
        if channel is not None:
            channel.close()
        session.close()


def test_second_channel_push_reaches_eof(payload_session):
    payload = _payload(2048)
    with payload_session as session:
        channel = session.open_channel()

        def read_payload():
            return b"".join(iter(lambda: channel.read(65536), b""))

        with ThreadPoolExecutor(max_workers=1) as pool, closing(channel):
            result = session.request("push", {"token": channel.token, "size": len(payload)}, timeout=5)
            assert result == {"sha256": hashlib.sha256(payload).hexdigest(), "count": len(payload)}
            assert pool.submit(read_payload).result(timeout=5) == payload


def test_login_shell_local_command(interpreter, tmp_path):
    home = tmp_path / "login-home"
    home.mkdir()
    python = tmp_path / "banner-python"
    python.write_text(f"#!/bin/sh\nprintf 'Welcome'\nexec {shlex.quote(interpreter)} \"$@\"\n", encoding="utf-8")
    python.chmod(0o700)
    session = Session.open(
        LocalProcessTransport(str(python), home=home, cwd=tmp_path, login_shell=True),
        user=pwd.getpwuid(os.getuid()).pw_name,
        hostnames=["*"],
        package=endpoint_package.__name__,
        modules=endpoint_modules(endpoint_package),
        ops=[],
    )
    try:
        assert session.request("ping", timeout=10) == {}
    finally:
        session.close()


def test_interpreter_path_with_space_and_home_expansion(interpreter, tmp_path):
    directory = tmp_path / "home" / "Research Tools"
    directory.mkdir(parents=True)
    (directory / "python3").symlink_to(interpreter)
    with _open("~/Research Tools/python3", tmp_path) as session:
        assert session.request("ping", timeout=10) == {}


def test_runner_reports_sigint_during_inprocess_operation():
    with _open_inprocess() as session:

        def interrupted_sleep():
            interrupt = threading.Timer(0.2, signal.pthread_kill, args=(threading.get_ident(), signal.SIGINT))
            interrupt.start()
            try:
                return session.request("sleep", {"seconds": 3})
            finally:
                interrupt.cancel()
                interrupt.join()

        assert runner.run(interrupted_sleep, json_output=True) == 130


def test_checkpoint_switch_is_explicit_and_controller_stops_immediately(monkeypatch):
    checkpoints.uninstall_test_hook()
    monkeypatch.setenv("RRUN_TEST", "checkpoint=chosen")
    checkpoints.checkpoint("chosen")

    source = (
        "from rrun.common.checkpoints import install_test_hook, checkpoint\n"
        "install_test_hook({'RRUN_TEST': 'checkpoint=chosen'})\n"
        "print('before', flush=True)\n"
        "checkpoint('chosen')\n"
        "print('after', flush=True)\n"
    )
    child = subprocess.run([sys.executable, "-c", source], capture_output=True, text=True, check=False)
    assert child.returncode == 86
    assert child.stdout == "before\n"
    assert child.stderr == ""


def test_checkpoint_hook_parses_controller_endpoint_and_test_items():
    checkpoints.install_test_hook(
        {"RRUN_TEST": "checkpoint=chosen,checkpoint=ep.stop,free_bytes=1024,nonce_min_bytes=64"}
    )
    try:
        assert checkpoints.endpoint_checkpoints() == ["ep.stop"]
        assert checkpoints.test_items() == {"free_bytes": "1024", "nonce_min_bytes": "64"}
    finally:
        checkpoints.uninstall_test_hook()


@pytest.mark.parametrize("value", ["checkpoint", "checkpoint=", "free_bytes=1,free_bytes=2", "bad key=x"])
def test_checkpoint_hook_rejects_malformed_items(value):
    with pytest.raises(ValueError):
        checkpoints.install_test_hook({"RRUN_TEST": value})


def test_endpoint_checkpoint_stops_controller(interpreter):
    source = f"""\
import os
import pwd
from pathlib import Path
from rrun.common.checkpoints import install_test_hook
install_test_hook()
import rrun.endpoint as endpoint
from rrun.common.session import Session, endpoint_modules
from rrun.common.transport import LocalProcessTransport
modules = endpoint_modules(endpoint)
modules['testops'] = Path('tests/endpoint/testops.py').read_text(encoding='utf-8')
session = Session.open(
    LocalProcessTransport({interpreter!r}, cwd=Path.cwd()),
    user=pwd.getpwuid(os.getuid()).pw_name,
    hostnames=['*'],
    package=endpoint.__name__,
    modules=modules,
    ops=['testops'],
)
session.request('stop_at', {{'name': 'ep.stop'}})
print('after', flush=True)
"""
    environment = os.environ.copy()
    environment["RRUN_TEST"] = "checkpoint=ep.stop"
    child = subprocess.run(
        [sys.executable, "-c", source],
        cwd=Path.cwd(),
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert child.returncode == 86
    assert child.stdout == ""
    assert child.stderr == ""


def test_inprocess_dispatch_and_endpoint_checkpoint():
    source = """\
import os
import pwd
import sys
sys.path.insert(0, 'tests')
from rrun.common.checkpoints import install_test_hook
install_test_hook()
from rrun.common.session import Session
from rrun.common.transport import InProcessTransport
session = Session.open(
    InProcessTransport(),
    user=pwd.getpwuid(os.getuid()).pw_name,
    hostnames=['*'],
    package='endpoint',
    modules={},
    ops=['testops'],
)
assert session.request('echo', {'value': 3}) == {'value': 3}
session.request('stop_at', {'name': 'ep.stop'})
print('after', flush=True)
"""
    environment = os.environ.copy()
    environment["RRUN_TEST"] = "checkpoint=ep.stop"
    child = subprocess.run(
        [sys.executable, "-c", source],
        cwd=Path.cwd(),
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    assert child.returncode == 86
    assert child.stdout == ""
    assert child.stderr == ""


def test_endpoint_checkpoint_helper_exits_86():
    from rrun.common.checkpoints import endpoint_checkpoint

    # A child isolates the deliberate process exit from the test runner.
    source = """\
from rrun.common.checkpoints import install_test_hook, endpoint_checkpoint
install_test_hook({'RRUN_TEST': 'checkpoint=ep.stop'})
endpoint_checkpoint('ep.stop')
print('after', flush=True)
"""
    child = subprocess.run([sys.executable, "-c", source], capture_output=True, text=True, check=False)
    assert child.returncode == 86
    assert child.stdout == ""
    assert callable(endpoint_checkpoint)
