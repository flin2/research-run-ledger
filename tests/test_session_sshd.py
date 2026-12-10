# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import hashlib
import os
import pwd
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

import rrun.endpoint as endpoint_package
from rrun.common.output import ToolError
from rrun.common.session import Session, endpoint_modules
from rrun.common.transport import SSHTransport
from support.py38 import find_python38
from support.sshd import PrivateSSHServer

pytestmark = pytest.mark.sshd
TESTOPS = Path(__file__).parent / "endpoint" / "testops.py"


@pytest.fixture(
    params=[pytest.param(sys.executable, id="controller-python"), pytest.param(find_python38(), id="python38")]
)
def interpreter(request):
    return request.param


def _modules():
    return endpoint_modules(endpoint_package) | {"testops": TESTOPS.read_text(encoding="utf-8")}


def _session(server, interpreter, *, user=None, client_config=None, python=None, fresh_login=True):
    return Session.open(
        SSHTransport(
            server.alias,
            ssh_config=server.ssh_config if client_config is None else client_config,
            fresh_login=fresh_login,
            login_shell=False,
            python=interpreter if python is None else python,
        ),
        user=pwd.getpwuid(os.getuid()).pw_name if user is None else user,
        hostnames=["*"],
        package=endpoint_package.__name__,
        modules=_modules(),
        ops=["testops"],
    )


@pytest.mark.parametrize(
    ("fresh_login", "shared"),
    [(True, False), (False, False), (False, True)],
    ids=["fresh", "private-fallback", "user-master"],
)
def test_private_server_echo_and_second_channel(interpreter, tmp_path, tool_env, monkeypatch, fresh_login, shared):
    with PrivateSSHServer(tmp_path / "sshd") as server:
        if shared:
            monkeypatch.chdir(tmp_path)
            config = server.ssh_config.read_text(encoding="utf-8")
            config = config.replace("ControlMaster no", "ControlMaster auto").replace(
                "ControlPath none", "ControlPath cm"
            )
            server.ssh_config.write_text(config, encoding="utf-8")
        with _session(server, interpreter, fresh_login=fresh_login) as session:
            if shared:
                assert (tmp_path / "cm").is_socket()
            value = {"unicode": "naïve 雪", "quoted": "a 'quote'"}
            assert session.hello["user"] == pwd.getpwuid(os.getuid()).pw_name
            assert session.hello["host"]
            assert session.request("echo", value, timeout=20) == value

            size = 1024 * 1024
            payload = bytes(index % 251 for index in range(size))
            expected = {"sha256": hashlib.sha256(payload).hexdigest(), "count": size}
            channel = session.open_channel(timeout=20)
            try:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pull = pool.submit(session.request, "pull", {"token": channel.token, "size": size}, timeout=None)
                    channel.write(payload[: size // 2])
                    assert session.request("ping", timeout=20) == {}
                    channel.write(payload[size // 2 :])
                    channel.close_write()
                    assert pull.result(timeout=30) == expected
            finally:
                channel.close()

            channel = session.open_channel(timeout=20)

            def read_payload():
                return b"".join(iter(lambda: channel.read(65536), b""))

            with ThreadPoolExecutor(max_workers=2) as pool, closing(channel):
                push = pool.submit(session.request, "push", {"token": channel.token, "size": size}, timeout=20)
                assert pool.submit(read_payload).result(timeout=20) == payload
                assert push.result(timeout=20) == expected
            assert server.accepted_connections() == 1


def _assert_session_error(server, interpreter, code, **kwargs):
    with pytest.raises(ToolError) as caught:
        _session(server, interpreter, **kwargs)
    assert caught.value.code == code


def test_private_server_session_errors(interpreter, tmp_path, tool_env):
    with PrivateSSHServer(tmp_path / "sshd") as server:
        _assert_session_error(
            server,
            interpreter,
            "auth",
            client_config=server.client_config(identity=server.host_key),
        )

        changed_hosts = tmp_path / "changed-known-hosts"
        other_key = server.client_key.with_suffix(".pub").read_text(encoding="utf-8").split()
        changed_hosts.write_text(f"[127.0.0.1]:{server.port} {other_key[0]} {other_key[1]}\n", encoding="utf-8")
        _assert_session_error(
            server,
            interpreter,
            "host_key",
            client_config=server.client_config(known_hosts=changed_hosts),
        )

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            closed_port = int(listener.getsockname()[1])
        _assert_session_error(
            server,
            interpreter,
            "unreachable",
            client_config=server.client_config(port=closed_port),
        )
        _assert_session_error(server, interpreter, "interpreter_missing", python="/nonexistent/python3")
        _assert_session_error(server, interpreter, "identity_mismatch", user="wrong-user")
