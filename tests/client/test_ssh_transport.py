# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""SSH store transport and its subprocess failure boundary."""

import os
from pathlib import Path
import shlex
import subprocess
import sys
from unittest.mock import patch

import pytest

from rrun.client.client import Client
from rrun.client.transport import SSHStoreTransport, Unreachable
from rrun.codes import LedgerError
from rrun.common.session import ssh_argv
from support.sites import tool_env, write_config
from support.sshd import PrivateSSHServer


def test_ssh_argv_comes_from_foundation():
    with patch("rrun.common.session.ssh_argv", wraps=ssh_argv) as foundation:
        transport = SSHStoreTransport("cluster1", login_shell=True, ssh_config="config", extra_options=("-p", "22"))
    assert foundation.call_count == 1
    expected = ssh_argv(*foundation.call_args.args, **foundation.call_args.kwargs)
    assert transport.argv[:-1] == expected[:-1]
    assert transport.argv[-1] == "bash -l -c 'exec rrun serve'"
    assert "ControlMaster=no" in transport.argv and "ControlPath=none" in transport.argv


@pytest.mark.parametrize(
    ("stdout", "code", "message"),
    [
        (b"", 255, "store command returned no single reply line (exit 255): connection refused"),
        (b'{"request_id":"x","ok":true}', 0, "store command returned a truncated reply line"),
        (b'{"request_id":', 255, "store command returned a truncated reply line"),
    ],
)
def test_ssh_failed_or_cut_reply_reports_the_cause(stdout, code, message):
    transport = SSHStoreTransport("cluster1")
    result = subprocess.CompletedProcess([], code, stdout, b"warning\nconnection refused\n")
    with patch("rrun.client.transport.subprocess.run", return_value=result), pytest.raises(Unreachable) as caught:
        transport.send({"request_id": "x"})
    assert caught.value.message == message


@pytest.mark.parametrize(
    ("exit_code", "stderr", "too_old"),
    [
        (2, b"rrun: unrecognized arguments: --existing-only\n  fix: rrun --help\n", True),
        (2, b"rrun: unrecognized arguments: --ledger weekly\n", False),
        (255, b"rrun: unrecognized arguments: --existing-only\n", False),
        (255, b"Permission denied (publickey).\n", False),
        (127, b"rrun: command not found\n", False),
    ],
)
def test_only_an_actual_unsupported_serve_option_identifies_an_old_home(exit_code, stderr, too_old):
    transport = SSHStoreTransport("cluster1", home="example-home", existing_only=True)
    result = subprocess.CompletedProcess([], exit_code, b"", stderr)
    error = LedgerError if too_old else Unreachable
    with patch("rrun.client.transport.subprocess.run", return_value=result), pytest.raises(error) as caught:
        transport.send({"request_id": "x"})
    if too_old:
        assert caught.value.code == "store_too_old"
        assert caught.value.fix == "upgrade rrun on example-home"


@pytest.mark.sshd
def test_private_ssh_server_serves_hello_write_and_stats(tmp_path):
    env = tool_env(tmp_path)
    store = tmp_path / "store"
    write_config(env, values={"store": {"home": "local", "path": str(store)}})
    root = Path(__file__).resolve().parents[2]
    wrapper_dir = tmp_path / "bin"
    wrapper_dir.mkdir()
    wrapper = wrapper_dir / "rrun"
    wrapper.write_text(
        "#!/bin/sh\nexec "
        + shlex.quote(sys.executable)
        + " "
        + shlex.quote(str(root / "tests/support/launcher.py"))
        + ' rrun "$@"\n'
    )
    wrapper.chmod(0o755)
    with PrivateSSHServer(tmp_path / "sshd") as server:
        forced = tmp_path / "forced.sh"
        command_env = {
            "HOME": env["HOME"],
            "XDG_CONFIG_HOME": env["XDG_CONFIG_HOME"],
            "XDG_STATE_HOME": env["XDG_STATE_HOME"],
            "PATH": str(wrapper_dir) + os.pathsep + os.environ["PATH"],
        }
        forced.write_text(
            "#!/bin/sh\nexport "
            + " ".join(key + "=" + shlex.quote(value) for key, value in command_env.items())
            + '\nexec /bin/sh -c "$SSH_ORIGINAL_COMMAND"\n'
        )
        forced.chmod(0o755)
        key = server.authorized_keys.read_text()
        server.authorized_keys.write_text('command="' + str(forced) + '" ' + key)
        transport = SSHStoreTransport(server.alias, ssh_config=server.ssh_config)
        client = Client(tmp_path / "client", transport, {"kind": "script"})
        assert client.query("store.hello", {})["ok"]
        assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
        assert client.query("store.stats", {})["result"]["tables"]["projects"] == 1
