# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import time
from pathlib import Path

import pytest

from rrun.common.output import ToolError, exit_code
from rrun.common.session import Session, loader_command, remote_command, ssh_argv
from support.scripted import ScriptedTransport

CONVENTIONS = json.loads((Path(__file__).parent / "conventions" / "conventions.json").read_text(encoding="utf-8"))


def _open(transport, **kwargs):
    return Session.open(
        transport,
        user="alice",
        hostnames=["node*.example"],
        package="sample.endpoint",
        modules={},
        ops=[],
        **kwargs,
    )


@pytest.mark.parametrize(
    ("transport", "code"),
    [
        (ScriptedTransport(exit_code=1, exit_on_hello=True), "unreachable"),
        (ScriptedTransport(exit_code=255, exit_on_hello=True, stderr="Permission denied (publickey).\n"), "auth"),
        (ScriptedTransport(exit_code=255, exit_on_hello=True, stderr="Host key verification failed.\n"), "host_key"),
        (
            ScriptedTransport(exit_code=255, exit_on_hello=True, stderr="mux_client_request_session: master is dead\n"),
            "stale_shared_connection",
        ),
        (
            ScriptedTransport(exit_code=127, exit_on_hello=True, stderr="python3: command not found\n"),
            "interpreter_missing",
        ),
        (ScriptedTransport(exit_code=90, exit_on_hello=True), "interpreter_missing"),
        (ScriptedTransport(exit_code=1, exit_on_hello=True, stderr="Unknown option: -I\n"), "interpreter_missing"),
    ],
)
def test_prehello_errors_are_classified(transport, code):
    with pytest.raises(ToolError) as raised:
        _open(transport)
    error = raised.value
    assert error.code == code
    assert error.exit_class == "unreachable"
    assert error.retry is True
    assert "fake" in error.message
    assert exit_code(error.exit_class) == CONVENTIONS["session_errors"][code]
    if code == "stale_shared_connection":
        assert error.fix == "ssh -O exit fake"


def test_hello_timeout_is_unreachable():
    with pytest.raises(ToolError) as raised:
        _open(ScriptedTransport(never_hello=True), hello_timeout=0.02)
    assert raised.value.code == "unreachable"
    assert exit_code(raised.value.exit_class) == CONVENTIONS["session_errors"]["unreachable"]


def test_identity_mismatch_is_refused():
    with pytest.raises(ToolError) as raised:
        _open(ScriptedTransport(identity={"user": "bob"}))
    assert raised.value.code == "identity_mismatch"
    assert raised.value.exit_class == "refused"
    assert raised.value.fix == "check [site] user and hostnames in the site file"
    assert exit_code(raised.value.exit_class) == CONVENTIONS["session_errors"]["identity_mismatch"]


def test_never_answering_request_expires_client_wait_including_send(monkeypatch):
    transport = ScriptedTransport(never_reply=True)
    session = _open(transport)
    stream = transport.processes[0].stdin
    write = stream.write

    def slow_write(data):
        if b" request " in data:
            time.sleep(3)
        return write(data)

    monkeypatch.setattr(stream, "write", slow_write)
    started = time.monotonic()
    try:
        with pytest.raises(ToolError) as raised:
            session.request("slow", timeout=0)
        assert 9.5 <= time.monotonic() - started < 12
        assert raised.value.code == "remote_timeout"
        assert raised.value.exit_class == "unreachable"
    finally:
        session.close()


def test_endpoint_remote_timeout_uses_session_mapping():
    transport = ScriptedTransport(
        replies={
            "slow": {
                "ok": False,
                "error": {"code": "remote_timeout", "message": "slow expired", "detail": None},
            }
        }
    )
    session = _open(transport)
    try:
        with pytest.raises(ToolError) as raised:
            session.request("slow", timeout=2)
        assert raised.value.code == "remote_timeout"
        assert raised.value.exit_class == "unreachable"
        assert raised.value.retry is True
        assert exit_code(raised.value.exit_class) == CONVENTIONS["session_errors"]["remote_timeout"]
    finally:
        session.close()


def test_cut_reply_and_closing_reason_are_unreachable():
    session = _open(ScriptedTransport(cut_reply=True))
    try:
        with pytest.raises(ToolError) as raised:
            session.request("cut")
        assert raised.value.code == "unreachable"
    finally:
        session.close()

    session = _open(ScriptedTransport(closing_reason="idle"))
    try:
        with pytest.raises(ToolError) as raised:
            session.request("closing")
        assert raised.value.code == "unreachable"
        assert "idle" in raised.value.message
    finally:
        session.close()


def test_endpoint_errors_use_tool_mapping_and_unknown_errors_are_internal():
    mapped = _open(
        ScriptedTransport(
            replies={"mapped": {"ok": False, "error": {"code": "file_changed", "message": "changed", "detail": None}}}
        ),
        error_classes={"file_changed": "failed"},
    )
    try:
        with pytest.raises(ToolError) as raised:
            mapped.request("mapped")
        assert raised.value.code == "file_changed"
        assert raised.value.exit_class == "failed"
    finally:
        mapped.close()

    unknown = _open(
        ScriptedTransport(
            replies={"unknown": {"ok": False, "error": {"code": "new_error", "message": "unknown", "detail": None}}}
        )
    )
    try:
        with pytest.raises(ToolError) as raised:
            unknown.request("unknown")
        assert raised.value.code == "new_error"
        assert raised.value.exit_class == "internal"
    finally:
        unknown.close()


def test_bounded_and_unbounded_deadlines_are_sent():
    transport = ScriptedTransport()
    session = _open(transport)
    try:
        assert session.request("bounded", timeout=5) == {}
        assert session.request("payload", timeout=None) == {}
        requests = [value for kind, value in transport.processes[0].frames if kind == "request"]
        assert requests[0]["deadline_seconds"] == 5
        assert requests[1]["deadline_seconds"] is None
    finally:
        session.close()


def test_ssh_profile_and_shell_commands():
    common = [
        "ssh",
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=20",
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
    ]
    plain = ssh_argv("site", fresh_login=False, login_shell=False, python="python3")
    assert plain[:-2] == common
    assert plain[-2:] == ["site", remote_command("python3", login_shell=False)]
    fresh = ssh_argv(
        "site",
        fresh_login=True,
        login_shell=True,
        python="${HOME}/bin/python3",
        ssh_config="/tmp/ssh_config",
        extra_options=["-v"],
        control_path="/tmp/session/cm",
    )
    assert fresh[: len(common)] == common
    assert fresh[len(common) : -2] == [
        "-o",
        "ControlMaster=yes",
        "-o",
        'ControlPath="/tmp/session/cm"',
        "-o",
        "ControlPersist=no",
        "-F",
        "/tmp/ssh_config",
        "-v",
    ]
    attached = ssh_argv(
        "site", fresh_login=True, login_shell=True, python="python3", control_path="/tmp/session/cm", attached=True
    )
    assert attached[len(common) : -2] == ["-o", "ControlMaster=no", "-o", 'ControlPath="/tmp/session/cm"']
    assert fresh[-2] == "site"
    assert fresh[-1] == remote_command("${HOME}/bin/python3", login_shell=True)
    assert "\n" not in fresh[-1]
    assert loader_command("~/bin/python3").startswith('"$HOME/bin/python3" -I -c ')


@pytest.mark.parametrize("alias", ["-bad", "bad;alias", "bad alias", ""])
def test_ssh_alias_validation_names_alias(alias):
    with pytest.raises(ToolError) as raised:
        ssh_argv(alias, fresh_login=False, login_shell=False, python="python3")
    assert raised.value.code == "config_invalid"
    assert raised.value.exit_class == "usage"
    assert alias in raised.value.message


@pytest.mark.parametrize("python", ['python"3', "python\x603", "python\\3", "python!3", "python3\n", "python3\x7f", ""])
def test_interpreter_validation_names_site_key(python):
    with pytest.raises(ToolError) as raised:
        loader_command(python)
    assert raised.value.code == "config_invalid"
    assert "ssh.python" in raised.value.message
