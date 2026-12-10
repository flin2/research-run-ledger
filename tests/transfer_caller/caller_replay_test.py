# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""The caller maps every replay fixture through the shared output contract."""

from io import StringIO
import json
from pathlib import Path
import sys

import pytest

from rrun.codes import LedgerError, to_tool_error
from rrun.common.runner import run
from rrun.mover.transfer import _check_version, _contract_version, _invoke, _read_reply


_TESTS = Path(__file__).resolve().parents[1]
_COMMAND = (sys.executable, str(_TESTS / "standins/hopcopy/hopcopy"))
_FIXTURES = _TESTS / "fixtures/hopcopy"
_CASES = {
    "copy_already_present": (0, None),
    "copy_cleanup_pending": (6, "cleanup_pending"),
    "copy_confirmation_needed": (3, "confirmation_needed"),
    "copy_credential_timeout": (4, "credential_timeout"),
    "copy_done": (0, None),
    "copy_identity_mismatch": (3, "identity_mismatch"),
    "copy_interrupted": (130, "interrupted"),
    "copy_no_work_place": (3, "no_work_place"),
    "copy_progress": (0, None),
    "copy_publication_uncertain": (5, "publication_uncertain"),
    "copy_unreachable": (4, "unreachable"),
    "resume_already_published": (0, None),
    "resume_busy": (3, "busy"),
    "resume_continued": (0, None),
    "receipt_files": (0, None),
    "receipt_subset": (0, None),
    "version": (0, None),
}


@pytest.mark.parametrize("name,expected", _CASES.items())
def test_replay(name, expected, monkeypatch):
    case = json.loads((_FIXTURES / (name + ".json")).read_text())
    values = {arg[1:-1]: arg[1:-1] for arg in case["argv"] if arg.startswith("{")}
    monkeypatch.setenv("RRUN_HOPCOPY_MODE", "replay")
    monkeypatch.setenv("RRUN_HOPCOPY_VALUES", json.dumps(values))
    argv = [arg.format_map(values) for arg in case["argv"]]
    recorded = json.loads(case["stdout_lines"][-1])
    rendered = StringIO()

    def command():
        reply = _invoke(_COMMAND, *argv)
        if argv[0] in ("copy", "resume"):
            result = reply.copy_result()
            if "cleanup_error" in result:
                from rrun.common.output import ToolError

                raise ToolError(**result["cleanup_error"], exit_class="incomplete", result=recorded["result"])
            return result
        return reply.require_success()

    status = run(command, json_output=True, stdout=rendered)
    envelope = json.loads(rendered.getvalue())
    assert (status, (envelope["error"] or {}).get("code")) == expected
    if status != 130:
        assert envelope == recorded


def test_replay_covers_all_fixtures():
    assert _CASES.keys() == {path.stem for path in _FIXTURES.glob("*.json")} - {"caller_contract"}


@pytest.mark.parametrize("bad_output", [b"", b"event\n{", b"null", b"\xff", b'{"schema":1,"ok":true}'])
def test_missing_or_invalid_envelope_is_unknown(bad_output):
    with pytest.raises(LedgerError) as error:
        _read_reply(bad_output, 0)
    assert to_tool_error(error.value).exit_class == "unknown"
    assert error.value.code == "transfer_reply_unknown"


def test_unregistered_error_code_and_fix_are_preserved():
    argv = dict(
        schema=1, ok=False, result=None, error=dict(code="example_failure", message="failed", retry=True, fix="fix")
    )
    reply = _read_reply(json.dumps(argv).encode(), 1)
    rendered = StringIO()
    assert run(reply.require_success, json_output=True, stdout=rendered) == 1
    assert json.loads(rendered.getvalue()) == argv


@pytest.mark.parametrize("version", [1, 2])
def test_version_is_checked_once_per_command(tmp_path, version):
    calls = tmp_path / "calls"
    body = (
        "import json; from pathlib import Path; "
        f"p=Path({str(calls)!r}); p.open('a').write('call\\n'); "
        f"print(json.dumps(dict(schema=1, ok=True, result=dict(contract_version={version}), error=None)))"
    )
    command = (sys.executable, "-c", body)
    for _ in range(2):
        if version == 1:
            _check_version(command)
        else:
            with pytest.raises(LedgerError) as error:
                _check_version(command)
            assert error.value.code == "transfer_contract_unsupported"
            assert to_tool_error(error.value).exit_class == "refused"
    assert calls.read_text().splitlines() == ["call"]


def test_version_fixture(monkeypatch):
    monkeypatch.setenv("RRUN_HOPCOPY_MODE", "replay")
    _check_version(_COMMAND)
    assert _contract_version(_COMMAND) == 1


@pytest.mark.parametrize("status", [130, 143, -2, -15])
def test_interrupt_exit_is_preserved(status):
    output = (
        b""
        if status < 0
        else json.dumps(
            dict(
                schema=1,
                ok=False,
                result=None,
                error=dict(code="interrupted", message="interrupted", retry=True, fix=None),
            )
        ).encode()
    )
    reply = _read_reply(output, status)
    rendered = StringIO()
    assert run(reply.require_success, json_output=True, stdout=rendered) == (128 - status if status < 0 else status)
    assert json.loads(rendered.getvalue())["error"]["code"] == "interrupted"
