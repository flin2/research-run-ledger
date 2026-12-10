# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import os
import re
import signal
import subprocess
import sys
from collections import OrderedDict
from pathlib import Path
from typing import Any

import pytest

from rrun.common import output, runner, tool

ROOT = Path(__file__).resolve().parents[2]
CONVENTIONS = json.loads((ROOT / "tests/conventions/conventions.json").read_text())


def _valid_envelope(value: Any) -> bool:
    rules = CONVENTIONS["envelope"]
    if not isinstance(value, dict) or list(value) != rules["keys"]:
        return False
    if type(value["schema"]) is not int or value["schema"] != rules["schema"]:
        return False
    if type(value["ok"]) is not bool or value["ok"] != (value["error"] is None):
        return False
    error = value["error"]
    if error is None:
        return True
    if not isinstance(error, dict) or list(error) != rules["error_keys"]:
        return False
    if not isinstance(error["code"], str) or re.fullmatch(rules["code_pattern"], error["code"]) is None:
        return False
    return (
        isinstance(error["message"], str)
        and type(error["retry"]) is bool
        and (error["fix"] is None or isinstance(error["fix"], str))
    )


def _valid_list(value: Any) -> bool:
    rules = CONVENTIONS["list"]
    return (
        isinstance(value, dict)
        and list(value) == rules["keys"]
        and isinstance(value["items"], list)
        and (value["cursor"] is None or isinstance(value["cursor"], str))
    )


def _valid_event(value: Any) -> bool:
    rules = CONVENTIONS["event"]
    return (
        isinstance(value, dict)
        and set(rules["required"]).issubset(value)
        and not set(rules["forbidden"]).intersection(value)
        and type(value["schema"]) is int
        and value["schema"] == CONVENTIONS["envelope"]["schema"]
        and isinstance(value["event"], str)
        and re.fullmatch(rules["name_pattern"], value["event"]) is not None
    )


def _ordered(value: Any) -> Any:
    return json.loads(json.dumps(value, ensure_ascii=False), object_pairs_hook=OrderedDict)


def _only_line(stream: str) -> dict[str, Any]:
    lines = stream.splitlines()
    assert len(lines) == 1
    return json.loads(lines[0])


def test_implementation_tables_match_the_conventions_file():
    assert output.CONVENTIONS_VERSION == CONVENTIONS["conventions_version"]
    assert output.EXIT_TABLE == tuple((row["code"], row["class"]) for row in CONVENTIONS["exit_codes"])
    assert output.PRECEDENCE == tuple(CONVENTIONS["precedence"])
    assert output.SESSION_ERRORS == {
        name: next(row["class"] for row in CONVENTIONS["exit_codes"] if row["code"] == code)
        for name, code in CONVENTIONS["session_errors"].items()
    }
    docs = (ROOT / "docs/conventions.md").read_text()
    match = re.search(r"^Conventions version: (\d+)$", docs, flags=re.MULTILINE)
    assert match is not None and int(match.group(1)) == CONVENTIONS["conventions_version"]


@pytest.mark.parametrize("name", ["success", "error", "list", "event"])
def test_examples_match_the_validator_and_builder(name: str):
    examples = CONVENTIONS["examples"][name]
    validator = _valid_list if name == "list" else _valid_event if name == "event" else _valid_envelope
    assert validator(examples["valid"])
    assert not validator(examples["invalid"])
    assert isinstance(examples["why"], str) and examples["why"]

    valid = examples["valid"]
    if name == "success":
        built = output.envelope(result=valid["result"])
    elif name == "error":
        error = valid["error"]
        exc = output.ToolError(
            error["code"],
            error["message"],
            exit_class="failed",
            retry=error["retry"],
            fix=error["fix"],
            result=valid["result"],
        )
        built = output.envelope(result=exc.result, error=output.error_object(exc))
    elif name == "list":
        built = output.list_result(valid["items"], valid["cursor"])
    else:
        built = output.event(
            valid["event"], **{key: value for key, value in valid.items() if key not in ("schema", "event")}
        )
    assert _ordered(built) == _ordered(valid)


def test_run_maps_tool_errors_and_interruptions_to_envelopes():
    for code, exit_class in output.EXIT_TABLE:
        if exit_class in ("done", "interrupted"):
            continue
        stdout, stderr, actual_code = _run_capture(
            lambda exit_class=exit_class: _raise_tool_error(exit_class),
            json_output=True,
        )
        envelope = _only_line(stdout.getvalue())
        assert _valid_envelope(envelope)
        assert envelope["error"]["code"] == exit_class
        assert envelope["result"] == {"partial": exit_class}
        assert actual_code == code
        assert output.exit_code(exit_class) == code
        assert stderr.getvalue() == ""

    stdout, _, code = _run_capture(lambda: {"answer": 42}, json_output=True)
    assert code == 0
    assert _valid_envelope(_only_line(stdout.getvalue()))

    stdout, _, code = _run_capture(_interrupt, json_output=True)
    assert code == 130
    interrupted = _only_line(stdout.getvalue())
    assert _valid_envelope(interrupted)
    assert interrupted["error"]["code"] == "interrupted"
    assert interrupted["error"]["retry"] is True
    assert output.exit_code("interrupted", signal.SIGINT) == 130


def test_run_renders_tool_error_result_in_text_mode(capsys):
    code = runner.run(
        lambda: _raise_tool_error("failed"),
        json_output=False,
        render=lambda result: f"Partial result: {result['partial']}",
    )

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == "Partial result: failed\n"
    assert captured.err == f"{tool.COMMAND}: failure for failed\n  fix: retry command\n"


def _run_capture(command, *, json_output):
    from io import StringIO

    stdout = StringIO()
    stderr = StringIO()
    code = runner.run(command, json_output=json_output, stdout=stdout, stderr=stderr)
    return stdout, stderr, code


def _raise_tool_error(exit_class: str) -> None:
    raise output.ToolError(
        exit_class,
        f"failure for {exit_class}",
        exit_class=exit_class,
        retry=True,
        fix="retry command",
        result={"partial": exit_class},
    )


def _interrupt() -> None:
    raise KeyboardInterrupt


def test_run_handles_sigterm_in_a_child_process():
    program = f"""
import sys
import time
from {runner.__name__} import run

def wait_for_signal():
    print('ready', file=sys.stderr, flush=True)
    time.sleep(30)

raise SystemExit(run(wait_for_signal, json_output=True))
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(ROOT / "src"), env.get("PYTHONPATH", "")]))
    process = subprocess.Popen(
        [sys.executable, "-c", program],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert process.stderr is not None
    assert process.stderr.readline().rstrip("\n") == "ready"
    process.send_signal(signal.SIGTERM)
    stdout, stderr = process.communicate(timeout=5)
    assert process.returncode == 143, stderr
    envelope = _only_line(stdout)
    assert _valid_envelope(envelope)
    assert envelope["error"]["code"] == "interrupted"
    assert envelope["error"]["retry"] is True
    assert output.exit_code("interrupted", signal.SIGTERM) == 143


def test_run_maps_defects_to_internal_and_keeps_traceback_on_stderr():
    stdout, stderr, code = _run_capture(lambda: _raise_value_error(), json_output=True)
    envelope = _only_line(stdout.getvalue())
    assert code == 9
    assert _valid_envelope(envelope)
    assert envelope["error"]["code"] == "internal"
    assert "ValueError: defect" in stderr.getvalue()

    stdout, stderr, code = _run_capture(_misuse_tool_error, json_output=True)
    envelope = _only_line(stdout.getvalue())
    assert code == 9
    assert _valid_envelope(envelope)
    assert envelope["error"]["code"] == "internal"
    assert "ValueError" in stderr.getvalue()


def _raise_value_error() -> None:
    raise ValueError("defect")


def _misuse_tool_error() -> None:
    output.ToolError("BadCode", "defect", exit_class="failed")


def test_most_urgent_and_cursor_helpers():
    assert output.most_urgent(["incomplete", "failed", "unknown"]) == "unknown"
    assert output.most_urgent(["done", "incomplete"]) == "incomplete"
    assert output.most_urgent(["done", "done"]) == "done"
    for invalid in ("usage", "refused", "internal", "interrupted"):
        with pytest.raises(ValueError):
            output.most_urgent(["unknown", invalid])

    state = {"offset": 3, "site": "cluster1"}
    assert output.decode_cursor(output.encode_cursor(state)) == state
    with pytest.raises(output.ToolError) as caught:
        output.decode_cursor("%%%bad%%")
    assert caught.value.code == "usage"
    assert caught.value.exit_class == "usage"
