# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Check error-code registration and the source-level registration rule."""

import ast
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from rrun import codes


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src" / "rrun"


def _ledger_error_code(call: ast.Call) -> str | None:
    function = call.func
    is_ledger_error = (isinstance(function, ast.Name) and function.id == "LedgerError") or (
        isinstance(function, ast.Attribute) and function.attr == "LedgerError"
    )
    if not is_ledger_error:
        return None
    argument = call.args[0] if call.args else None
    if argument is None:
        argument = next((item.value for item in call.keywords if item.arg == "code"), None)
    if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
        return argument.value
    return None


def test_every_literal_ledger_error_code_is_registered() -> None:
    registered = set(codes._CODES)
    unregistered = []
    for source in sorted(SOURCE.rglob("*.py")):
        tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                code = _ledger_error_code(node)
                if code is not None and code not in registered:
                    unregistered.append("{}:{}: {!r}".format(source.relative_to(ROOT), node.lineno, code))
    assert not unregistered, "unregistered LedgerError codes:\n" + "\n".join(unregistered)


def test_exit_class_constants_match_the_registry_mapping() -> None:
    assert codes.EXIT_CLASSES == {
        "done": 0,
        "failed": 1,
        "usage": 2,
        "refused": 3,
        "unreachable": 4,
        "unknown": 5,
        "incomplete": 6,
        "deadline": 7,
        "internal": 9,
    }


def test_register_lookup_and_ledger_error_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(codes, "_CODES", dict(codes._CODES))
    record = codes.register("test_code", codes.REFUSED, retry=True, fix="rrun repair")
    assert codes.lookup("test_code") is record
    with pytest.raises(FrozenInstanceError):
        record.retry = False  # type: ignore[misc]

    error = codes.LedgerError("test_code", "not ready", run="R1")
    assert str(error) == "not ready"
    assert error.code == "test_code"
    assert error.exit_class == codes.REFUSED
    assert error.retry is True
    assert error.fix == "rrun repair"
    assert error.details == {"run": "R1"}

    with pytest.raises(ValueError, match="already registered"):
        codes.register("test_code", codes.DONE)
    with pytest.raises(KeyError):
        codes.lookup("missing_test_code")
    with pytest.raises(KeyError):
        codes.LedgerError("missing_test_code", "bad code")


def test_codes_match_foundation_contract():
    import re
    from rrun.common.output import EXIT_CODES

    assert codes.EXIT_CLASSES == {key: value for key, value in EXIT_CODES.items() if key != "interrupted"}
    assert all(re.fullmatch(r"[a-z][a-z0-9_]*", code) for code in codes._CODES)
    error = codes.to_tool_error(codes.LedgerError("write_spooled", "pending", result={"id": 1}))
    assert error.exit_class == "incomplete" and error.result == {"id": 1} and error.retry
