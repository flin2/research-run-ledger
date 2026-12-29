# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import base64
import json
import re
import signal as _signal
from datetime import UTC, datetime
from typing import Any, TextIO

from .tool import COMMAND

CONVENTIONS_VERSION = 1
ENVELOPE_SCHEMA = 1

EXIT_CODES = {
    "done": 0,
    "failed": 1,
    "usage": 2,
    "refused": 3,
    "unreachable": 4,
    "unknown": 5,
    "incomplete": 6,
    "deadline": 7,
    "internal": 9,
    "interrupted": (130, 143),
}
EXIT_TABLE = (
    (0, "done"),
    (1, "failed"),
    (2, "usage"),
    (3, "refused"),
    (4, "unreachable"),
    (5, "unknown"),
    (6, "incomplete"),
    (7, "deadline"),
    (9, "internal"),
    (130, "interrupted"),
    (143, "interrupted"),
)
PRECEDENCE = ("unknown", "unreachable", "failed", "deadline", "incomplete")
SESSION_ERRORS = {
    "unreachable": "unreachable",
    "auth": "unreachable",
    "host_key": "unreachable",
    "stale_shared_connection": "unreachable",
    "interpreter_missing": "unreachable",
    "remote_timeout": "unreachable",
    "identity_mismatch": "refused",
}

_CODE_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_EVENT_RE = re.compile(r"^[a-z][a-z0-9_.]*$")


def exit_code(exit_class: str, signal: int | None = None) -> int:
    """Return the process code for a class, requiring a signal for interruption."""
    if not isinstance(exit_class, str):
        raise ValueError("exit class must be a string")
    if exit_class == "interrupted":
        if signal in (_signal.SIGINT, 130):
            return 130
        if signal in (_signal.SIGTERM, 143):
            return 143
        raise ValueError("interrupted requires SIGINT or SIGTERM")
    if signal is not None:
        raise ValueError("signal is only valid for interrupted")
    try:
        code = EXIT_CODES[exit_class]
    except KeyError as exc:
        raise ValueError(f"unknown exit class: {exit_class}") from exc
    if isinstance(code, tuple):
        raise ValueError(f"exit class requires a signal: {exit_class}")
    return code


def most_urgent(classes: Any) -> str:
    """Return the highest-priority combined outcome."""
    values = tuple(classes)
    allowed = set(PRECEDENCE) | {"done"}
    invalid = [value for value in values if not isinstance(value, str) or value not in allowed]
    if invalid:
        raise ValueError(f"cannot combine exit class: {invalid[0]}")
    for exit_class in PRECEDENCE:
        if exit_class in values:
            return exit_class
    return "done"


class ToolError(Exception):
    """An expected command failure with a stable code and caller guidance."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        exit_class: str,
        retry: bool = False,
        fix: str | None = None,
        result: Any = None,
    ) -> None:
        if not isinstance(code, str) or _CODE_RE.fullmatch(code) is None:
            raise ValueError("code must match ^[a-z][a-z0-9_]*$")
        if not isinstance(message, str):
            raise ValueError("message must be a string")
        if not isinstance(exit_class, str) or exit_class not in EXIT_CODES or exit_class in ("done", "interrupted"):
            raise ValueError("exit_class must be a nonzero class other than interrupted")
        if not isinstance(retry, bool):
            raise ValueError("retry must be a bool")
        if fix is not None and not isinstance(fix, str):
            raise ValueError("fix must be a string or None")
        super().__init__(message)
        self.code = code
        self.message = message
        self.exit_class = exit_class
        self.retry = retry
        self.fix = fix
        self.result = result


def error_object(exc: ToolError) -> dict[str, Any]:
    return {"code": exc.code, "message": exc.message, "retry": exc.retry, "fix": exc.fix}


def envelope(result: Any = None, error: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"schema": ENVELOPE_SCHEMA, "ok": error is None, "result": result, "error": error}


def dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def write_line(stream: TextIO, obj: Any) -> None:
    stream.write(dumps(obj) + "\n")
    stream.flush()


def event(name: str, **fields: Any) -> dict[str, Any]:
    if not isinstance(name, str) or _EVENT_RE.fullmatch(name) is None:
        raise ValueError("event name must match ^[a-z][a-z0-9_.]*$")
    forbidden = {"schema", "event", "ok"}.intersection(fields)
    if forbidden:
        raise ValueError(f"reserved event field: {sorted(forbidden)[0]}")
    return {"schema": ENVELOPE_SCHEMA, "event": name, **fields}


def write_event(stream: TextIO, name: str, **fields: Any) -> None:
    write_line(stream, event(name, **fields))


def observed_at() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def stamp_observed(result: dict[str, Any]) -> dict[str, Any]:
    return {**result, "observed_at": observed_at()}


def list_result(items: list[Any], cursor: str | None) -> dict[str, Any]:
    if not isinstance(items, list):
        raise ValueError("items must be a list")
    if cursor is not None and not isinstance(cursor, str):
        raise ValueError("cursor must be a string or None")
    return {"items": items, "cursor": cursor}


def encode_cursor(state: dict[str, Any]) -> str:
    if not isinstance(state, dict):
        raise ValueError("cursor state must be an object")
    compact = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(compact).decode("ascii").rstrip("=")


def decode_cursor(text: str) -> dict[str, Any]:
    try:
        if not isinstance(text, str) or re.fullmatch(r"[A-Za-z0-9_-]+", text) is None:
            raise ValueError("cursor is not URL-safe base64")
        padding = "=" * (-len(text) % 4)
        raw = base64.b64decode(text + padding, altchars=b"-_", validate=True)
        value = json.loads(raw.decode("utf-8"))
        if not isinstance(value, dict):
            raise ValueError("cursor JSON must be an object")
        return value
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ToolError("usage", "invalid cursor", exit_class="usage") from exc


def render_error(exc: ToolError) -> str:
    rendered = f"{COMMAND}: {exc.message}"
    if exc.fix is not None:
        rendered += f"\n  fix: {exc.fix}"
    return rendered


def _scalar(value: Any) -> str:
    return "" if value is None else str(value)


def _tree(value: Any, indent: int = 0) -> list[str]:
    """Render nested results without encoding them as JSON."""
    pad = " " * indent
    if isinstance(value, dict):
        lines = []
        for key, item in value.items():
            if isinstance(item, dict) or (isinstance(item, list) and any(isinstance(x, (dict, list)) for x in item)):
                lines.append(f"{pad}{key}:")
                lines.extend(_tree(item, indent + 2))
            elif isinstance(item, list):
                lines.append(f"{pad}{key}: " + ", ".join(_scalar(x) for x in item))
            else:
                lines.append(f"{pad}{key}: {_scalar(item)}")
        return lines
    if isinstance(value, list):
        if all(not isinstance(item, (dict, list)) for item in value):
            return [pad + ", ".join(_scalar(item) for item in value)]
        lines = []
        for item in value:
            if isinstance(item, (dict, list)):
                lines.append(pad + "-")
                lines.extend(_tree(item, indent + 2))
            else:
                lines.append(pad + "- " + _scalar(item))
        return lines
    return [pad + _scalar(value)]


def _show_text(result: dict) -> str:
    run = result["run"]
    lines = [
        f"Run: {run.get('run_id', '')}",
        f"  Label:     {_scalar(run.get('label'))}",
        f"  Site:      {_scalar(run.get('site_key'))}",
        f"  Headline:  {_scalar(result.get('headline'))}",
        f"  Reason:    {_scalar(result.get('headline_reason'))}",
        "  Facts:",
    ]
    if "ledger" in result:
        lines.insert(1, f"  Ledger:    {_scalar(result['ledger'])}")
    for key, value in result.get("facts", {}).items():
        if isinstance(value, dict):
            value = ", ".join(f"{k}={_scalar(v)}" for k, v in value.items() if v is not None)
        lines.append(f"    {key}: {value}")
    lines.append(f"  Jobs:      {result.get('evidence', {}).get('jobs_count', 0)}")
    lines.append("  Resources:")
    for resource in result.get("resources", []):
        lines.append(
            "    " + ": ".join(_scalar(resource.get(k)) for k in ("job_name", "canonical_key", "requested_value"))
        )
    if not result.get("resources"):
        lines.append("    none")
    # A run without these, or a store one version older, gets no line.
    if result.get("replaces"):
        lines.append(f"  Replaces:  {result['replaces']}")
    if result.get("replaced_by"):
        lines.append("  Replaced by: " + ", ".join(result["replaced_by"]))
    if result.get("pins"):
        lines.append("  Pins:")
        lines.extend(_tree(result["pins"], 4))
    location = result.get("retrieval_location") or {}
    lines.append(f"  Retrieved: {_scalar(location.get('path')) or 'not retrieved'}")
    lines.append(f"  Next:      {_scalar(result.get('next'))}")
    for row in result.get("skipped", []):
        lines.append(f"  Skipped ledger {row['ledger']}: {row['message']}")
    return "\n".join(lines)


def _site_check_text(result: dict) -> str:
    lines = [f"Site check: {result.get('site', '')}"]
    names = [
        f"{check['account']}: {check.get('name', '')}" if "account" in check else check.get("name", "")
        for check in result["checks"]
    ]
    width = max((len(name) for name in names), default=0)
    for label, check in zip(names, result["checks"]):
        status = "ok" if check.get("ok") else "FAIL"
        value = check.get("value")
        if isinstance(value, dict):
            detail = ", ".join(f"{key}={_scalar(item)}" for key, item in value.items() if item is not None)
        else:
            detail = _scalar(value)
        for name in ("warning", "fix"):
            if check.get(name):
                detail += ("; " if detail else "") + f"{name}: {check[name]}"
        lines.append(f"  {label + ':':<{width + 1}} {status}" + (f" - {detail}" if detail else ""))
    return "\n".join(lines)


def _named_text(title: str, result: dict, fields: list[tuple[str, str]]) -> str:
    lines = [title]
    width = max((len(label) for key, label in fields if key in result), default=0)
    for key, label in fields:
        if key in result:
            value = result[key]
            if isinstance(value, (dict, list)):
                lines.append(f"  {label}:")
                lines.extend(_tree(value, 4))
            else:
                lines.append(f"  {label + ':':<{width + 1}} {_scalar(value)}")
    return "\n".join(lines)


def render_result(result: Any) -> str:
    if result is None:
        return ""
    if isinstance(result, dict):
        if {"run", "facts", "headline", "headline_reason"} <= result.keys() and isinstance(result["run"], dict):
            return _show_text(result)
        if {"site", "checks"} <= result.keys() and isinstance(result["checks"], list):
            return _site_check_text(result)
        if "wait_command" in result:
            return _named_text(
                "Submission",
                result,
                [
                    ("run_id", "Run"),
                    ("run_directory", "Directory"),
                    ("snapshot", "Snapshot"),
                    ("jobs", "Jobs"),
                    ("seal_job", "Seal job"),
                    ("wait_command", "Next"),
                ],
            )
        if {"run_id", "destination", "card_path", "seal_number"} <= result.keys():
            return _named_text(
                "Retrieval",
                result,
                [
                    ("run_id", "Run"),
                    ("kind", "Kind"),
                    ("destination", "Destination"),
                    ("files", "Files"),
                    ("bytes", "Bytes"),
                    ("card_path", "Card"),
                ],
            )
        if {"watch_id", "items", "verdict"} <= result.keys():
            return _named_text("Wait", result, [("verdict", "Verdict"), ("items", "Runs")])
        if {"targets", "rclone_manifests"} <= result.keys():
            return _named_text("Backup created", result, [("targets", "Targets"), ("rclone_manifests", "Manifests")])
    return "\n".join(_tree(result))
