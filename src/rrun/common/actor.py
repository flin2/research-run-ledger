# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
import pwd
import socket
import sys
from collections.abc import Mapping
from typing import Any

from .output import ToolError
from .tool import ACTOR_ENV

_ACTOR_ITEMS = ("tool", "session", "model", "kind")


def _usage_error(item: str, source: str, detail: str) -> ToolError:
    return ToolError("usage", f"invalid actor item {item!r} in {source}: {detail}", exit_class="usage")


def _parse_actor_value(text: str, source: str) -> dict[str, str]:
    if not isinstance(text, str):
        raise _usage_error(repr(text), source, "expected text")

    value = text.strip()
    if not value:
        return {}

    parsed: dict[str, str] = {}
    for raw_item in value.split(","):
        item = raw_item.strip()
        name, separator, item_value = item.partition("=")
        name = name.strip()
        item_value = item_value.strip()
        if not separator:
            item_name = name if name else "<empty>"
            raise _usage_error(item_name, source, "expected name=value")
        if name not in _ACTOR_ITEMS:
            item_name = name if name else "<empty>"
            raise _usage_error(item_name, source, "unknown item")
        if name in parsed:
            raise _usage_error(name, source, "repeated item")
        if not item_value:
            raise _usage_error(name, source, "value is empty")
        if name == "kind" and item_value != "system":
            raise _usage_error(name, source, "only 'system' is allowed")
        parsed[name] = item_value
    return parsed


def parse_actor_value(text: str) -> dict[str, str]:
    """Parse the comma-separated caller identity value."""
    return _parse_actor_value(text, "actor value")


def _stdin_is_terminal(stdin: Any) -> bool:
    try:
        stream = sys.stdin if stdin is None else stdin
        return stream is not None and bool(stream.isatty())
    except Exception:
        return False


def current_actor(
    *,
    flag: str | None = None,
    env: Mapping[str, str] | None = None,
    stdin: Any = None,
    detected: Mapping[str, str] | None = None,
) -> dict[str, str | None]:
    """Return the caller identity for the current process.

    Items combine one by one: the flag over the variable over those the caller detected. A detected caller is an agent.
    """
    environment = os.environ if env is None else env
    parsed = dict(detected or {})
    for value, source in ((environment.get(ACTOR_ENV), ACTOR_ENV), (flag, "--actor")):
        if value is not None:
            parsed.update(_parse_actor_value(value, source))
    if parsed.get("kind") == "system":
        kind = "system"
    elif parsed.get("model") is not None or detected:
        kind = "agent"
    elif parsed:
        kind = "script"
    elif _stdin_is_terminal(stdin):
        kind = "person"
    else:
        kind = "script"

    return {
        "kind": kind,
        "login": pwd.getpwuid(os.getuid()).pw_name,
        "host": socket.gethostname(),
        "tool": parsed.get("tool"),
        "session": parsed.get("session"),
        "model": parsed.get("model"),
    }
