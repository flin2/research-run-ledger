# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Test-only checkpoint hooks shared by the controller and local endpoint."""

import os
import re
from collections.abc import Mapping

from .output import ToolError
from .tool import TEST_ENV

TEST_EXIT = 86

_KEY_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_installed = False
_controller_names: set[str] = set()
_endpoint_names: set[str] = set()
_items: dict[str, str] = {}


def install_test_hook(env: Mapping[str, str] | None = None) -> None:
    """Install test values from the named environment variable."""
    global _installed, _controller_names, _endpoint_names, _items
    values = os.environ if env is None else env
    raw = values.get(TEST_ENV, "")
    controller: set[str] = set()
    endpoint: set[str] = set()
    items: dict[str, str] = {}
    if raw:
        for part in raw.split(","):
            key, separator, value = part.partition("=")
            if not separator or not value:
                raise ValueError(f"malformed test item: {part!r}")
            if key == "checkpoint":
                if _NAME_RE.fullmatch(value) is None:
                    raise ValueError(f"malformed checkpoint name: {value!r}")
                (endpoint if value.startswith("ep.") else controller).add(value)
                continue
            if _KEY_RE.fullmatch(key) is None or "," in value or key in items:
                raise ValueError(f"malformed or duplicate test item: {part!r}")
            items[key] = value
    _controller_names = controller
    _endpoint_names = endpoint
    _items = items
    _installed = True


def checkpoint(name: str) -> None:
    """Exit immediately at a requested controller checkpoint."""
    if _installed and name in _controller_names:
        os._exit(TEST_EXIT)


def endpoint_checkpoints() -> list[str]:
    """Return requested names for the endpoint hello."""
    return sorted(_endpoint_names) if _installed else []


def test_items() -> dict[str, str]:
    """Return non-checkpoint test values for the endpoint hello."""
    return dict(_items) if _installed else {}


def endpoint_checkpoint(name: str) -> None:
    """Exit immediately when an in-process endpoint reaches a requested stop."""
    if _installed and name in _endpoint_names:
        os._exit(TEST_EXIT)


def stopped_at_endpoint(name: str) -> None:
    """Handle a checkpoint frame received from a remote endpoint."""
    if _installed:
        os._exit(TEST_EXIT)
    raise ToolError(
        "internal",
        f"endpoint stopped at checkpoint {name!r} without an installed test hook",
        exit_class="internal",
    )


def uninstall_test_hook() -> None:
    """Remove test values and restore production behavior."""
    global _installed, _controller_names, _endpoint_names, _items
    _installed = False
    _controller_names = set()
    _endpoint_names = set()
    _items = {}
