# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Shared test isolation and optional-tool marker handling."""

import os
from pathlib import Path
import shutil
import subprocess

import pytest


from support.sites import tool_env as make_tool_env
from support.tools import find_sshd


pytest_plugins = ("support.endpoint38", "standins.scheduler.fixture")


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register the explicit opt-in for tests that contact a real site."""
    parser.addoption(
        "--run-site",
        action="store_true",
        default=False,
        help="run tests marked site against an explicitly configured real site",
    )


@pytest.fixture(autouse=True)
def isolate_user_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Give every test private home and XDG directories and clear actor hooks."""
    isolated = tmp_path / "_isolated"
    isolated.mkdir()
    locations = {
        "HOME": isolated / "home",
        "XDG_CONFIG_HOME": isolated / "config",
        "XDG_STATE_HOME": isolated / "state",
        "XDG_DATA_HOME": isolated / "data",
        "XDG_CACHE_HOME": isolated / "cache",
    }
    for variable, location in locations.items():
        location.mkdir()
        monkeypatch.setenv(variable, str(location))
    monkeypatch.delenv("RRUN_TEST", raising=False)
    monkeypatch.delenv("RRUN_ACTOR", raising=False)


@pytest.fixture
def tool_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """Provide isolated configuration for foundation tests."""
    env = make_tool_env(tmp_path)
    for key in tuple(os.environ):
        if key.startswith("RCLONE_") or key == "SSH_AUTH_SOCK":
            monkeypatch.delenv(key, raising=False)
    for key in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(key, env[key])
    return env


def _executable(path: str | None) -> bool:
    return path is not None and os.access(path, os.X_OK)


def _systemd_user_session() -> bool:
    systemctl = shutil.which("systemctl")
    if systemctl is None:
        return False
    try:
        result = subprocess.run(
            [systemctl, "--user", "show-environment"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def _capabilities() -> dict[str, tuple[bool, str]]:
    return {
        "sshd": (
            find_sshd() is not None and _executable(shutil.which("ssh")) and _executable(shutil.which("ssh-keygen")),
            "requires OpenSSH sshd, plus ssh and ssh-keygen on PATH",
        ),
        "rclone": (
            _executable(shutil.which("rclone")),
            "requires the rclone executable on PATH",
        ),
        "rsync": (
            _executable(shutil.which("rsync")),
            "requires the rsync executable on PATH",
        ),
        "systemd": (
            _systemd_user_session(),
            "requires a working systemctl --user session",
        ),
    }


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip opt-in and optional-tool tests when their requirements are absent."""
    capabilities = getattr(config, "_rrun_capabilities", None)
    if capabilities is None:
        capabilities = _capabilities()
        config._rrun_capabilities = capabilities
    site_enabled = config.getoption("--run-site")

    for item in items:
        if item.get_closest_marker("site") is not None and not site_enabled:
            item.add_marker(pytest.mark.skip(reason="requires explicit --run-site"))
        for marker_name, (available, reason) in capabilities.items():
            if item.get_closest_marker(marker_name) is not None and not available:
                item.add_marker(pytest.mark.skip(reason=reason))
