# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import os
import pwd
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from rrun.common.config import config_dir

_BARE_KEY = re.compile(r"^[A-Za-z0-9_-]+$")


def tool_env(tmp_path: Path) -> dict[str, str]:
    """Return an environment with isolated home, config, state and tool variables."""
    env = os.environ.copy()
    for key in list(env):
        if key.startswith("RCLONE_") or key == "SSH_AUTH_SOCK":
            env.pop(key)
    env.update(
        HOME=str(tmp_path / "home"),
        XDG_CONFIG_HOME=str(tmp_path / "xdg-config"),
        XDG_STATE_HOME=str(tmp_path / "xdg-state"),
    )
    for key in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        Path(env[key]).mkdir(parents=True, exist_ok=True)
    return env


def _toml_key(value: str) -> str:
    return value if _BARE_KEY.fullmatch(value) else json.dumps(value, ensure_ascii=False)


def _toml_value(value: Any) -> str:
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return "[" + ", ".join(_toml_value(item) for item in value) + "]"
    raise TypeError(f"unsupported TOML value: {value!r}")


def _append_table(lines: list[str], path: tuple[str, ...], values: Mapping[str, Any]) -> None:
    if lines and lines[-1] != "":
        lines.append("")
    lines.append("[" + ".".join(_toml_key(part) for part in path) + "]")
    children = []
    for key, value in values.items():
        if isinstance(value, Mapping):
            children.append((key, value))
        else:
            lines.append(f"{_toml_key(key)} = {_toml_value(value)}")
    for key, child in children:
        _append_table(lines, (*path, key), child)


def _write_tables(path: Path, scalar_values: Mapping[str, Any], tables: Mapping[str, Any]) -> Path:
    lines = [f"{_toml_key(key)} = {_toml_value(value)}" for key, value in scalar_values.items()]
    for name, values in tables.items():
        if not isinstance(values, Mapping):
            raise TypeError(f"TOML table {name!r} must be a mapping")
        _append_table(lines, (name,), values)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def write_site(
    env: Mapping[str, str],
    key: str,
    *,
    user: str | None = None,
    hostnames: tuple[str, ...] | list[str] = ("*",),
    alias: str | None = None,
    python: str | None = None,
    fresh_login: bool | None = None,
    login_shell: bool | None = None,
    tables: Mapping[str, Any] | None = None,
) -> Path:
    """Write a site file under the isolated configuration directory."""
    if user is None:
        user = pwd.getpwuid(os.getuid()).pw_name
    site = {"key": key, "user": user, "hostnames": list(hostnames)}
    ssh = {}
    for name, value in (
        ("alias", alias),
        ("fresh_login", fresh_login),
        ("login_shell", login_shell),
        ("python", python),
    ):
        if value is not None:
            ssh[name] = value
    path = config_dir(env) / "sites" / f"{key}.toml"
    scalar_values = {"schema": 1}
    table_values = {"site": site, "ssh": ssh, **(tables or {})}
    return _write_tables(path, scalar_values, table_values)


def write_config(
    env: Mapping[str, str], *, aliases: Mapping[str, str] | None = None, values: Mapping[str, Any] | None = None
) -> Path:
    """Write workstation configuration under the isolated configuration directory."""
    tables = dict(values or {})
    tables["alias"] = dict(aliases or {})
    path = config_dir(env) / "config.toml"
    return _write_tables(path, {}, tables)


def stand_in_home(tmp_path: Path, name: str) -> Path:
    """Create an empty directory representing a site's home."""
    home = tmp_path / name
    home.mkdir(parents=True, exist_ok=True)
    return home
