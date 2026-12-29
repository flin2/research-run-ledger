# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .tool import CONFIG_DIR_NAME, STATE_DIR_NAME

UNSET = object()


@dataclass(frozen=True)
class Setting:
    value: Any
    source: str


@dataclass
class Config:
    config_dir: Path
    state_dir: Path
    config_file: Path
    config_file_present: bool
    aliases: dict[str, str]
    values: dict[str, Any]
    settings: dict[str, Setting]
    sources: dict[str, str]
    site_tables: Mapping[str, Any]


def _environment(env: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if env is None else env


def _home(env: Mapping[str, str]) -> Path:
    value = env.get("HOME")
    return Path(value) if value else Path.home()


def config_dir(env: Mapping[str, str] | None = None) -> Path:
    values = _environment(env)
    xdg = values.get("XDG_CONFIG_HOME")
    if xdg and Path(xdg).is_absolute():
        return Path(xdg) / CONFIG_DIR_NAME
    return _home(values) / ".config" / CONFIG_DIR_NAME


def state_dir(env: Mapping[str, str] | None = None) -> Path:
    values = _environment(env)
    xdg = values.get("XDG_STATE_HOME")
    if xdg and Path(xdg).is_absolute():
        return Path(xdg) / STATE_DIR_NAME
    return _home(values) / ".local" / "state" / STATE_DIR_NAME


def resolve(*, flag: Any = UNSET, site: Any = UNSET, config: Any = UNSET, default: Any) -> Setting:
    for value, source in (
        (flag, "flag"),
        (site, "site file"),
        (config, "config.toml"),
        (default, "default"),
    ):
        if value is not UNSET:
            if isinstance(value, Setting):
                return value
            return Setting(value, source)
    raise AssertionError("default is required")


def _value_at(values: dict[str, Any], dotted: str) -> Any:
    current: Any = values
    for part in dotted.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _declared_paths(schema: Mapping[str, Any], prefix: str = "") -> list[str]:
    from .sites import Key, ListOf, MapOf, Table

    result: list[str] = []
    for name, node in schema.items():
        dotted = f"{prefix}.{name}" if prefix else name
        if isinstance(node, (Key, ListOf)):
            result.append(dotted)
        elif isinstance(node, Table):
            result.extend(_declared_paths(node.keys, dotted))
        elif isinstance(node, MapOf):
            if isinstance(node.table, Key):
                result.append(dotted)
            elif isinstance(node.table, Table):
                result.extend(_declared_paths(node.table.keys, dotted))
    return result


def load_config(
    tool_keys: Mapping[str, Any],
    env: Mapping[str, str] | None = None,
    *,
    site_tables: Mapping[str, Any] | None = None,
) -> Config:
    from .sites import Key, MapOf, read_toml, validate_mapping

    values = _environment(env)
    directory = config_dir(values)
    state = state_dir(values)
    path = directory / "config.toml"
    schema = {"alias": MapOf(Key("str")), **tool_keys}
    raw, present = read_toml(path, absent_ok=True)
    sources: dict[str, str] = {}
    normalized = validate_mapping(raw, schema, path, sources=sources, explicit_source="config.toml")
    aliases = normalized.get("alias", {})
    settings: dict[str, Setting] = {}
    for key in _declared_paths(tool_keys):
        setting_value = _value_at(normalized, key)
        settings[key] = Setting(setting_value, sources.get(key, "default"))
    return Config(
        config_dir=directory,
        state_dir=state,
        config_file=path,
        config_file_present=present,
        aliases=aliases,
        values=normalized,
        settings=settings,
        sources=sources,
        site_tables={} if site_tables is None else site_tables,
    )


def effective_alias(site: Any, config: Config) -> Setting:
    # A workstation's own alias is for the site's own account; a further account's alias comes from the site file.
    if site.key in config.aliases and getattr(site, "account", None) is None:
        return Setting(config.aliases[site.key], "config.toml")
    if site.sources.get("ssh.alias") == "site file":
        return Setting(site.ssh["alias"], "site file")
    return Setting(site.key, "default")
