# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Ledger workstation settings.

A configured kind overrides its shipped namesake key by key; omitted keys keep the shipped values.
"""

from collections.abc import Mapping
import os
from pathlib import Path
import re
from typing import Any

from rrun.common.config import Config, Setting, config_dir, effective_alias, load_config
from rrun.common.output import ToolError
from rrun.common.sites import ABSENT, Key, MapOf, Table, _read_error
from rrun.sites.tables import SITE_TABLES, _check_command, _check_site_key
from rrun.store import DEFAULT_KINDS, KindPolicy, StoreConfig

_KIND = Table(
    {
        "expect_required": Key("bool", default=ABSENT),
        "suggest_clean_after_days": Key("int", default=ABSENT, minimum=0),
        "record_days": Key("int", default=ABSENT, minimum=1),
        "auto_clean_after_days": Key("int", default=ABSENT, minimum=1),
        "auto_clean_sites": Key("str_list", default=[]),
    }
)
CONFIG_KEYS = {
    "store": Table({"home": Key("str", default="local"), "path": Key("str", default="$HOME/.local/share/rrun")}),
    "transfer": Table({"command": Key("str_list", default=ABSENT)}),
    "backup": Table(
        {
            "targets": Key("str_list", default=[]),
            "off_disk": Key("str_list", default=[]),
            "keep": Table(
                {
                    "daily": Key("int", default=31, minimum=0),
                    "weekly_months": Key("int", default=6, minimum=0),
                    "monthly": Key("str", default="all"),
                }
            ),
            "warn_after_hours": Key("int", default=36, minimum=1),
        }
    ),
    "retention": Table(
        {name: Key("int", default=ABSENT, minimum=1) for name in ("journal_days", "reply_days", "watch_log_days")}
    ),
    "kinds": MapOf(_KIND),
    "observe": Table({"unknown_poll_days": Key("int", default=14, minimum=1)}),
    "notify": Table(
        {
            "run": Table({name: Key("str_list", default=ABSENT) for name in ("finished", "failed", "unknown")}),
            "cleanup": Table({"pending": Key("str_list", default=ABSENT)}),
        }
    ),
    "guard": Table({"sites": Key("str_list", default=[])}),
}


def _invalid(config: Config, key: str, detail: str) -> None:
    raise ToolError(
        "config_invalid", f"{config.config_file.name}: {key} {detail}", exit_class="usage", fix=str(config.config_file)
    )


def expanded_store_path(config: Config, env: Mapping[str, str] | None = None) -> Path:
    """Expand the leading home component and return an absolute store path."""
    value = config.values["store"]["path"]
    for prefix in ("$HOME", "~"):
        if value == prefix or value.startswith(prefix + "/"):
            home = (os.environ if env is None else env).get("HOME") or str(Path.home())
            value = home + value[len(prefix) :]
            break
    else:
        value = os.path.expanduser(value)
    path = Path(value)
    if not path.is_absolute():
        _invalid(config, "store.path", "must expand to an absolute path")
    return path


def load_ledger_config(env: Mapping[str, str] | None = None) -> Config:
    """Load and validate the workstation file and effective kind defaults."""
    try:
        config = load_config(CONFIG_KEYS, env, site_tables=SITE_TABLES)
    except UnicodeDecodeError as exc:
        raise _read_error(config_dir(env) / "config.toml", exc) from exc

    path = config.config_file
    if not config.config_file_present and path.is_symlink():
        raise _read_error(path, FileNotFoundError("symbolic link target is missing"))
    expanded_store_path(config, env)
    _check_command(config.values["transfer"]["command"], path=path, key="transfer.command")
    for group, commands in config.values["notify"].items():
        for name, command in commands.items():
            _check_command(command, path=path, key=f"notify.{group}.{name}")

    home = config.values["store"]["home"]
    if home != "local":
        _check_site_key(home, path=path, key="store.home")
    for site_key in config.aliases:
        _check_site_key(site_key, path=path, key=f"alias.{site_key}")
    for site_key in config.values["guard"]["sites"]:
        _check_site_key(site_key, path=path, key="guard.sites")

    backup = config.values["backup"]
    for target in backup["targets"]:
        if not (
            target.startswith("dir:")
            and target[4:]
            or target.startswith("rclone:")
            and re.fullmatch(r"rclone:[^:]+:.+", target)
        ):
            _invalid(config, "backup.targets", f"has invalid target {target!r}")
    for target in backup["off_disk"]:
        if not (target.startswith("dir:") and target[4:]):
            _invalid(config, "backup.off_disk", f"has invalid directory {target!r}")
    monthly = backup["keep"]["monthly"]
    if monthly != "all" and re.fullmatch(r"[0-9]+", monthly) is None:
        _invalid(config, "backup.keep.monthly", "must be 'all' or a decimal count")
    kinds = config.values["kinds"]
    for name in kinds:
        if re.fullmatch(r"[a-z][a-z0-9-]*", name) is None:
            _invalid(config, f"kinds.{name}", "has an invalid kind name")
    for name, default in DEFAULT_KINDS.items():
        kinds.setdefault(name, {key: ([] if key == "auto_clean_sites" else ABSENT) for key in _KIND.keys})
        for key, value in default.as_dict().items():
            if kinds[name][key] is ABSENT and value is not None:
                kinds[name][key] = value
    for name, kind in kinds.items():
        for site_key in kind["auto_clean_sites"]:
            _check_site_key(site_key, path=path, key=f"kinds.{name}.auto_clean_sites")
        for key in ("expect_required", "suggest_clean_after_days"):
            if kind[key] is ABSENT:
                _invalid(config, f"kinds.{name}.{key}", "is required for a new kind")
    return config


def store_config(config: Config) -> StoreConfig:
    """Translate effective store policy fields into the store's configuration."""
    policies = {}
    for name, values in config.values["kinds"].items():
        record_days = values["record_days"]
        policies[name] = KindPolicy(
            values["expect_required"],
            values["suggest_clean_after_days"],
            None if record_days is ABSENT else record_days,
            None if values["auto_clean_after_days"] is ABSENT else values["auto_clean_after_days"],
            tuple(values["auto_clean_sites"]),
        )
    return StoreConfig(
        kinds=policies,
        backup_targets=tuple(config.values["backup"]["targets"]),
        backup_off_disk=tuple(config.values["backup"]["off_disk"]),
    )


def _flatten(values: Mapping[str, Any], prefix: str = "") -> dict[str, Any]:
    result = {}
    for key, value in values.items():
        path = f"{prefix}.{key}" if prefix else key
        if isinstance(value, Mapping) and value:
            result.update(_flatten(value, path))
        else:
            result[path] = value
    return result


def effective_settings(
    config: Config,
    site: Any = None,
    *,
    flags: Mapping[str, Any] | None = None,
    project: Mapping[str, Any] | None = None,
) -> dict[str, Setting]:
    """Return dotted settings with their source; accept nested or dotted overrides."""
    result = {
        key: Setting(None if value is ABSENT else value, config.sources.get(key, "default"))
        for key, value in _flatten(config.values).items()
    }
    if site is not None:
        site_values = {"site": site.site, "ssh": site.ssh, **site.tables}
        for key, value in _flatten(site_values).items():
            source = site.sources.get(key, "default")
            if key not in result or source == "site file" or result[key].source == "default":
                result[key] = Setting(None if value is ABSENT else value, source)
        result["ssh.alias"] = effective_alias(site, config)
    for mapping, source in ((project, "project"), (flags, "flag")):
        if mapping is not None:
            for key, value in _flatten(mapping).items():
                result[key] = Setting(value, source)
    return result
