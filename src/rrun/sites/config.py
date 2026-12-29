# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Ledger workstation settings.

A configured kind overrides its shipped namesake key by key; omitted keys keep the shipped values.
"""

from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
import os
from pathlib import Path
import re
from typing import Any
import uuid

from rrun.client.transport import SSHStoreTransport, Unreachable, home_ledger_command, home_ssh_settings
from rrun.codes import LedgerError
from rrun.common.config import Config, Setting, config_dir, effective_alias, load_config
from rrun.common.output import ToolError
from rrun.common.sites import ABSENT, Key, ListOf, MapOf, Table, _read_error
from rrun.model.ids import is_store_id
from rrun.sites.project import (
    LedgerBinding,
    Project,
    bound_ledger,
    current_project,
    is_ledger_name,
    project_ledger_root,
    remember_binding,
)
from rrun.sites.tables import SITE_TABLES, _check_command, _check_site_key
from rrun.store import DEFAULT_KINDS, KindPolicy, StoreConfig, open_ledger_database
from rrun.store.schema import PROTOCOL_VERSION, format_time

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
    "store": Table(
        {
            "home": Key("str", default="local"),
            "path": Key("str", default="$HOME/.local/share/rrun"),
            "ledgers": Key("str", default="$HOME/.local/share/rrun-ledgers"),
            "new_projects": Key("str", default="default", choices=("default", "own")),
        }
    ),
    "actor": Table({"tool": ListOf(Table({"name": Key("str"), "session_env": Key("str")}))}),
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


def _store_path(config: Config, key: str, env: Mapping[str, str] | None = None) -> Path:
    """Expand the leading home component and return an absolute store path."""
    value = config.values["store"][key]
    for prefix in ("$HOME", "~"):
        if value == prefix or value.startswith(prefix + "/"):
            home = (os.environ if env is None else env).get("HOME") or str(Path.home())
            value = home + value[len(prefix) :]
            break
    else:
        value = os.path.expanduser(value)
    path = Path(value)
    if not path.is_absolute():
        _invalid(config, f"store.{key}", "must expand to an absolute path")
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
    _store_path(config, "path", env)
    _store_path(config, "ledgers", env)
    _check_command(config.values["transfer"]["command"], path=path, key="transfer.command")
    for group, commands in config.values["notify"].items():
        for name, command in commands.items():
            _check_command(command, path=path, key=f"notify.{group}.{name}")

    for index, tool in enumerate(config.values["actor"]["tool"]):
        for key, value in tool.items():
            if not value:
                _invalid(config, f"actor.tool[{index}].{key}", "must be a nonempty string")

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


def store_config(config: Config, backup: Mapping[str, Any] | None = None, *, in_project: bool = False) -> StoreConfig:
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
    if backup is None:
        backup = config.values["backup"]
    return StoreConfig(
        kinds=policies,
        backup_targets=tuple(backup["targets"]),
        backup_off_disk=tuple(backup["off_disk"]),
        backup_bases=backup.get("bases", {}),
        in_project=in_project,
    )


@dataclass(frozen=True)
class ResolvedLedger:
    """The home, location and policy a command uses for one ledger."""

    name: str
    expected_store_id: str | None
    home: str
    path: Path
    state_dir: Path
    backup: Mapping[str, Any]
    store_config: StoreConfig
    source: str
    in_project: bool = False


def ledger_backup(config: Config, directory_name: str | None = None) -> Mapping[str, Any]:
    """Use the configured backup policy with targets scoped to the ledger."""
    backup = config.values["backup"]
    if directory_name is None:
        return backup
    suffix = "/ledgers/" + directory_name
    mapped = {key: [target.rstrip("/") + suffix for target in backup[key]] for key in ("targets", "off_disk")}
    return {
        **backup,
        **mapped,
        "bases": dict(zip(mapped["targets"], backup["targets"])),
    }


def managed_bindings(managed: Path) -> list[LedgerBinding]:
    """List the managed directories that bear ledger identities."""
    bindings = []
    try:
        entries = sorted(managed.iterdir())
    except (FileNotFoundError, NotADirectoryError):
        entries = []
    for entry in entries:
        name, _, store_id = entry.name.rpartition("-")
        if is_store_id(store_id) and is_ledger_name(name) and entry.is_dir():
            bindings.append(LedgerBinding(name, store_id))
    return bindings


def managed_directory(config: Config, *, require_home: bool = True) -> Path:
    """Give the configured managed directory, requiring the home machine by default."""
    home = store_home(config)
    if require_home and home != "local":
        raise LedgerError(
            "store_not_local",
            f"the managed ledger directory is on {home}",
            fix=f"run the command on {home}",
        )
    return _store_path(config, "ledgers")


def store_home(config: Config) -> str:
    """Return the configured home for the default and managed ledgers."""
    return config.values["store"]["home"]


def remote_ledger_rows(config: Config, home: str) -> list[dict[str, Any]]:
    rows = home_ledger_command(config, home, "ls", "--home-only").get("items")
    if not isinstance(rows, list) or any(
        not isinstance(row, dict) or not is_ledger_name(row.get("name")) or not is_store_id(row.get("id"))
        for row in rows
    ):
        raise LedgerError("store_unreachable", f"rrun on {home} returned an invalid ledger listing")
    return rows


def _managed_binding(config: Config, home: str, selector: str) -> LedgerBinding:
    name, _, store_id = selector.rpartition("-")
    explicit = LedgerBinding(name, store_id) if is_ledger_name(name) and is_store_id(store_id) else None
    if explicit is None and not is_ledger_name(selector):
        raise ToolError("usage", "--ledger requires default, NAME or NAME-ID", exit_class="usage")
    if home == "local":
        managed = managed_directory(config)
        bindings = managed_bindings(managed)
    else:
        managed = home
        bindings = [LedgerBinding(item["name"], item["id"]) for item in remote_ledger_rows(config, home)]
    matches = [item for item in bindings if selector in (item.name, item.directory_name)]
    if not matches:
        if explicit is not None:
            return explicit
        raise LedgerError("ledger_missing", f"managed ledger {selector!r} does not exist in {managed}")
    if len(matches) == 1:
        return matches[0]
    choices = []
    for item in matches:
        for candidate in (item.directory_name, item.name):
            if sum(candidate in (b.name, b.directory_name) for b in bindings) == 1:
                choices.append(f"--ledger {candidate}")
                break
        else:
            choices.append(f"run from a project bound to {item.directory_name}")
    raise ToolError("usage", f"ledger {selector!r} is ambiguous; choose from {', '.join(choices)}", exit_class="usage")


def remote_store_transport(config: Config, ledger: ResolvedLedger, **options: Any) -> SSHStoreTransport:
    """Construct the home command for this resolved ledger's exact identity."""
    return SSHStoreTransport(
        **home_ssh_settings(config, ledger.home),
        home=ledger.home,
        ledger=ledger.name if ledger.expected_store_id is not None else None,
        store_id=ledger.expected_store_id,
        **options,
    )


def _remember_remote_binding(config: Config, ledger: ResolvedLedger, project: Project, binding: LedgerBinding) -> None:
    request = {
        "protocol": PROTOCOL_VERSION,
        "request_id": str(uuid.uuid4()),
        "op": "store.hello",
        "client": {"client_id": "read-only", "host_id": None},
        "actor": {"kind": "script"},
        "observed_at": format_time(),
        "args": {},
    }
    from rrun.client.client import _raise_reply_error

    try:
        reply = remote_store_transport(config, ledger).send(request)
    except Unreachable as exc:
        raise LedgerError("store_unreachable", f"could not reach rrun on {ledger.home} ({exc.message})") from exc
    if not reply["ok"]:
        _raise_reply_error(reply)
    result = reply.get("result")
    if not isinstance(result, dict) or result.get("store_id") != binding.id:
        raise LedgerError(
            "ledger_mismatch", f"rrun on {ledger.home} did not serve the expected ledger {binding.directory_name}"
        )
    remember_binding(config.state_dir, project, binding)


def resolve_ledger(
    config: Config,
    selector: str | None = None,
    *,
    use_project: bool = True,
    project: Project | None = None,
    binding: LedgerBinding | None = None,
    allow_missing_database: bool = False,
    require_local: bool = False,
) -> ResolvedLedger:
    """Resolve a flag, a tracked binding, or the default ledger, in that order."""
    home = store_home(config)
    if require_local and home != "local":
        raise LedgerError("store_not_local", "the store home is not local", fix=f"run the command on {home}")
    source = "flag" if selector is not None or binding is not None else "default"
    bound_project = None
    if binding is None and selector != "default" and use_project:
        if project is None:
            project = current_project()
        binding = bound_ledger(project, selector, config.state_dir)
        if binding is not None:
            bound_project = project
            if selector is None:
                source = "project"
    path = _store_path(config, "path")
    state = config.state_dir
    name = "default"
    expected_store_id = None
    directory_name = None
    in_project = False
    if binding is not None or selector not in (None, "default"):
        if binding is None:
            binding = _managed_binding(config, home, selector)
        name = binding.name
        expected_store_id = binding.id
        directory_name = binding.directory_name
        in_project = binding.path is not None
        if in_project:
            if project is None:
                raise LedgerError("project_file_invalid", "an in-project ledger path requires its project")
            path = Path(os.path.abspath(project_ledger_root(project) / binding.path / directory_name))
            home = "local"
        else:
            path = _store_path(config, "ledgers") / directory_name
        state = state / "ledgers" / directory_name
        if bound_project is not None and home == "local":
            try:
                connection = open_ledger_database(path / "store.sqlite3", expected_store_id, mode="ro")
            except LedgerError as exc:
                if not allow_missing_database or exc.code != "ledger_missing":
                    raise
            else:
                with closing(connection):
                    remember_binding(config.state_dir, bound_project, binding)
    backup = ledger_backup(config, directory_name)
    ledger = ResolvedLedger(
        name,
        expected_store_id,
        home,
        path,
        state,
        backup,
        store_config(config, backup, in_project=in_project),
        source,
        in_project=in_project,
    )
    if bound_project is not None and home != "local":
        _remember_remote_binding(config, ledger, bound_project, binding)
    return ledger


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
