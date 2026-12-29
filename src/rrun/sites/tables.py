# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Ledger-specific site file tables and storage resolution."""

import json
from pathlib import Path
from typing import Any

from rrun.common.output import ToolError
from rrun.common.sites import (
    ABSENT,
    Key,
    ListOf,
    MapOf,
    Site,
    SiteListing,
    Table,
    _SITE_KEY,
    _read_error,
    load_site,
    validate_mapping,
)
from rrun.endpoint.launcher import RUN_SCRATCH, RUN_SCRATCH_FORMS, check_env

_SUBMIT_KEYS = {
    **{name: Key("str", default=ABSENT) for name in ("partition", "account", "qos", "queue")},
    **{name: Key("int", default=ABSENT, minimum=1) for name in ("nodes", "tasks", "cpus")},
    **{name: Key("str", default=ABSENT) for name in ("memory", "walltime")},
}
# A further account states only what differs from the site's own values.
_ACCOUNT_KEYS = {
    "user": Key("str"),
    "alias": Key("str"),
    "transfer_site": Key("str", default=ABSENT),
    "machine": Key("str", default=ABSENT),
    "submit": Table({"defaults": Table(_SUBMIT_KEYS)}),
    "seal": Table(
        {
            "job": Table(
                {
                    "cpus": Key("int", default=ABSENT, minimum=1),
                    **{
                        name: Key("str", default=ABSENT)
                        for name in ("memory", "walltime", "partition", "account", "qos", "queue")
                    },
                }
            )
        }
    ),
}
SITE_TABLES = {
    "scheduler": Table({"driver": Key("str"), "poll_min_seconds": Key("int", default=60, minimum=0)}, optional=False),
    "env": MapOf(Key("str")),
    "storage": Table(
        {
            "root": Key("str", default=ABSENT),
            "scratch": MapOf(Key("str")),
            "cache": MapOf(Key("str")),
            "resolver": Key("str_list", default=ABSENT),
            "machine": Key("str", default=ABSENT),
            "needs_min_free": Key("str_list", default=ABSENT),
        }
    ),
    "submit": Table({"defaults": Table(_SUBMIT_KEYS)}),
    "capabilities": Table(
        {
            "accounting": Key("bool", default=True),
            "process_tracking": Key("str", default="none", choices=("cgroup", "none")),
            "node_scratch": Key("str", default=ABSENT),
            "terminal_record_seconds": Key("int", default=0, minimum=0),
            "quota_command": Key("str", default=ABSENT),
            "quota_free_command": Key("str_list", default=ABSENT),
            "attest_writers_stopped": Key("bool", default=False),
        }
    ),
    "seal": Table(
        {
            "job": Table(
                {
                    "cpus": Key("int", default=1, minimum=1),
                    "memory": Key("str", default="2G"),
                    "walltime": Key("str", default="02:00:00"),
                    **{name: Key("str", default=ABSENT) for name in ("partition", "account", "qos", "queue")},
                }
            ),
            "inline_max_files": Key("int", default=2000, minimum=0),
        }
    ),
    "transfer": Table({"direct_max_bytes": Key("int", default=ABSENT, minimum=0), "site": Key("str", default=ABSENT)}),
    "account": ListOf(Table(_ACCOUNT_KEYS)),
}


def _invalid(source: Path | str, key: str, detail: str) -> ToolError:
    name = source.name if isinstance(source, Path) else source
    fix = str(source) if isinstance(source, Path) else None
    return ToolError("config_invalid", f"{name}: {key} {detail}", exit_class="usage", fix=fix)


def _check_command(command: Any, *, path: Path, key: str) -> None:
    if command is not ABSENT and (not command or not command[0]):
        raise _invalid(path, key, "must start with a nonempty executable name")


def _check_site_key(value: Any, *, path: Path, key: str) -> None:
    if value is not ABSENT and _SITE_KEY.fullmatch(value) is None:
        raise _invalid(path, key, f"has invalid site key {value!r}")


def _uses_run_directory(path: str) -> bool:
    return "$DIR_RUN" in path or "${DIR_RUN}" in path


def _check_storage_paths(storage: dict[str, Any], *, source: Path | str) -> None:
    if storage["root"] == "":
        raise _invalid(source, "storage.root", "must not be empty")
    if storage["root"] is not ABSENT and _uses_run_directory(storage["root"]):
        raise _invalid(source, "storage.root", "must not use $DIR_RUN")
    for table in ("scratch", "cache"):
        for name, path in storage.get(table, {}).items():
            if not name:
                raise _invalid(source, f"storage.{table}", "place names must not be empty")
            if not path:
                raise _invalid(source, f"storage.{table}.{name}", "must not be empty")
            if _uses_run_directory(path) and (table != "scratch" or path not in RUN_SCRATCH_FORMS):
                detail = f"may use $DIR_RUN only in storage.scratch, as exactly {RUN_SCRATCH}"
                raise _invalid(source, f"storage.{table}.{name}", detail)
    if "node" in storage["scratch"]:
        raise _invalid(source, "storage.scratch.node", "is a reserved name: it asks for the node's own scratch")


def _check_storage(site: Site) -> None:
    storage = site.tables["storage"]
    _check_storage_paths(storage, source=site.path)
    _check_command(storage["resolver"], path=site.path, key="storage.resolver")
    has_root = storage["root"] is not ABSENT
    has_resolver = storage["resolver"] is not ABSENT
    if has_root == has_resolver:
        raise _invalid(site.path, "storage", "requires exactly one of root or resolver")
    for table in ("scratch", "cache"):
        if has_resolver and site.sources.get(f"storage.{table}") == "site file":
            raise _invalid(site.path, f"storage.{table}", "cannot be combined with resolver")
    if storage["machine"] == "":
        raise _invalid(site.path, "storage.machine", "must not be empty")
    # A resolver names its places only when it runs, so their names cannot be checked here.
    if storage["needs_min_free"] is not ABSENT and not has_resolver:
        for name in storage["needs_min_free"]:
            if name != "node" and name not in storage["scratch"]:
                raise _invalid(site.path, "storage.needs_min_free", f"names no scratch place: {name!r}")
    capabilities = site.tables["capabilities"]
    _check_command(capabilities["quota_free_command"], path=site.path, key="capabilities.quota_free_command")
    if capabilities["node_scratch"] is not ABSENT and _uses_run_directory(capabilities["node_scratch"]):
        raise _invalid(site.path, "capabilities.node_scratch", "must not use $DIR_RUN")


def _check_accounts(site: Site) -> None:
    users, aliases = [site.site["user"]], [site.ssh["alias"]]
    for index, entry in enumerate(site.tables["account"]):
        for name, seen in (("user", users), ("alias", aliases)):
            value = entry[name]
            if not value:
                raise _invalid(site.path, f"account[{index}].{name}", "must not be empty")
            if value in seen:
                raise _invalid(site.path, f"account[{index}].{name}", f"appears twice: {value!r}")
            seen.append(value)
        _check_site_key(entry["transfer_site"], path=site.path, key=f"account[{index}].transfer_site")
        if entry["machine"] == "":
            raise _invalid(site.path, f"account[{index}].machine", "must not be empty")


def _account_view(site: Site, account: str | None) -> Site:
    """Return the site as one of its accounts sees it; only here are an account's values merged."""
    entries = site.tables["account"]
    if entries:
        site.accounts = (site.site["user"], *(entry["user"] for entry in entries))
    else:
        # A site with one account keeps the tables it had.
        del site.tables["account"]
    if account is None or account == site.site["user"]:
        return site
    entry = next((item for item in entries if item["user"] == account), None)
    if entry is None:
        names = ", ".join(site.accounts or (site.site["user"],))
        raise ToolError(
            "config_invalid", f"{site.path.name}: no account {account!r}; the site has {names}", exit_class="usage"
        )
    site.account = account
    site.site = {**site.site, "user": account}
    site.ssh = {**site.ssh, "alias": entry["alias"]}
    site.sources["site.user"] = site.sources["ssh.alias"] = "site file"
    tables = site.tables
    for table, part in (("submit", "defaults"), ("seal", "job")):
        changed = {name: value for name, value in entry[table][part].items() if value is not ABSENT}
        tables[table] = {**tables[table], part: {**tables[table][part], **changed}}
        site.sources.update({f"{table}.{part}.{name}": "site file" for name in changed})
    for table, name, value in (("transfer", "site", entry["transfer_site"]), ("storage", "machine", entry["machine"])):
        if value is not ABSENT:
            tables[table] = {**tables[table], name: value}
            site.sources[f"{table}.{name}"] = "site file"
    return site


def load_site_file(key: str, *, config: Any, account: str | None = None) -> Site:
    """Load one site, validate its ledger-specific settings and return the view of one account.

    Without an account this is the view of the site's own. An account that the site does not have is refused.
    """
    try:
        site = load_site(key, SITE_TABLES, config=config)
    except UnicodeDecodeError as exc:
        path = config.config_dir / "sites" / f"{key}.toml"
        raise _read_error(path, exc) from exc
    _check_storage(site)
    if not site.tables["scheduler"]["driver"]:
        raise _invalid(site.path, "scheduler.driver", "must not be empty")
    _check_site_key(site.tables["transfer"]["site"], path=site.path, key="transfer.site")
    for name, value in site.tables["env"].items():
        try:
            check_env(name, value)
        except ValueError as exc:
            raise _invalid(site.path, f"env.{name}", str(exc)) from exc
    _check_accounts(site)
    return _account_view(site, account)


def list_site_files(*, config: Any) -> list[SiteListing]:
    """List sites with their individual file errors."""
    directory = config.config_dir / "sites"
    listings = []
    for path in sorted(directory.glob("*.toml"), key=lambda item: item.name):
        if not path.is_file():
            continue
        key = path.stem
        try:
            site = load_site_file(key, config=config)
        except ToolError as exc:
            listings.append(SiteListing(key=key, path=path, site=None, error=exc))
        else:
            listings.append(SiteListing(key=key, path=path, site=site, error=None))
    return listings


def parse_resolver_output(text: str, *, source: str) -> dict[str, Any]:
    """Validate a resolver's JSON storage table, naming its source on errors."""

    def object_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result = {}
        for name, value in pairs:
            if name in result:
                raise ValueError(f"duplicate key {name}")
            result[name] = value
        return result

    try:
        raw = json.loads(text, object_pairs_hook=object_pairs)
    except (ValueError, TypeError) as exc:
        raise ToolError("config_invalid", f"{source}: invalid resolver JSON: {exc}", exit_class="usage") from exc
    if not isinstance(raw, dict) or not {"root", "scratch"} <= set(raw) <= {"root", "scratch", "cache"}:
        raise ToolError(
            "config_invalid",
            f"{source}: resolver output must contain root and scratch, and may contain cache",
            exit_class="usage",
        )
    schema = {"root": Key("str"), "scratch": MapOf(Key("str")), "cache": MapOf(Key("str"))}
    # The common validator uses a filename; preserve the full caller-supplied source.
    try:
        values, _ = validate_mapping(raw, {name: schema[name] for name in raw}, Path("resolver"))
    except ToolError as exc:
        raise ToolError("config_invalid", f"{source}: {exc.message}", exit_class="usage") from exc
    _check_storage_paths(values, source=source)
    return {**values, "resolver": ABSENT}
