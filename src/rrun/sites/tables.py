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
    MapOf,
    Site,
    SiteListing,
    Table,
    _SITE_KEY,
    _read_error,
    load_site,
    validate_mapping,
)

_SUBMIT_KEYS = {
    **{name: Key("str", default=ABSENT) for name in ("partition", "account", "qos", "queue")},
    **{name: Key("int", default=ABSENT, minimum=1) for name in ("nodes", "tasks", "cpus")},
    **{name: Key("str", default=ABSENT) for name in ("memory", "walltime")},
}
SITE_TABLES = {
    "scheduler": Table({"driver": Key("str"), "poll_min_seconds": Key("int", default=60, minimum=0)}, optional=False),
    "storage": Table(
        {"root": Key("str", default=ABSENT), "scratch": MapOf(Key("str")), "resolver": Key("str_list", default=ABSENT)}
    ),
    "submit": Table({"defaults": Table(_SUBMIT_KEYS)}),
    "capabilities": Table(
        {
            "accounting": Key("bool", default=True),
            "process_tracking": Key("str", default="none", choices=("cgroup", "none")),
            "node_scratch": Key("str", default=ABSENT),
            "terminal_record_seconds": Key("int", default=0, minimum=0),
            "quota_command": Key("str", default=ABSENT),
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


def _check_storage_paths(storage: dict[str, Any], *, source: Path | str) -> None:
    if storage["root"] == "":
        raise _invalid(source, "storage.root", "must not be empty")
    for name, path in storage["scratch"].items():
        if not name:
            raise _invalid(source, "storage.scratch", "place names must not be empty")
        if not path:
            raise _invalid(source, f"storage.scratch.{name}", "must not be empty")


def _check_storage(site: Site) -> None:
    storage = site.tables["storage"]
    _check_storage_paths(storage, source=site.path)
    _check_command(storage["resolver"], path=site.path, key="storage.resolver")
    has_root = storage["root"] is not ABSENT
    has_resolver = storage["resolver"] is not ABSENT
    if has_root == has_resolver:
        raise _invalid(site.path, "storage", "requires exactly one of root or resolver")
    if has_resolver and site.sources.get("storage.scratch") == "site file":
        raise _invalid(site.path, "storage.scratch", "cannot be combined with resolver")


def load_site_file(key: str, *, config: Any) -> Site:
    """Load one site and validate its ledger-specific settings."""
    try:
        site = load_site(key, SITE_TABLES, config=config)
    except UnicodeDecodeError as exc:
        path = config.config_dir / "sites" / f"{key}.toml"
        raise _read_error(path, exc) from exc
    _check_storage(site)
    if not site.tables["scheduler"]["driver"]:
        raise _invalid(site.path, "scheduler.driver", "must not be empty")
    _check_site_key(site.tables["transfer"]["site"], path=site.path, key="transfer.site")
    return site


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
    if not isinstance(raw, dict) or set(raw) != {"root", "scratch"}:
        raise ToolError(
            "config_invalid", f"{source}: resolver output must contain exactly root and scratch", exit_class="usage"
        )
    # The common validator uses a filename; preserve the full caller-supplied source.
    try:
        values, _ = validate_mapping(raw, {"root": Key("str"), "scratch": MapOf(Key("str"))}, Path("resolver"))
    except ToolError as exc:
        raise ToolError("config_invalid", f"{source}: {exc.message}", exit_class="usage") from exc
    _check_storage_paths(values, source=source)
    return {**values, "resolver": ABSENT}
