# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import copy
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from .output import ToolError
from .tool import COMMAND

REQUIRED = object()
ABSENT = object()
_MISSING = object()
_SITE_KEY = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_DATE_TEXT = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class Key:
    type: str
    default: Any = REQUIRED
    choices: tuple[Any, ...] | None = None
    minimum: int | None = None

    def __post_init__(self) -> None:
        if self.type not in {"str", "bool", "int", "str_list", "date"}:
            raise ValueError(f"unsupported key type: {self.type}")


@dataclass(frozen=True)
class Table:
    keys: Mapping[str, Any]
    optional: bool = True
    present_only: bool = False


@dataclass(frozen=True)
class MapOf:
    table: Any


@dataclass(frozen=True)
class ListOf:
    table: Table


@dataclass
class Site:
    key: str
    path: Path
    site: dict[str, Any]
    ssh: dict[str, Any]
    tables: dict[str, Any]
    sources: dict[str, str]
    # The further account this view is for, and the users of a site that has several accounts, its own first.
    account: str | None = None
    accounts: tuple[str, ...] = ()


def claim_arguments(site: Any) -> dict[str, Any]:
    """What a site session needs to make or check a run root's marker."""
    shared = {"shared": True} if getattr(site, "accounts", ()) else {}
    return {"site": site.key, **shared}


@dataclass
class SiteListing:
    key: str
    path: Path
    site: Site | None
    error: ToolError | None


def _invalid(path: Path, dotted: str, detail: str, *, fix: str | None = None) -> ToolError:
    label = f"{path.name}: {detail}"
    if dotted:
        label = f"{path.name}: {dotted} {detail}"
    return ToolError("config_invalid", label, exit_class="usage", fix=str(path) if fix is None else fix)


def _read_error(path: Path, error: BaseException) -> ToolError:
    return _invalid(path, "", f"cannot read file: {error}")


def read_toml(path: Path, *, absent_ok: bool = False) -> tuple[dict[str, Any], bool]:
    if absent_ok and not path.exists():
        return {}, False
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise _read_error(path, exc) from exc
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise _invalid(path, "", f"invalid TOML: {exc}") from exc
    return raw, True


def _type_name(key_type: str) -> str:
    return {
        "str": "a string",
        "bool": "a boolean",
        "int": "an integer",
        "str_list": "a list of strings",
        "date": "a date in YYYY-MM-DD form",
    }[key_type]


def _is_type(value: Any, key_type: str) -> bool:
    if key_type == "str":
        return isinstance(value, str)
    if key_type == "bool":
        return isinstance(value, bool)
    if key_type == "int":
        return isinstance(value, int) and not isinstance(value, bool)
    if key_type == "str_list":
        return isinstance(value, list) and all(isinstance(item, str) for item in value)
    if key_type == "date":
        if type(value) is date:
            return True
        if isinstance(value, str) and _DATE_TEXT.fullmatch(value):
            try:
                date.fromisoformat(value)
            except ValueError:
                return False
            return True
        return False
    return False


def _validate_key(value: Any, key: Key, *, path: Path, dotted: str) -> Any:
    if not _is_type(value, key.type):
        raise _invalid(path, dotted, f"must be {_type_name(key.type)}")
    if key.type == "date":
        value = value.isoformat() if type(value) is date else value
    if key.choices is not None and value not in key.choices:
        options = ", ".join(str(choice) for choice in key.choices)
        raise _invalid(path, dotted, f"must be one of {options}")
    if key.minimum is not None:
        if key.type == "int" and value < key.minimum:
            raise _invalid(path, dotted, f"must be at least {key.minimum}")
        if key.type == "str_list" and len(value) < key.minimum:
            raise _invalid(path, dotted, f"must contain at least {key.minimum} item(s)")
    return value


def _copy_default(value: Any) -> Any:
    if value is REQUIRED or value is ABSENT:
        return value
    return copy.deepcopy(value)


def _validate_value(
    value: Any,
    schema: Any,
    *,
    path: Path,
    dotted: str,
    sources: dict[str, str],
    explicit: bool,
    explicit_source: str,
) -> Any:
    source = explicit_source if explicit else "default"
    if isinstance(schema, Key):
        if value is _MISSING:
            if schema.default is REQUIRED:
                raise _invalid(path, dotted, "is required")
            result = _copy_default(schema.default)
        else:
            result = _validate_key(value, schema, path=path, dotted=dotted)
        sources[dotted] = source
        return result
    if isinstance(schema, Table):
        if value is _MISSING:
            if schema.present_only:
                sources[dotted] = "default"
                return ABSENT
            if not schema.optional:
                raise _invalid(path, dotted, "table is required")
            value = {}
            explicit = False
            source = "default"
        if not isinstance(value, dict):
            raise _invalid(path, dotted, "must be a table")
        sources[dotted] = source
        return validate_mapping(
            value,
            schema.keys,
            path,
            prefix=dotted,
            sources=sources,
            explicit_source=explicit_source,
        )
    if isinstance(schema, MapOf):
        if value is _MISSING:
            value = {}
            explicit = False
            source = "default"
        if not isinstance(value, dict):
            raise _invalid(path, dotted, "must be a table")
        sources[dotted] = source
        result = {}
        for name, item in value.items():
            entry_path = f"{dotted}.{name}"
            result[name] = _validate_value(
                item,
                schema.table,
                path=path,
                dotted=entry_path,
                sources=sources,
                explicit=True,
                explicit_source=explicit_source,
            )
        return result
    if isinstance(schema, ListOf):
        if value is _MISSING:
            value = []
            source = "default"
        if not isinstance(value, list):
            raise _invalid(path, dotted, "must be a list of tables")
        sources[dotted] = source
        return [
            _validate_value(
                item,
                schema.table,
                path=path,
                dotted=f"{dotted}[{index}]",
                sources=sources,
                explicit=True,
                explicit_source=explicit_source,
            )
            for index, item in enumerate(value)
        ]
    raise TypeError(f"unsupported schema node at {dotted}: {schema!r}")


def validate_mapping(
    raw: Any,
    schema: Mapping[str, Any],
    path: Path,
    *,
    prefix: str = "",
    sources: dict[str, str] | None = None,
    explicit_source: str = "site file",
) -> tuple[dict[str, Any], dict[str, str]] | dict[str, Any]:
    if not isinstance(raw, dict):
        dotted = prefix or "configuration"
        raise _invalid(path, dotted, "must be a table")
    own_sources = {} if sources is None else sources
    result: dict[str, Any] = {}
    for name, item in raw.items():
        if name not in schema:
            dotted = f"{prefix}.{name}" if prefix else name
            raise _invalid(path, "", f"unknown key {dotted}")
        dotted = f"{prefix}.{name}" if prefix else name
        result[name] = _validate_value(
            item,
            schema[name],
            path=path,
            dotted=dotted,
            sources=own_sources,
            explicit=True,
            explicit_source=explicit_source,
        )
    for name, node in schema.items():
        if name in raw:
            continue
        dotted = f"{prefix}.{name}" if prefix else name
        result[name] = _validate_value(
            _MISSING,
            node,
            path=path,
            dotted=dotted,
            sources=own_sources,
            explicit=False,
            explicit_source=explicit_source,
        )
    if sources is None:
        return result, own_sources
    return result


def _site_schema(key: str, tool_tables: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schema": Key("int"),
        "site": Table(
            {
                "key": Key("str"),
                "title": Key("str", default=""),
                "user": Key("str"),
                "hostnames": Key("str_list", minimum=1),
                "verified": Key("date", default=ABSENT),
            },
            optional=False,
        ),
        "ssh": Table(
            {
                "alias": Key("str", default=key),
                "fresh_login": Key("bool", default=False),
                "login_shell": Key("bool", default=False),
                "python": Key("str", default="python3"),
            }
        ),
        **tool_tables,
    }


def _validate_site(
    raw: dict[str, Any], path: Path, key: str, tool_tables: Mapping[str, Any]
) -> tuple[dict[str, Any], dict[str, str]]:
    schema = _site_schema(key, tool_tables)
    sources: dict[str, str] = {}
    root: dict[str, Any] = {}
    for name, value in raw.items():
        if name == "notes":
            if not isinstance(value, dict):
                raise _invalid(path, "", "notes must be a table")
            continue
        if name not in schema:
            raise _invalid(path, "", f"unknown key {name}")
        normalized = _validate_value(
            value,
            schema[name],
            path=path,
            dotted=name,
            sources=sources,
            explicit=True,
            explicit_source="site file",
        )
        if name == "schema" and normalized != 1:
            raise _invalid(path, "schema", "must equal 1")
        if name == "site" and normalized["key"] != key:
            raise _invalid(path, "site.key", f"must equal {key}")
        root[name] = normalized
    for name, node in schema.items():
        if name not in raw:
            root[name] = _validate_value(
                _MISSING,
                node,
                path=path,
                dotted=name,
                sources=sources,
                explicit=False,
                explicit_source="site file",
            )
    tables = {
        name: value for name, value in root.items() if name not in {"schema", "site", "ssh"} and value is not ABSENT
    }
    return {"schema": root["schema"], "site": root["site"], "ssh": root["ssh"], "tables": tables}, sources


def load_site(key: str, tool_tables: Mapping[str, Any], *, config: Any) -> Site:
    directory = config.config_dir / "sites"
    if not isinstance(key, str) or _SITE_KEY.fullmatch(key) is None:
        path = directory / f"{key}.toml"
        raise _invalid(path, "site.key", "has an invalid site key")
    path = directory / f"{key}.toml"
    if not path.exists():
        raise ToolError(
            "site_unknown",
            f"site {key!r} was not found in {directory}",
            exit_class="usage",
            fix=f"{COMMAND} site ls",
        )
    raw, _ = read_toml(path)
    validated, sources = _validate_site(raw, path, key, tool_tables)
    sources["schema"] = "site file"
    return Site(
        key=key,
        path=path,
        site=validated["site"],
        ssh=validated["ssh"],
        tables=validated["tables"],
        sources=sources,
    )


def list_sites(*, config: Any) -> list[SiteListing]:
    directory = config.config_dir / "sites"
    if not directory.exists():
        return []
    listings = []
    for path in sorted(directory.glob("*.toml"), key=lambda item: item.name):
        if not path.is_file():
            continue
        key = path.stem
        try:
            site = load_site(key, config.site_tables, config=config)
        except ToolError as exc:
            listings.append(SiteListing(key=key, path=path, site=None, error=exc))
        else:
            listings.append(SiteListing(key=key, path=path, site=site, error=None))
    return listings


def json_safe(value: Any) -> Any:
    if value is ABSENT:
        return None
    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items() if item is not ABSENT}
    if isinstance(value, list):
        return [json_safe(item) for item in value]
    return value
