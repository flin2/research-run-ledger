# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Resolve and validate a submission spec without contacting a site."""

import json
from pathlib import Path, PurePosixPath
import re
import tomllib
from typing import Any

from rrun.codes import LedgerError
from rrun.model.outcome import PatternError, validate_pattern

_KEYS = {"site", "kind", "label", "entrypoint", "args", "with", "expect", "scratch", "resume_from", "resources", "job"}
_JOB_KEYS = {"name", "entrypoint", "args", "array", "after", "resources"}
_RESOURCE_KEYS = {"cpus", "memory", "walltime", "nodes", "tasks", "gpus", "partition", "queue", "account", "qos"}
_NAME = re.compile(r"[a-z][a-z0-9_-]{0,31}\Z")
_LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_ARRAY = re.compile(r"(?:[0-9]+(?:-[0-9]+(?::[0-9]+)?)?)(?:,[0-9]+(?:-[0-9]+(?::[0-9]+)?)?)*(?:%[0-9]+)?\Z")


def _bad(key: str, detail: str) -> None:
    raise LedgerError("spec_invalid", f"{key}: {detail}", key=key)


def _mapping(value: Any, key: str, allowed: set[str]) -> dict:
    if not isinstance(value, dict):
        _bad(key, "must be a table")
    unknown = set(value) - allowed
    if unknown:
        _bad(key, "unknown key(s): " + ", ".join(sorted(unknown)))
    return value


def _string(value: Any, key: str) -> str:
    if not isinstance(value, str) or not value or any(ord(c) < 32 or ord(c) == 127 for c in value):
        _bad(key, "must be a nonempty string without control characters")
    return value


def _strings(value: Any, key: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) or "\0" in item for item in value):
        _bad(key, "must be a list of strings without NUL characters")
    return list(value)


def _entrypoint(value: Any, key: str) -> str:
    value = _string(value, key)
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or str(path) == ".":
        _bad(key, "must be relative to DIR_SNAPSHOT without '..'")
    return str(path)


def resources(value: Any, key: str = "resources") -> dict[str, Any]:
    """Normalize resource values: memory is MiB and walltime is seconds."""
    data = _mapping(value, key, _RESOURCE_KEYS)
    result = {}
    for name, raw in data.items():
        field = f"{key}.{name}"
        if name in {"cpus", "nodes", "tasks", "gpus"}:
            if type(raw) is not int or raw < 1:
                _bad(field, "must be a positive integer")
            result[name] = raw
        elif name == "memory":
            if not isinstance(raw, str) or not (match := re.fullmatch(r"([1-9][0-9]*)([KMGT]?)", raw, re.I)):
                _bad(field, "must be a positive size with optional K, M, G or T suffix")
            amount = int(match[1])
            unit = match[2].upper()
            result[name] = (
                (amount + 1023) // 1024 if unit == "K" else amount * {"": 1, "M": 1, "G": 1024, "T": 1048576}[unit]
            )
        elif name == "walltime":
            if not isinstance(raw, str) or not (match := re.fullmatch(r"(?:(\d+)-)?(\d{2}):(\d{2}):(\d{2})", raw)):
                _bad(field, "must be [D-]HH:MM:SS")
            days, hours, minutes, seconds = (int(x or 0) for x in match.groups())
            if minutes >= 60 or seconds >= 60 or (days and hours >= 24) or not (days or hours or minutes or seconds):
                _bad(field, "is not a valid positive duration")
            result[name] = ((days * 24 + hours) * 60 + minutes) * 60 + seconds
        else:
            value = _string(raw, field)
            if not re.fullmatch(r"[A-Za-z0-9_.-]+", value):
                _bad(field, "must contain only ASCII letters, digits, dot, underscore or hyphen")
            result[name] = value
    return result


def resolve_spec(
    data: dict, *, defaults: dict | None = None, overrides: dict | None = None, site_defaults: dict | None = None
) -> dict:
    """Return the validated JSON-ready spec; overrides replace supplied top-level fields."""
    data = dict(_mapping(data, "spec", _KEYS))
    defaults = defaults or {}
    overrides = overrides or {}
    unknown = set(overrides) - (_KEYS - {"job"})
    if unknown:
        _bad("overrides", "unknown key(s): " + ", ".join(sorted(unknown)))
    for key, value in overrides.items():
        if value is not None:
            if key == "resources":
                data[key] = {**_mapping(data.get(key, {}), key, _RESOURCE_KEYS), **value}
            else:
                data[key] = value
    for key in ("site", "expect"):
        if key not in data and key in defaults and defaults[key] is not None:
            data[key] = defaults[key]
    for key in ("site", "kind", "entrypoint"):
        if key not in data:
            _bad(key, "is required")
    result = {key: _string(data[key], key) for key in ("site", "kind")}
    result["entrypoint"] = _entrypoint(data["entrypoint"], "entrypoint")
    for key in ("label", "scratch", "resume_from"):
        if key in data:
            result[key] = _string(data[key], key)
    if "label" in result and not _LABEL.fullmatch(result["label"]):
        _bad("label", "must be 1-64 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit")
    for key in ("args", "with", "expect"):
        result[key] = _strings(data.get(key, []), key)
    try:
        result["expect"] = [validate_pattern(x) for x in result["expect"]]
    except PatternError as exc:
        _bad("expect", str(exc))
    base = {**(site_defaults or {}), **_mapping(data.get("resources", {}), "resources", _RESOURCE_KEYS)}
    result["resources"] = resources(base)
    jobs = data.get("job", [{"name": "main"}])
    if not isinstance(jobs, list) or not jobs:
        _bad("job", "must be a nonempty array of tables")
    result["job"] = []
    seen = set()
    for i, raw in enumerate(jobs):
        key = f"job[{i}]"
        raw = _mapping(raw, key, _JOB_KEYS)
        name = raw.get("name")
        if not isinstance(name, str) or not _NAME.fullmatch(name) or name in seen:
            _bad(key + ".name", "must be unique and match [a-z][a-z0-9_-]{0,31}")
        after = raw.get("after", {})
        if not isinstance(after, dict) or any(k not in seen or v not in ("ok", "any") for k, v in after.items()):
            _bad(key + ".after", "must map earlier job names to 'ok' or 'any'")
        job = {
            "name": name,
            "entrypoint": _entrypoint(
                overrides.get("entrypoint") or raw.get("entrypoint", result["entrypoint"]), key + ".entrypoint"
            ),
            "args": _strings(raw.get("args", result["args"]), key + ".args"),
            "after": dict(sorted(after.items())),
        }
        if "array" in raw:
            array = raw["array"]
            if not isinstance(array, str) or not _ARRAY.fullmatch(array):
                _bad(key + ".array", "must be a range or comma list with an optional throttle")
            parts = array.split("%")
            if len(parts) == 2 and int(parts[1]) == 0:
                _bad(key + ".array", "throttle must be positive")
            for part in parts[0].split(","):
                if "-" in part:
                    first, last = part.split("-", 1)
                    end, _, step = last.partition(":")
                    if int(first) > int(end) or (step and int(step) == 0):
                        _bad(key + ".array", "invalid range or step")
            job["array"] = array
        job["resources"] = {
            **result["resources"],
            **resources(raw.get("resources", {}), key + ".resources"),
            **resources(overrides.get("resources") or {}, "overrides.resources"),
        }
        result["job"].append(job)
        seen.add(name)
    return result


def read_spec(path: Path, **kwargs: Any) -> dict:
    """Read TOML and resolve a submission spec."""
    try:
        data = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        _bad("spec", f"cannot read {path}: {exc}")
    return resolve_spec(data, **kwargs)


def canonical_json(spec: dict) -> str:
    """Return the canonical JSON representation stored with the run."""
    return json.dumps(spec, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
