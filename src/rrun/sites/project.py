# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read, write and locate the tracked project configuration file."""

from dataclasses import dataclass, replace
import os
from pathlib import Path
import re
import subprocess
import tempfile
import tomllib
from typing import Any, Optional, Tuple

from rrun.codes import LedgerError
from rrun.model.ids import is_project_key, new_project_id, suggest_project_key, validate_project_key


PROJECT_FILENAME = "rrun-project.toml"


@dataclass(frozen=True)
class Project:
    """Parsed project identity and defaults."""

    key: str
    id: str
    site: Optional[str]
    retrieval_root: str
    expect: Tuple[str, ...]
    root: Path


def _error(path: Path, key: str, reason: str) -> None:
    raise LedgerError(
        "project_file_invalid",
        "{}: {}: {}".format(path, key, reason),
        file=str(path),
        key=key,
    )


def _is_relative_setting(value: str) -> bool:
    return bool(value) and not value.startswith("/") and ".." not in value.split("/")


def _toml_string(value: str) -> str:
    escaped = []
    for char in value:
        codepoint = ord(char)
        escapes = {
            "\b": "\\b",
            "\t": "\\t",
            "\n": "\\n",
            "\f": "\\f",
            "\r": "\\r",
            '"': '\\"',
            "\\": "\\\\",
        }
        if char in escapes:
            escaped.append(escapes[char])
        elif codepoint < 0x20 or codepoint == 0x7F:
            escaped.append("\\u{:04X}".format(codepoint))
        else:
            escaped.append(char)
    return '"' + "".join(escaped) + '"'


def _toml_value(value: Any) -> str:
    if isinstance(value, str):
        return _toml_string(value)
    if type(value) is bool:
        return "true" if value else "false"
    if type(value) is int:
        return str(value)
    if isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value):
        return "[{}]".format(", ".join(_toml_string(item) for item in value))
    raise TypeError("unsupported TOML value type {!r}".format(type(value).__name__))


def _render_project(project: Project) -> str:
    lines = ["schema = 1", "", "[project]", "key = {}".format(_toml_value(project.key))]
    lines.append("id = {}".format(_toml_value(project.id)))
    lines.extend(["", "[defaults]"])
    if project.site is not None:
        lines.append("site = {}".format(_toml_value(project.site)))
    lines.append("retrieval_root = {}".format(_toml_value(project.retrieval_root)))
    lines.append("expect = {}".format(_toml_value(project.expect)))
    return "\n".join(lines) + "\n"


def _project_file(path: Any) -> Path:
    candidate = Path(path)
    if candidate.is_dir():
        return candidate / PROJECT_FILENAME
    return candidate


def read_project(path: Any) -> Project:
    """Read and validate a project TOML file, naming invalid keys in errors."""
    file_path = _project_file(path)
    try:
        raw = file_path.read_text(encoding="utf-8")
        data = tomllib.loads(raw)
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        _error(file_path, "file", "cannot read valid TOML ({})".format(exc))

    allowed_top = {"schema", "project", "defaults"}
    for name in data:
        if name not in allowed_top:
            _error(file_path, name, "unknown key")
    if "schema" not in data:
        _error(file_path, "schema", "missing required key")
    if type(data["schema"]) is not int or data["schema"] != 1:
        _error(file_path, "schema", "must be integer 1")
    if "project" not in data:
        _error(file_path, "project", "missing required table")
    project_table = data["project"]
    if not isinstance(project_table, dict):
        _error(file_path, "project", "must be a table")
    for name in project_table:
        if name not in {"key", "id"}:
            _error(file_path, "project." + name, "unknown key")
    for name in ("key", "id"):
        if name not in project_table:
            _error(file_path, "project." + name, "missing required key")
    key = project_table["key"]
    project_id = project_table["id"]
    if not isinstance(key, str) or not is_project_key(key):
        _error(file_path, "project.key", "is not a valid project key")
    if not isinstance(project_id, str) or re.fullmatch(r"[0-9a-f]{32}", project_id) is None:
        _error(file_path, "project.id", "must be 32 lowercase hexadecimal characters")

    defaults = data.get("defaults", {})
    if not isinstance(defaults, dict):
        _error(file_path, "defaults", "must be a table")
    for name in defaults:
        if name not in {"site", "retrieval_root", "expect"}:
            _error(file_path, "defaults." + name, "unknown key")
    site = defaults.get("site")
    if site is not None and (not isinstance(site, str) or not site):
        _error(file_path, "defaults.site", "must be a nonempty string when given")
    retrieval_root = defaults.get("retrieval_root", "runs")
    if not isinstance(retrieval_root, str) or not _is_relative_setting(retrieval_root):
        _error(file_path, "defaults.retrieval_root", "must be a relative path without '..'")
    expectations = defaults.get("expect", [])
    if not isinstance(expectations, list) or any(not isinstance(item, str) for item in expectations):
        _error(file_path, "defaults.expect", "must be a list of strings")
    for index, expectation in enumerate(expectations):
        if not _is_relative_setting(expectation):
            _error(
                file_path,
                "defaults.expect[{}]".format(index),
                "must be a relative glob without '..'",
            )
    return Project(key, project_id, site, retrieval_root, tuple(expectations), file_path.parent.resolve())


def init_project(
    repo_root: Any,
    key: Optional[str] = None,
    site: Optional[str] = None,
    retrieval_root: Optional[str] = None,
    expect: Optional[Tuple[str, ...]] = None,
) -> Project:
    """Write a new tracked project file with a generated unique project ID."""
    root = Path(repo_root).resolve()
    file_path = root / PROJECT_FILENAME
    if os.path.lexists(str(file_path)):
        raise LedgerError(
            "project_exists",
            "{} already exists".format(file_path),
            file=str(file_path),
        )
    chosen_key = suggest_project_key(root.name) if key is None else validate_project_key(key)
    if site is not None and (not isinstance(site, str) or not site):
        raise ValueError("site must be a nonempty string when given")
    chosen_root = "runs" if retrieval_root is None else retrieval_root
    if not isinstance(chosen_root, str) or not _is_relative_setting(chosen_root):
        raise ValueError("retrieval_root must be a relative path without '..'")
    if expect is not None and not isinstance(expect, (list, tuple)):
        raise TypeError("expect must be a list or tuple of relative glob strings")
    chosen_expect = tuple(expect or ())
    for index, pattern in enumerate(chosen_expect):
        if not isinstance(pattern, str):
            raise ValueError("expect[{}] must be a string".format(index))
        if not _is_relative_setting(pattern):
            raise ValueError("expect[{}] must be a relative glob without '..'".format(index))
    project = Project(chosen_key, new_project_id(), site, chosen_root, chosen_expect, root)
    try:
        with file_path.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(_render_project(project))
    except FileExistsError:
        raise LedgerError(
            "project_exists",
            "{} already exists".format(file_path),
            file=str(file_path),
        ) from None
    return project


def rewrite_project_key(project: Project, key: str) -> Project:
    """Atomically rewrite the project file with the new key and existing ID and defaults."""
    updated = replace(project, key=validate_project_key(key))
    path = (project.root / PROJECT_FILENAME).resolve()
    descriptor, temporary_name = tempfile.mkstemp(prefix=".rrun-project-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            os.fchmod(stream.fileno(), path.stat().st_mode & 0o777)
            stream.write(_render_project(updated))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)
    return updated


def find_project(start: Any) -> Project:
    """Return the nearest project and its root, stopping at a Git boundary."""
    location = Path(start).resolve()
    current = location if location.is_dir() else location.parent
    while True:
        project_file = current / PROJECT_FILENAME
        if project_file.is_file():
            return read_project(project_file)
        if os.path.lexists(str(current / ".git")):
            raise LedgerError(
                "project_not_found",
                "no {} found before Git boundary {}".format(PROJECT_FILENAME, current),
                directory=str(current),
            )
        parent = current.parent
        if parent == current:
            raise LedgerError(
                "project_not_found",
                "no {} found from {} to filesystem root".format(PROJECT_FILENAME, start),
                start=str(start),
            )
        current = parent


def expand_run_handle(handle: str) -> str:
    """Scope a dot-prefixed handle to the working directory's project."""
    if handle.startswith("./"):
        return find_project(Path.cwd()).key + "/" + handle[2:]
    return handle


def repository_root(start: Any = ".") -> Path:
    """Return Git's top-level directory for a starting path."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=str(start),
            capture_output=True,
            check=False,
        )
    except OSError as exc:
        raise ValueError("cannot find repository root: {}".format(exc)) from exc
    if result.returncode != 0:
        stderr = os.fsdecode(result.stderr).strip()
        raise ValueError("cannot find repository root: {}".format(stderr))
    return Path(os.fsdecode(result.stdout.removesuffix(b"\n")))
