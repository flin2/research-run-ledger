# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read, write and locate the tracked project configuration file."""

from dataclasses import dataclass, replace
import os
from pathlib import Path
import subprocess
import tempfile
import tomllib
from typing import Any, Optional, Tuple

from rrun.client._files import atomic_text, ensure_directory, fsync_directory
from rrun.codes import LedgerError
from rrun.model.ids import is_project_key, is_store_id, new_project_id, suggest_project_key, validate_project_key


PROJECT_FILENAME = ".rrun/project.toml"
LEGACY_PROJECT_FILENAME = "rrun-project.toml"


@dataclass(frozen=True)
class LedgerBinding:
    """The ledger identity recorded in a project file."""

    name: str
    id: str
    path: str | None = None

    @property
    def directory_name(self) -> str:
        return f"{self.name}-{self.id}"


def is_ledger_name(value: Any) -> bool:
    return value != "default" and is_project_key(value)


@dataclass(frozen=True)
class Project:
    """Parsed project identity and defaults."""

    key: str
    id: str
    site: Optional[str]
    retrieval_root: str
    expect: Tuple[str, ...]
    root: Path
    ledger: LedgerBinding | None = None
    # The central ledger was chosen in the file; ledger stays None, as without a choice.
    default_ledger: bool = False
    scratch: str | None = None
    cache: str | None = None
    min_free: str | None = None


_STORAGE_DEFAULTS = ("scratch", "cache", "min_free")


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


def _binding_lines(binding: LedgerBinding) -> list[str]:
    lines = [f"name = {_toml_value(binding.name)}", f"id = {_toml_value(binding.id)}"]
    if binding.path is not None:
        lines.append(f"path = {_toml_value(binding.path)}")
    return lines


def _render_project(project: Project) -> str:
    lines = ["schema = 2", "", "[project]", "key = {}".format(_toml_value(project.key))]
    lines.append("id = {}".format(_toml_value(project.id)))
    lines.extend(["", "[defaults]"])
    if project.site is not None:
        lines.append("site = {}".format(_toml_value(project.site)))
    lines.append("retrieval_root = {}".format(_toml_value(project.retrieval_root)))
    lines.append("expect = {}".format(_toml_value(project.expect)))
    for name in _STORAGE_DEFAULTS:
        if getattr(project, name) is not None:
            lines.append("{} = {}".format(name, _toml_value(getattr(project, name))))
    if project.ledger is not None:
        lines.extend(["", "[ledger]", *_binding_lines(project.ledger)])
    elif project.default_ledger:
        lines.extend(["", "[ledger]", 'name = "default"'])
    return "\n".join(lines) + "\n"


def project_file(root: Path) -> Path:
    """Locate the project file at a root and refuse competing files."""
    current = root / PROJECT_FILENAME
    legacy = root / LEGACY_PROJECT_FILENAME
    if os.path.lexists(legacy):
        if os.path.lexists(current):
            _error(current, "file", f"both project files exist; remove {legacy}")
        return legacy
    return current


def read_project(path: Any) -> Project:
    """Read and validate a project TOML file, naming invalid keys in errors."""
    candidate = Path(path)
    if candidate.is_dir():
        file_path = project_file(candidate)
    elif candidate.name == LEGACY_PROJECT_FILENAME:
        project_file(candidate.parent)
        file_path = candidate
    elif candidate.name == "project.toml" and candidate.parent.name == ".rrun":
        project_file(candidate.parent.parent)
        file_path = candidate
    else:
        file_path = candidate
    legacy = file_path.name == LEGACY_PROJECT_FILENAME
    schema = 1 if legacy else 2
    try:
        raw = file_path.read_text(encoding="utf-8")
        data = tomllib.loads(raw)
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        _error(file_path, "file", "cannot read valid TOML ({})".format(exc))

    allowed_top = {"schema", "project", "defaults"}
    if not legacy:
        allowed_top.add("ledger")
    for name in data:
        if name not in allowed_top:
            _error(file_path, name, "unknown key")
    if "schema" not in data:
        _error(file_path, "schema", "missing required key")
    if type(data["schema"]) is not int or data["schema"] != schema:
        _error(file_path, "schema", f"must be integer {schema}")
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
    if not is_store_id(project_id):
        _error(file_path, "project.id", "must be 32 lowercase hexadecimal characters")

    defaults = data.get("defaults", {})
    if not isinstance(defaults, dict):
        _error(file_path, "defaults", "must be a table")
    for name in defaults:
        if name not in {"site", "retrieval_root", "expect", *_STORAGE_DEFAULTS}:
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
    storage = {name: defaults.get(name) for name in _STORAGE_DEFAULTS}
    for name, value in storage.items():
        if value is not None and (not isinstance(value, str) or not value):
            _error(file_path, "defaults." + name, "must be a nonempty string when given")
    ledger = None
    default_ledger = False
    if "ledger" in data:
        binding = data["ledger"]
        if not isinstance(binding, dict):
            _error(file_path, "ledger", "must be a table")
        for name in binding:
            if name not in {"name", "id", "path"}:
                _error(file_path, "ledger." + name, "unknown key")
        if binding.get("name") == "default":
            for name in ("id", "path"):
                if name in binding:
                    _error(file_path, "ledger." + name, "is not allowed with the name 'default'")
            default_ledger = True
        else:
            ledger = _parse_binding(file_path, binding)
    root = file_path.parent
    if not legacy and root.name == ".rrun":
        root = root.parent
    expect = tuple(expectations)
    return Project(key, project_id, site, retrieval_root, expect, root.resolve(), ledger, default_ledger, **storage)


def _parse_binding(file_path: Path, binding: dict[str, Any]) -> LedgerBinding:
    if not is_ledger_name(binding.get("name")):
        _error(file_path, "ledger.name", "must be a project key other than 'default'")
    if not is_store_id(binding.get("id")):
        _error(file_path, "ledger.id", "must be 32 lowercase hexadecimal characters")
    path = binding.get("path")
    if path is not None and (not isinstance(path, str) or not path or "\0" in path or Path(path).is_absolute()):
        _error(file_path, "ledger.path", "must be a nonempty relative path")
    return LedgerBinding(binding["name"], binding["id"], path)


def remembered_binding(state: Path, project: Project) -> LedgerBinding | None:
    """Read the last validated binding seen for this project on this workstation."""
    file = state / "bound" / project.id
    try:
        binding = tomllib.loads(file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (UnicodeError, tomllib.TOMLDecodeError) as exc:
        _error(file, "ledger", f"cannot read binding memory ({exc})")
    for name in binding:
        if name not in {"name", "id", "path"}:
            _error(file, "ledger." + name, "unknown key")
    return _parse_binding(file, binding)


def _left_ledgers(state: Path, project: Project) -> set[str]:
    """Read the IDs of the ledgers that this workstation took the project away from."""
    try:
        return set((state / "bound" / (project.id + ".left")).read_text(encoding="utf-8").split())
    except FileNotFoundError:
        return set()


def remember_binding(state: Path, project: Project, binding: LedgerBinding) -> None:
    """Keep a durable copy of a validated binding, unless this workstation has left that ledger."""
    if binding.id in _left_ledgers(state, project):
        return
    file = state / "bound" / project.id
    data = "\n".join(_binding_lines(binding)) + "\n"
    try:
        if file.read_text(encoding="utf-8") == data:
            return
    except (FileNotFoundError, UnicodeError):
        pass
    ensure_directory(file.parent)
    atomic_text(file, data)


def choose_binding(state: Path, project: Project, binding: LedgerBinding | None) -> None:
    """Remember a choice made on this workstation, so that an older checkout, by being read, does not undo it.

    The project is as it was before the choice.
    """
    file = state / "bound" / project.id
    try:
        remembered = remembered_binding(state, project)
    except LedgerError:
        remembered = None
    left = _left_ledgers(state, project)
    now = left | {item.id for item in (project.ledger, remembered) if item is not None}
    if binding is not None:
        now.discard(binding.id)
    if now != left:
        ensure_directory(file.parent)
        atomic_text(file.with_name(project.id + ".left"), "".join(item + "\n" for item in sorted(now)))
    if binding is not None:
        remember_binding(state, project, binding)
        return
    try:
        file.unlink()
    except FileNotFoundError:
        return
    fsync_directory(file.parent)


def init_project(
    repo_root: Any,
    key: Optional[str] = None,
    site: Optional[str] = None,
    retrieval_root: Optional[str] = None,
    expect: Optional[Tuple[str, ...]] = None,
    default_ledger: bool = False,
) -> Project:
    """Write a new tracked project file with a generated unique project ID."""
    root = Path(repo_root).resolve()
    file_path = project_file(root)
    if os.path.lexists(file_path):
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
    project = Project(
        chosen_key, new_project_id(), site, chosen_root, chosen_expect, root, default_ledger=default_ledger
    )
    _create_project_file(project)
    return project


def _create_project_file(project: Project) -> None:
    file_path = project.root / PROJECT_FILENAME
    file_path.parent.mkdir(exist_ok=True)
    try:
        with file_path.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(_render_project(project))
    except FileExistsError:
        raise LedgerError(
            "project_exists",
            "{} already exists".format(file_path),
            file=str(file_path),
        ) from None


def migrate_project(project: Project) -> None:
    """Write an existing legacy project in the current format."""
    file_path = project.root / PROJECT_FILENAME
    ensure_directory(file_path.parent)
    try:
        atomic_text(file_path, _render_project(project), replace=False)
    except FileExistsError:
        raise LedgerError("project_exists", f"{file_path} already exists", file=str(file_path)) from None


def rewrite_project_key(project: Project, key: str) -> Project:
    """Atomically rewrite the project file with the new key and existing ID and defaults."""
    return _rewrite_project(replace(project, key=validate_project_key(key)))


def rewrite_project_binding(project: Project, binding: LedgerBinding | None, *, default_ledger=False) -> Project:
    """Write the ledger choice, preserving the project's ID and defaults."""
    if (project.ledger, project.default_ledger) == (binding, default_ledger):
        return project
    if find_project(project.root) != project:
        raise LedgerError("project_file_invalid", "the project file changed while updating its ledger")
    return _rewrite_project(replace(project, ledger=binding, default_ledger=default_ledger))


def _rewrite_project(updated: Project) -> Project:
    source = project_file(updated.root)
    if source.name == LEGACY_PROJECT_FILENAME:
        migrate_project(updated)
        return updated
    path = source.resolve()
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
        candidate = project_file(current)
        if os.path.lexists(candidate):
            return read_project(candidate)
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


def current_project() -> Project | None:
    """Find the working directory's project, preserving errors in a found file."""
    try:
        return find_project(Path.cwd())
    except LedgerError as exc:
        if exc.code != "project_not_found":
            raise
        return None


def expand_run_handle(handle: str) -> str:
    """Scope a dot-prefixed handle to the working directory's project."""
    if handle.startswith("./"):
        return find_project(Path.cwd()).key + "/" + handle[2:]
    return handle


def repository_root(start: Any = ".") -> Path:
    """Return Git's top-level directory for a starting path."""
    return Path(os.fsdecode(_git_path_output(start, "rev-parse", "--show-toplevel").removesuffix(b"\n")))


def main_checkout_root(start: Any) -> Path:
    """Return the repository's main checkout, including from a linked worktree."""
    main = Path(start).resolve()
    if not (main / ".git").is_dir():
        output = _git_path_output(main, "worktree", "list", "--porcelain", "-z")
        first, _, attributes = output.partition(b"\0")
        if not first.startswith(b"worktree ") or attributes.startswith(b"bare\0"):
            raise ValueError("cannot find a main checkout for {}".format(start))
        main = Path(os.fsdecode(first.removeprefix(b"worktree "))).resolve()
        if not (main / ".git").exists():
            # For an absorbed submodule Git lists its administrative directory. Its configured worktree is the checkout.
            main = repository_root(main).resolve()
    output = _git_path_output(main, "rev-parse", "--is-inside-work-tree", "--show-superproject-working-tree")
    inside, _, parent = output.partition(b"\n")
    if inside != b"true":
        raise ValueError("cannot find a main checkout for {}".format(start))
    if parent:
        superproject = Path(os.fsdecode(parent.removesuffix(b"\n"))).resolve()
        return main_checkout_root(superproject) / main.relative_to(superproject)
    return main


def project_ledger_root(project: Project) -> Path:
    """Find the directory against which a project's ledger path is stored."""
    try:
        return main_checkout_root(project.root)
    except ValueError as exc:
        raise LedgerError("project_file_invalid", str(exc)) from exc


def bound_ledger(project: Project | None, selector: str | None, state: Path) -> LedgerBinding | None:
    """Match a tracked binding or an explicit selection of a remembered in-project ledger."""
    if project is None or selector == "default":
        return None
    binding = project.ledger
    if binding is None and selector is not None:
        binding = remembered_binding(state, project)
        if binding is None or binding.path is None:
            return None
    if binding is not None and selector in (None, binding.name, binding.directory_name):
        return binding
    return None


def is_project_ledger_database(database: Path) -> bool:
    """Recognize the store under the .rrun/ledgers directory of an in-project ledger."""
    store = database.resolve().parent
    project = store.parent.parent
    return (
        store.parent.name == "ledgers"
        and project.name == ".rrun"
        and ((project / "project.toml").is_file() or (store / ".gitignore").is_file())
    )


def ignore_ledger_directory(root: Path) -> None:
    """Keep local store files out of Git across changes to tracked files."""
    atomic_text(root / ".gitignore", "*\n")


def _git_path_output(start: Any, *args: str) -> bytes:
    try:
        result = subprocess.run(
            ["git", *args],
            cwd=str(start),
            capture_output=True,
            check=False,
        )
    except OSError as exc:
        raise ValueError("cannot find repository root: {}".format(exc)) from exc
    if result.returncode != 0:
        stderr = os.fsdecode(result.stderr).strip()
        raise ValueError("cannot find repository root: {}".format(stderr))
    return result.stdout
