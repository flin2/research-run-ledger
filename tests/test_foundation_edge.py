# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import ast
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

# This mirrors the plan's foundation edge.
FOUNDATION_GLOBS = [
    "src/rrun/common/*.py",
    "src/rrun/endpoint/loader.py",
    "src/rrun/endpoint/framing.py",
    "src/rrun/endpoint/server.py",
    "tests/support/*.py",
    "tests/conventions/*.py",
    "tests/test_foundation_edge.py",
]

TOOL_FILE = Path("src/rrun/common/tool.py")
LAUNCHER_FILE = Path("tests/support/launcher.py")


def foundation_files() -> list[Path]:
    files = {
        path
        for pattern in FOUNDATION_GLOBS
        for path in ROOT.glob(pattern)
        if path.is_file() and path.relative_to(ROOT) != LAUNCHER_FILE
    }
    return sorted(files)


def _package_for(path: Path) -> str:
    relative = path.relative_to(ROOT)
    if relative.parts[0] == "src":
        parts = relative.with_suffix("").parts[1:]
    elif relative.parts[0] == "tests":
        parts = relative.with_suffix("").parts
    else:
        raise ValueError(f"file is outside the foundation: {relative}")
    if parts[-1] == "__init__":
        parts = parts[:-1]
    else:
        parts = parts[:-1]
    return ".".join(parts)


def _allowed_module(name: str, *, test_file: bool) -> bool:
    if name.split(".", 1)[0] in sys.stdlib_module_names:
        return True
    if test_file and name == "pytest":
        return True
    if name == "rrun.common" or name.startswith("rrun.common."):
        return True
    if name in {"rrun.endpoint", "rrun.endpoint.framing", "rrun.endpoint.server"}:
        return True
    return (
        name == "support" or name.startswith("support.") or name == "tests.support" or name.startswith("tests.support.")
    )


def find_forbidden_imports(source: str, *, package: str, test_file: bool) -> list[tuple[int, str]]:
    forbidden = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                relative_name = "." * node.level + (node.module or "")
                try:
                    module = importlib.util.resolve_name(relative_name, package)
                except ImportError:
                    module = f"relative import beyond {package}"
            else:
                module = node.module or ""
            modules = [module]
        else:
            continue
        forbidden.extend(
            (node.lineno, module) for module in modules if not _allowed_module(module, test_file=test_file)
        )
    return forbidden


def find_tool_name_occurrences(source: str) -> list[tuple[int, str]]:
    import_lines = set()
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            import_lines.update(range(node.lineno, node.end_lineno + 1))
    return [
        (line_number, line)
        for line_number, line in enumerate(source.splitlines(), start=1)
        if "rrun" in line.lower() and line_number not in import_lines
    ]


@pytest.mark.parametrize(
    ("kind", "source", "package", "test_file", "expected"),
    [
        pytest.param("imports", "import json\n", "rrun.common", False, [], id="imports-stdlib"),
        pytest.param(
            "imports", "from rrun import cli\n", "rrun.common", False, [(1, "rrun")], id="imports-forbidden"
        ),
        pytest.param("imports", "import pytest\n", "tests", True, [], id="imports-test-pytest"),
        pytest.param(
            "imports", "import pytest\n", "rrun.common", False, [(1, "pytest")], id="imports-production-pytest"
        ),
        pytest.param("tool-name", "from rrun.common.tool import COMMAND\n", "", False, [], id="tool-name-import"),
        pytest.param("tool-name", 'NAME = "Rrun"\n', "", False, [(1, 'NAME = "Rrun"')], id="tool-name-string"),
    ],
)
def test_checkers_find_allowed_and_forbidden_examples(kind, source, package, test_file, expected):
    if kind == "imports":
        actual = find_forbidden_imports(source, package=package, test_file=test_file)
    else:
        actual = find_tool_name_occurrences(source)
    assert actual == expected


def test_foundation_files_import_only_allowed_modules():
    violations = []
    for path in foundation_files():
        relative = path.relative_to(ROOT)
        source = path.read_text(encoding="utf-8")
        for line, module in find_forbidden_imports(
            source,
            package=_package_for(path),
            test_file=relative.parts[0] == "tests",
        ):
            violations.append(f"{relative}:{line}: imports forbidden module {module!r}")
    assert not violations, "\n".join(violations)


def test_tool_name_is_declared_in_common_tool():
    violations = []
    for path in foundation_files():
        relative = path.relative_to(ROOT)
        if relative in {TOOL_FILE, Path("tests/test_foundation_edge.py")}:
            continue
        source = path.read_text(encoding="utf-8")
        for line, text in find_tool_name_occurrences(source):
            violations.append(f"{relative}:{line}: {text!r}")
    assert not violations, "tool name outside import statements:\n" + "\n".join(violations)
