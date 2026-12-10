# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Require endpoint imports to stay inside the endpoint package or stdlib."""

import ast
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
ENDPOINT = ROOT / "src" / "rrun" / "endpoint"
STDLIB = set(sys.stdlib_module_names) | set(sys.builtin_module_names) | {"__future__"}


def _module_name(source: Path) -> tuple[str, bool]:
    relative = source.relative_to(ENDPOINT)
    parts = list(relative.parts)
    is_package = parts[-1] == "__init__.py"
    if is_package:
        parts.pop()
    else:
        parts[-1] = Path(parts[-1]).stem
    name = "rrun.endpoint"
    if parts:
        name += "." + ".".join(parts)
    return name, is_package


def _inside_endpoint(name: str) -> bool:
    return name == "rrun.endpoint" or name.startswith("rrun.endpoint.")


def _resolve_relative(module_name: str, is_package: bool, level: int, suffix: str | None) -> str | None:
    current = module_name if is_package else module_name.rpartition(".")[0]
    parts = current.split(".")
    ascend = level - 1
    if ascend >= len(parts):
        return None
    base = parts[: len(parts) - ascend]
    if suffix:
        base.extend(suffix.split("."))
    return ".".join(base)


def _import_violations(source: Path) -> list[str]:
    module_name, is_package = _module_name(source)
    tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
    violations = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [(alias.name, alias.name) for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                resolved = _resolve_relative(module_name, is_package, node.level, node.module)
                rendered = "." * node.level + (node.module or "")
                if resolved is None or not _inside_endpoint(resolved):
                    violations.append(
                        "{}:{}: import {} climbs outside rrun.endpoint".format(
                            source.relative_to(ROOT), node.lineno, rendered
                        )
                    )
                continue
            imported = node.module or ""
            names = [(imported, "from {} import ...".format(imported))]
        else:
            continue

        for imported, rendered in names:
            if _inside_endpoint(imported):
                continue
            if imported == "rrun" or imported.startswith("rrun."):
                violations.append("{}:{}: forbidden import {}".format(source.relative_to(ROOT), node.lineno, rendered))
                continue
            top_level = imported.split(".", 1)[0]
            if top_level not in STDLIB and not (
                source.name in {"seal.py", "launcher.py"} and top_level in {"seal", "manifest"}
            ):
                violations.append(
                    "{}:{}: non-standard-library import {}".format(source.relative_to(ROOT), node.lineno, rendered)
                )
    return violations


def test_endpoint_imports_stay_within_the_package() -> None:
    sources = sorted(ENDPOINT.rglob("*.py"))
    assert ENDPOINT / "direct.py" in sources
    assert ENDPOINT / "listing.py" in sources
    assert ENDPOINT / "stage.py" in sources
    assert ENDPOINT / "submit.py" in sources
    assert ENDPOINT / "layout.py" in sources
    assert ENDPOINT / "launcher.py" in sources
    assert ENDPOINT / "reconcile.py" in sources
    violations = [violation for source in sources for violation in _import_violations(source)]

    assert not violations, "\n".join(violations)
