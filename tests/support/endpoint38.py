# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Locate Python 3.8 and run endpoint code without importing controller modules."""

import os
from pathlib import Path
import shutil
import subprocess
import textwrap

import pytest

from rrun.common.tool import COMMAND, TEST_ENV
from support.py38 import find_python38


ROOT = Path(__file__).resolve().parents[2]
ENDPOINT = ROOT / "src" / COMMAND / "endpoint"


def _resolve_python38() -> str | None:
    configured = os.environ.get(TEST_ENV + "_PYTHON38")
    if configured:
        candidate = shutil.which(configured)
        if candidate is None and Path(configured).is_file():
            candidate = configured
    else:
        try:
            candidate = find_python38()
        except (OSError, RuntimeError, subprocess.SubprocessError):
            return None
    if not candidate:
        return None
    try:
        result = subprocess.run(
            [candidate, "-c", "import sys; print('{}.{}'.format(*sys.version_info[:2]))"],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return candidate if result.returncode == 0 and result.stdout.strip() == "3.8" else None


@pytest.fixture(scope="session")
def python38() -> str:
    """Return Python 3.8, skipping locally or failing when CI requires it."""
    interpreter = _resolve_python38()
    if interpreter is not None:
        return interpreter
    message = f"Python 3.8 was not found; set {TEST_ENV}_PYTHON38 or install it with uv"
    if os.environ.get(COMMAND.upper() + "_REQUIRE_PY38") == "1":
        pytest.fail(message)
    pytest.skip(message)


def run_endpoint_python(
    python38: str,
    *,
    code: str | None = None,
    script: str | os.PathLike[str] | None = None,
    args: tuple[str, ...] = (),
    cwd: str | os.PathLike[str] | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run code or a script after loading the endpoint as a standalone package."""
    if (code is None) == (script is None):
        raise ValueError("provide exactly one of code or script")
    bootstrap = textwrap.dedent(
        """
        import importlib.util
        from pathlib import Path
        import runpy
        import sys
        import types

        endpoint_root = Path(sys.argv[1])
        mode = sys.argv[2]
        payload = sys.argv[3]
        package = sys.argv[4]
        payload_args = sys.argv[5:]
        parent = types.ModuleType(package)
        parent.__path__ = [str(endpoint_root.parent)]
        parent.__package__ = package
        sys.modules[package] = parent
        spec = importlib.util.spec_from_file_location(
            package + ".endpoint",
            str(endpoint_root / "__init__.py"),
            submodule_search_locations=[str(endpoint_root)],
        )
        endpoint = importlib.util.module_from_spec(spec)
        sys.modules[package + ".endpoint"] = endpoint
        parent.endpoint = endpoint
        spec.loader.exec_module(endpoint)
        if mode == "code":
            sys.argv = ["<endpoint-test>"] + payload_args
            exec(compile(payload, "<endpoint-test>", "exec"), {"__name__": "__main__"})
        else:
            sys.argv = [payload] + payload_args
            runpy.run_path(payload, run_name="__main__")
        """
    )
    mode = "code" if code is not None else "script"
    payload = code if code is not None else str(script)
    child_env = os.environ.copy()
    if env is not None:
        child_env.update(env)
    command = [
        python38,
        "-c",
        bootstrap,
        str(ENDPOINT),
        mode,
        payload or "",
        COMMAND,
        *args,
    ]
    return subprocess.run(
        command,
        cwd=cwd,
        env=child_env,
        capture_output=True,
        text=True,
        check=False,
    )
