# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Launch test targets with test-only hooks installed."""

import atexit
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
from collections.abc import Mapping, Sequence


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src"
TESTS = ROOT / "tests"
for import_root in (str(ROOT), str(SOURCE), str(TESTS)):
    if import_root not in sys.path:
        sys.path.insert(0, import_root)


def main(argv: Sequence[str] | None = None) -> int:
    """Run ``rrun`` or a ``module:function`` test target."""
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print("usage: launcher.py TARGET [ARGS...]", file=sys.stderr)
        return 2

    target = "rrun.cli:main" if args[0] == "rrun" else args[0]
    if ":" not in target:
        print("usage: launcher.py TARGET [ARGS...]", file=sys.stderr)
        return 2
    module_name, function_name = target.split(":", 1)
    if not module_name or not function_name:
        print("usage: launcher.py TARGET [ARGS...]", file=sys.stderr)
        return 2

    from rrun.common.checkpoints import install_test_hook

    install_test_hook()
    test_host_id = os.environ.get("RRUN_TEST_HOST_ID")
    if test_host_id is not None:
        from rrun.client.machine import _set_test_identity

        _set_test_identity(test_host_id)
    module = importlib.import_module(module_name)
    function = getattr(module, function_name)
    result = function(args[1:])
    if not isinstance(result, int):
        raise TypeError("test target {!r} did not return an integer".format(target))
    return result


def run_launched(
    target: str,
    args: Sequence[str] = (),
    env: Mapping[str, str] | None = None,
    cwd: str | os.PathLike[str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a launcher target under this interpreter and return captured output."""
    child_env = os.environ.copy()
    if env is not None:
        child_env.update(env)
    paths = [str(SOURCE), str(ROOT), str(TESTS)]
    if child_env.get("PYTHONPATH"):
        paths.append(child_env["PYTHONPATH"])
    child_env["PYTHONPATH"] = os.pathsep.join(paths)
    command = [sys.executable, str(Path(__file__).resolve()), target, *map(str, args)]
    return subprocess.run(
        command,
        cwd=cwd,
        env=child_env,
        capture_output=True,
        text=True,
        check=False,
    )


def patch_launcher(path: str | os.PathLike[str], code: str) -> None:
    """Add test code to a run's own copy of the launcher, which its jobs start, to run before its main function."""
    path, start = Path(path), 'if __name__ == "__main__":'
    path.write_text(path.read_text().replace(start, code + "\n\n\n" + start))


def checkpoint_target(args: Sequence[str]) -> int:
    """Exercise an abrupt checkpoint with observable cleanup side effects."""
    from rrun.common.checkpoints import checkpoint

    name, after_path, finally_path, atexit_path = args
    atexit.register(Path(atexit_path).write_text, "atexit ran\n", encoding="utf-8")
    try:
        checkpoint(name)
        Path(after_path).write_text("continued\n", encoding="utf-8")
    finally:
        Path(finally_path).write_text("finally ran\n", encoding="utf-8")
    return 0


def checkpoint_items_target(args: Sequence[str]) -> int:
    """Report parsed test items to the parent test process."""
    from rrun.common.checkpoints import test_items

    print(json.dumps({"items": test_items()}, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
