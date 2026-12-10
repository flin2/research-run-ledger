# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Compile and import every endpoint module under Python 3.8."""

from pathlib import Path

from support.endpoint38 import run_endpoint_python


def test_endpoint_modules_compile_and_import_under_python38(
    python38: str,
) -> None:
    endpoint_root = Path(__file__).resolve().parents[1] / "src" / "rrun" / "endpoint"
    code = """
import importlib
from pathlib import Path
import sys

root = Path(sys.argv[1])
assert (root / 'direct.py').is_file()
assert (root / 'listing.py').is_file()
assert (root / 'stage.py').is_file()
assert (root / 'submit.py').is_file()
assert (root / 'layout.py').is_file()
assert (root / 'launcher.py').is_file()
assert (root / 'seal.py').is_file()
assert (root / 'reconcile.py').is_file()
for source in sorted(root.rglob('*.py')):
    compile(source.read_bytes(), str(source), 'exec')
    relative = source.relative_to(root)
    parts = list(relative.parts)
    if parts[-1] == '__init__.py':
        parts.pop()
    else:
        parts[-1] = Path(parts[-1]).stem
    name = 'rrun.endpoint' + ('.' + '.'.join(parts) if parts else '')
    importlib.import_module(name)
assert 'observe_direct' in sys.modules['rrun.endpoint.direct'].OPS
assert 'listing_tail' in sys.modules['rrun.endpoint.listing'].OPS
assert 'stage_publish' in sys.modules['rrun.endpoint.stage'].OPS
assert 'submit_run' in sys.modules['rrun.endpoint.submit'].OPS
assert 'reconcile_receipts' in sys.modules['rrun.endpoint.reconcile'].OPS
assert getattr(sys.modules['rrun'], '__file__', None) is None
"""
    result = run_endpoint_python(
        python38,
        code=code,
        args=(str(endpoint_root),),
    )

    assert result.returncode == 0, result.stdout + result.stderr
