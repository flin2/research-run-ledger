# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import shutil
import subprocess
from functools import lru_cache


@lru_cache(maxsize=1)
def find_python38() -> str:
    """Find or install the uv-managed Python 3.8 interpreter."""
    uv = shutil.which("uv")
    if uv is None:
        raise RuntimeError("uv is required to find Python 3.8; install uv or add it to PATH")

    find_command = [uv, "python", "find", "3.8"]
    found = subprocess.run(find_command, capture_output=True, text=True, check=False)
    if found.returncode == 0 and found.stdout.strip():
        return found.stdout.strip()

    installed = subprocess.run([uv, "python", "install", "3.8"], capture_output=True, text=True, check=False)
    if installed.returncode != 0:
        detail = installed.stderr.strip() or installed.stdout.strip()
        raise RuntimeError(f"could not install Python 3.8 with uv: {detail}")

    found = subprocess.run(find_command, capture_output=True, text=True, check=False)
    if found.returncode != 0 or not found.stdout.strip():
        detail = found.stderr.strip() or found.stdout.strip()
        raise RuntimeError(f"uv could not find Python 3.8 after installation: {detail}")
    return found.stdout.strip()
