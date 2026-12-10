# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
import shutil
from pathlib import Path


def find_sshd() -> str | None:
    """Find sshd on PATH or in common system sbin directories."""
    found = shutil.which("sshd")
    if found:
        return found

    for directory in ("/usr/sbin", "/usr/local/sbin", "/sbin"):
        candidate = Path(directory) / "sshd"
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return None
