# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Check optional test prerequisites."""

import os
from pathlib import Path
import shutil

import pytest

from conftest import _capabilities


@pytest.mark.parametrize("has_keygen", [True, False], ids=["with-keygen", "without-keygen"])
def test_sshd_capability_with_daemon_outside_path(monkeypatch: pytest.MonkeyPatch, has_keygen: bool) -> None:
    daemon = "/usr/local/sbin/sshd"
    commands = {"ssh": "/usr/bin/ssh"}
    if has_keygen:
        commands["ssh-keygen"] = "/usr/bin/ssh-keygen"

    with monkeypatch.context() as patch:
        patch.setattr(shutil, "which", commands.get)
        patch.setattr(Path, "is_file", lambda path: str(path) == daemon)
        patch.setattr(os, "access", lambda path, mode: mode == os.X_OK and str(path) in (daemon, *commands.values()))
        available, reason = _capabilities()["sshd"]

    assert available is has_keygen
    assert reason == "requires OpenSSH sshd, plus ssh and ssh-keygen on PATH"
