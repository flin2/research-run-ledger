# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Stable host identity and state-directory client identity."""

import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile

from rrun.client._files import ensure_directory, fsync_directory


_UNREAD = object()
_HOST_ID: str | None | object = _UNREAD


def _read_linux_identity() -> str | None:
    for path in (Path("/etc/machine-id"), Path("/var/lib/dbus/machine-id")):
        try:
            value = path.read_text(encoding="ascii").strip()
        except (OSError, UnicodeError):
            continue
        if value:
            return value
    return None


def _read_macos_identity() -> str | None:
    try:
        result = subprocess.run(
            ["ioreg", "-rd1", "-c", "IOPlatformExpertDevice"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    match = re.search(r'"IOPlatformUUID"\s*=\s*"([^"]+)"', result.stdout)
    return None if match is None or not match.group(1).strip() else match.group(1).strip()


def host_identity() -> str | None:
    """Return this host's machine identity, reading the platform source once per process."""
    global _HOST_ID
    if _HOST_ID is _UNREAD:
        if sys.platform.startswith("linux"):
            _HOST_ID = _read_linux_identity()
        elif sys.platform == "darwin":
            _HOST_ID = _read_macos_identity()
        else:
            _HOST_ID = None
    return _HOST_ID  # type: ignore[return-value]


def _set_test_identity(host_id: str | None) -> None:
    """Override identity for a test-launched process only."""
    global _HOST_ID
    if host_id is not None and (not isinstance(host_id, str) or not host_id.strip()):
        raise ValueError("test host identity must be nonempty text or None")
    _HOST_ID = host_id


def client_identity(state_dir: str | os.PathLike[str], host_id: str | None = None) -> str:
    """Read or atomically create the client ID for a host in the state directory."""
    path = Path(state_dir) / "client_id"
    if host_id is not None:
        if host_id in {"", ".", ".."} or "/" in host_id or "\x00" in host_id:
            raise ValueError("host identity must be a single filename component")
        path = Path(state_dir) / "clients" / host_id
    directory = path.parent
    ensure_directory(directory)

    def read_existing() -> str:
        value = path.read_text(encoding="ascii").strip()
        if re.fullmatch(r"[0-9a-f]{32}", value) is None:
            raise ValueError("state client_id is not 32 lowercase hexadecimal characters")
        fsync_directory(directory)
        return value

    try:
        return read_existing()
    except FileNotFoundError:
        pass

    descriptor, temporary_name = tempfile.mkstemp(prefix=".client_id-", dir=directory)
    temporary = Path(temporary_name)
    value = secrets.token_hex(16)
    try:
        with os.fdopen(descriptor, "w", encoding="ascii") as stream:
            stream.write(value + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            return read_existing()
        fsync_directory(directory)
        return value
    finally:
        temporary.unlink(missing_ok=True)
