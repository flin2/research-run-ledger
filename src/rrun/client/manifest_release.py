# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Release retained manifests only after a store reservation."""

from contextlib import contextmanager
import fcntl
import logging
import os
import re
import secrets
import tempfile

from rrun.client._files import fsync_directory
from rrun.client.transport import Unreachable
from rrun.codes import LedgerError

_LOG = logging.getLogger(__name__)
_DIGEST = re.compile(r"[0-9a-f]{64}")


def state_identity(state_dir):
    """Create one durable random identity shared by all users of the state directory."""
    path = state_dir / "state_id"
    try:
        value = path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        fd, temporary = tempfile.mkstemp(prefix=".state-id-", dir=state_dir)
        try:
            with os.fdopen(fd, "w", encoding="ascii") as stream:
                stream.write(secrets.token_hex(16) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                pass
            fsync_directory(state_dir)
        finally:
            os.unlink(temporary)
        value = path.read_text(encoding="ascii").strip()
    if re.fullmatch(r"[0-9a-f]{32}", value) is None:
        raise ValueError("state_id is not 32 lowercase hexadecimal characters")
    return value


@contextmanager
def manifest_lock(state_dir):
    """Serialize uploads and physical release in the same state directory."""
    descriptor = os.open(state_dir / ".manifest-lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def release_retained(client):
    """Opportunistically reserve and remove eligible files after a successful flush."""
    if not (client.state_dir / "manifests").is_dir():
        return
    with manifest_lock(client.state_dir):
        _release_locked(client)


def _release_locked(client):
    """Opportunistically reserve and remove eligible files after a successful flush."""
    root = client.state_dir / "manifests"
    if not root.is_dir():
        return
    paths = {}
    for path in root.glob("*/*.jsonl.gz"):
        digest = path.name.removesuffix(".jsonl.gz")
        if _DIGEST.fullmatch(digest) and path.parent.name == digest[:2] and path.is_file():
            paths[digest] = path
    if not paths:
        return
    try:
        client._ensure_operation("manifest.release_check")
        client._ensure_operation("manifest.release")
        reply = client.transport.send(
            client._request(
                "manifest.release_check",
                {
                    "digests": sorted(paths),
                    "client_id": client.client_id,
                    "host_id": client.host_id,
                    "state_id": state_identity(client.state_dir),
                },
            )
        )
        eligible = reply.get("result", {}).get("eligible", {}) if reply.get("ok") else {}
        if not isinstance(eligible, dict):
            return
        for digest, path in paths.items():
            if eligible.get(digest) is not True:
                continue
            request = client._request(
                "manifest.release", {"digest": digest, "state_id": state_identity(client.state_dir)}
            )
            client.spool.put(request)
            report = client.spool.flush(client.transport, client.journal, client._before_send)
            result = report.results.get(request["request_id"])
            if not result or result[0] != "applied" or result[1].get("result", {}).get("released") is not True:
                continue
            try:
                path.unlink(missing_ok=True)
                fsync_directory(path.parent)
            except OSError as exc:
                _LOG.warning("Could not remove released manifest %s: %s", path, exc)
    except (LedgerError, Unreachable, OSError) as exc:
        _LOG.warning("Could not check retained manifest release: %s", exc)
