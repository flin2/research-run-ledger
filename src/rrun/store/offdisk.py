# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Identify manifest copies that are off the store's disk."""

import json
from pathlib import Path
import stat
import subprocess

from rrun.client.machine import host_identity
from rrun.store.queries import database_directory


def _remote_types():
    try:
        result = subprocess.run(["rclone", "config", "dump"], capture_output=True, check=True, timeout=30)
        config = json.loads(result.stdout)
        return config if isinstance(config, dict) else {}
    except (OSError, subprocess.SubprocessError, ValueError):
        return {}


# Wrappers name one underlying remote in their "remote" field; a path without a remote name is local.
_WRAPPERS = frozenset(("alias", "crypt", "chunker", "compress", "hasher"))


def _backend_type(remote, remote_types, depth=0):
    """Return the backend type under a remote, following wrappers; None when it cannot be established."""
    entry = remote_types.get(remote)
    remote_type = entry.get("type") if isinstance(entry, dict) else None
    if not isinstance(remote_type, str) or not remote_type:
        return None
    if remote_type not in _WRAPPERS:
        return remote_type
    underlying = entry.get("remote")
    if not isinstance(underlying, str) or not underlying or depth >= 5:
        return None
    name, separator, _path = underlying.partition(":")
    if not separator or not name or "/" in name:
        return "local"
    return _backend_type(name, remote_types, depth + 1)


def _directory_on_other_device(connection, location):
    root = database_directory(connection)
    if root is None:
        return False
    try:
        target = Path(location[4:]).expanduser().stat()
        return stat.S_ISDIR(target.st_mode) and target.st_dev != root.stat().st_dev
    except OSError:
        return False


def qualifying_copies(connection, config, digest, *, excluding=None, backup_only=False):
    """Return active qualifying copies and their reasons; never count the excluded identity."""
    if not digest:
        return []
    rows = connection.execute(
        "SELECT location_kind, location, host_id, client_id, verified_at FROM manifest_copies "
        "WHERE digest = ? AND released_at IS NULL",
        (digest,),
    ).fetchall()
    store_host = host_identity()
    # A shared directory ever registered on the store host (or an unknown host) is not off disk.
    unsafe_locations = {
        row[0]
        for row in connection.execute(
            "SELECT DISTINCT location FROM manifest_copies WHERE digest = ? AND location_kind = 'client_retained' "
            "AND (host_id IS NULL OR host_id = '' OR host_id = ?)",
            (digest, store_host),
        )
    }
    seen_locations = set()
    remote_types = None
    copies = []
    for row in rows:
        kind, location, host, client, verified = row
        if backup_only and (kind != "backup_target" or location not in config.backup_targets):
            continue
        identity = (kind, location, host, client)
        if identity == excluding or (
            excluding is not None and kind == "client_retained" and excluding[0] == kind and excluding[1] == location
        ):
            continue
        if location in seen_locations or (kind == "client_retained" and location in unsafe_locations):
            continue
        reason = None
        if kind == "backup_target" and verified:
            if (
                location.startswith("dir:")
                and location in config.backup_off_disk
                and _directory_on_other_device(connection, location)
            ):
                reason = "listed directory backup"
            elif location.startswith("rclone:"):
                remote = location[len("rclone:") :].split(":", 1)[0]
                if remote_types is None:
                    remote_types = _remote_types()
                remote_type = _backend_type(remote, remote_types)
                # union and combine have several upstreams and are not counted.
                if remote_type is not None and remote_type not in ("local", "union", "combine"):
                    reason = "non-local rclone backup"
        elif (
            (kind == "fetched" or (kind == "client_retained" and verified))
            and store_host
            and host
            and host != store_host
        ):
            reason = "copy on another machine"
        if reason:
            seen_locations.add(location)
            copies.append({"kind": kind, "location": location, "host_id": host, "client_id": client, "reason": reason})
    return copies
