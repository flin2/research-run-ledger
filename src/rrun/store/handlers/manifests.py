# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Canonical compressed manifest upload operation."""

import base64
import binascii
from pathlib import Path
import re
from typing import Any

from rrun.codes import LedgerError
from rrun.store.protocol import validate_digest
from rrun.store.manifests import validate_compressed_manifest, write_manifest_file


_ROLE_VALUES = {"snapshot", "seal"}


def _decode_body(data_text):
    if not isinstance(data_text, str):
        raise ValueError("manifest_b64 must be base64 text")
    try:
        compressed = base64.b64decode(data_text, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ValueError("manifest_b64 is not valid base64") from exc
    if base64.b64encode(compressed).decode("ascii") != data_text:
        raise ValueError("manifest_b64 must use canonical base64 encoding")
    return validate_compressed_manifest(compressed)


def _restored_body(manifest_dir, digest):
    try:
        path = Path(manifest_dir) / digest[:2] / (digest + ".jsonl.gz")
        decoded = validate_compressed_manifest(path.read_bytes())
        if decoded[2] != digest:
            raise ValueError("manifest digest mismatch")
        return decoded
    except (OSError, ValueError) as exc:
        raise LedgerError("dependency_missing", "verified manifest body is unavailable", digest=digest) from exc


def put(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Validate, persist and register one deterministic compressed manifest."""
    bodyless_replay = "replay" in ctx.request and "manifest_b64" not in args
    required = {"digest", "file_count", "byte_total", "role"}
    if not bodyless_replay:
        required.add("manifest_b64")
    if set(args) not in (required, required | {"state_id"}):
        raise ValueError("manifest.put requires digest, file_count, byte_total, role, and manifest_b64")
    digest = validate_digest(args["digest"])
    state_id = args.get("state_id")
    if state_id is not None and (not isinstance(state_id, str) or re.fullmatch(r"[0-9a-f]{32}", state_id) is None):
        raise ValueError("invalid state directory identity")
    file_count = args["file_count"]
    byte_total = args["byte_total"]
    role = args["role"]
    if type(file_count) is not int or file_count < 0:
        raise ValueError("file_count must be a nonnegative integer")
    if type(byte_total) is not int or byte_total < 0:
        raise ValueError("byte_total must be a nonnegative integer")
    if role not in _ROLE_VALUES:
        raise ValueError("role must be snapshot or seal")
    decoded = _restored_body(ctx.manifest_dir, digest) if bodyless_replay else _decode_body(args["manifest_b64"])
    _entries, canonical, content_digest, actual_file_count, actual_byte_total = decoded
    if content_digest != digest:
        raise LedgerError(
            "manifest_digest_mismatch",
            "claimed manifest digest does not match its canonical content",
            claimed=digest,
            actual=content_digest,
        )

    if file_count != actual_file_count or byte_total != actual_byte_total:
        raise ValueError(
            "manifest counts do not match content: expected {} entries and {} bytes".format(
                actual_file_count, actual_byte_total
            )
        )

    write_manifest_file(ctx.manifest_dir, digest, canonical)
    existing = ctx.connection.execute(
        "SELECT file_count, byte_total, compressed_size FROM manifests WHERE digest = ?",
        (digest,),
    ).fetchone()
    existing_role = ctx.connection.execute(
        "SELECT 1 FROM manifest_roles WHERE digest = ? AND role = ?",
        (digest, role),
    ).fetchone()
    if existing is None:
        ctx.connection.execute(
            "INSERT INTO manifests "
            "(digest, file_count, byte_total, compressed_size, arrival_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (digest, file_count, byte_total, len(canonical), ctx.at),
        )
        ctx.event(
            kind="manifest.stored",
            detail={"digest": digest, "role": role},
        )
    elif (existing["file_count"], existing["byte_total"]) != (file_count, byte_total):
        raise RuntimeError("manifest digest is already registered with different totals")
    ctx.connection.execute(
        "INSERT OR IGNORE INTO manifest_roles (digest, role) VALUES (?, ?)",
        (digest, role),
    )
    if existing is not None and existing_role is None:
        ctx.event(
            kind="manifest.role-added",
            detail={"digest": digest, "role": role},
        )
    # Older upload requests without a state ID cannot prove a retained physical copy.
    if state_id is not None:
        client = ctx.request["client"]
        location = "state:{}/{}".format(state_id, digest)
        # Preserve the release identity without asserting that the replaying client still has the body.
        verified_at = None if bodyless_replay else ctx.at
        updated = ctx.connection.execute(
            "UPDATE manifest_copies SET released_at = NULL, verified_at = ? WHERE digest = ? "
            "AND location_kind = 'client_retained' AND location = ? AND host_id IS ? AND client_id = ?",
            (verified_at, digest, location, client["host_id"], client["client_id"]),
        )
        if not updated.rowcount:
            ctx.connection.execute(
                "INSERT INTO manifest_copies (digest, location_kind, location, host_id, client_id, verified_at) "
                "VALUES (?, 'client_retained', ?, ?, ?, ?)",
                (digest, location, client["host_id"], client["client_id"], verified_at),
            )
    # A failed target copy leaves no verified row and is reported as pending.
    from rrun.store.backup import copy_dir_manifest

    for target in ctx.config.backup_targets:
        if target.startswith("dir:"):
            try:
                copy_dir_manifest(
                    ctx.connection, ctx.manifest_dir, target, digest, base_target=ctx.config.backup_bases.get(target)
                )
            except (OSError, ValueError):
                ctx.connection.execute(
                    "UPDATE manifest_copies SET verified_at = NULL WHERE digest = ? "
                    "AND location_kind = 'backup_target' AND location = ?",
                    (digest, target),
                )
    return {
        "digest": digest,
        "file_count": file_count,
        "byte_total": byte_total,
        "compressed_size": len(canonical),
        "role": role,
        "created": existing is None,
    }
