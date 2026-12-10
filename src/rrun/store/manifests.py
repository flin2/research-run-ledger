# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Canonical manifest validation and durable digest-named file writes."""

import os
from pathlib import Path
import stat
import tempfile
from typing import Any

from rrun.endpoint import manifest as endpoint_manifest


def validate_compressed_manifest(data: bytes) -> tuple[list[dict[str, Any]], bytes, str, int, int]:
    """Decode canonical gzip bytes and return entries, codec bytes, digest and totals."""
    if not isinstance(data, bytes):
        raise ValueError("compressed manifest must be bytes")
    try:
        entries = endpoint_manifest.decode_manifest(data)
        canonical_gzip = endpoint_manifest.encode_manifest(entries)
        digest = endpoint_manifest.manifest_digest(entries)
    except endpoint_manifest.EndpointManifestError as exc:
        raise ValueError("compressed manifest is invalid: {}".format(exc)) from exc
    if data != canonical_gzip:
        raise ValueError("compressed manifest does not use the canonical codec")
    # File count includes every path record; byte total counts regular-file payload bytes.
    file_count = len(entries)
    byte_total = sum(entry["size"] for entry in entries if entry["type"] == "file")
    return entries, canonical_gzip, digest, file_count, byte_total


def _fsync_directory(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def write_manifest_file(manifest_dir: str | Path, digest: str, encoded: bytes) -> Path:
    """Write deterministic gzip bytes using same-directory fsync and atomic rename."""
    if len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest):
        raise ValueError("digest must be 64 lowercase hexadecimal characters")
    root = Path(manifest_dir)
    root.mkdir(exist_ok=True)
    directory = root / digest[:2]
    directory.mkdir(exist_ok=True)
    destination = directory / (digest + ".jsonl.gz")
    identical = False
    try:
        mode = destination.lstat().st_mode
        identical = stat.S_ISREG(mode) and destination.read_bytes() == encoded
    except OSError:
        pass
    if not identical:
        descriptor, temporary_name = tempfile.mkstemp(prefix="." + digest + ".", suffix=".tmp", dir=directory)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
    _fsync_directory(directory)
    # A previous write may have created the prefix without making it durable.
    _fsync_directory(root)
    return destination
