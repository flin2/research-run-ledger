# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Manifest format for ledger files.

An entry represents every path below the root; the root itself is excluded.

Paths are relative POSIX paths with no leading ``./``, trailing slash or empty component.

Paths contain no ``.`` or ``..`` component.

Paths and symlink targets are strictly decoded as UTF-8 when read from the filesystem.

File entries have keys ``path``, ``type``, ``size``, ``sha256`` and ``exec`` in that order.

Symlink entries have keys ``path``, ``type`` and ``target`` in that order.

Directory entries have keys ``path`` and ``type`` in that order.

Files include a nonnegative size in bytes and a 64-character lowercase SHA-256 digest.

The file ``exec`` value is a boolean recording only the owner execute bit.

Directories have no content fields; hard links are recorded as ordinary files.

Each regular file is read once in chunks of 1 MiB.

Symlink targets are recorded verbatim without following the links.

Entries for special files are refused.

Each entry is compact JSON encoded as UTF-8 with ``ensure_ascii=False`` and a final LF.

JSON uses ``separators=(",", ":")`` and the entry key orders stated above.

Entries are sorted by the UTF-8 bytes of their paths and concatenated without a header.

The manifest digest is lowercase SHA-256 of the canonical bytes.

An empty tree has empty canonical bytes.

Stored manifests use gzip with ``mtime=0`` and an empty filename.

The parser rejects unsorted or duplicate paths and any noncanonical JSON representation."""

import gzip
import hashlib
import io
import json
import os
import stat
from typing import Any, Dict, List, Mapping, Sequence, Tuple
import zlib


class EndpointManifestError(Exception):
    """Endpoint manifest error carrying a controller error-code name."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _unreadable(message: str) -> None:
    _fail("manifest_unreadable", message)


_FILE_KEYS = ("path", "type", "size", "sha256", "exec")
_SYMLINK_KEYS = ("path", "type", "target")
_DIR_KEYS = ("path", "type")


def _fail(code: str, message: str) -> None:
    raise EndpointManifestError(code, message)


def _valid_text(value: str, field: str) -> None:
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        _fail("manifest_unsupported_entry", "{} is not valid UTF-8".format(field))


def _valid_path(path: Any) -> str:
    if not isinstance(path, str):
        _fail("manifest_invalid", "manifest path must be a string")
    _valid_text(path, "manifest path")
    if (
        not path
        or path.startswith("/")
        or path.endswith("/")
        or "\x00" in path
        or any(part in ("", ".", "..") for part in path.split("/"))
    ):
        _fail("manifest_invalid", "invalid manifest path {!r}".format(path))
    return path


def _decode_text(value: bytes, field: str) -> str:
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        _fail("manifest_unsupported_entry", "{} is not valid UTF-8".format(field))


def _normalized_entry(entry: Mapping[str, Any]) -> Dict[str, Any]:
    if not isinstance(entry, Mapping):
        _fail("manifest_invalid", "manifest entry must be an object")
    path = _valid_path(entry.get("path"))
    kind = entry.get("type")
    if kind == "file":
        if set(entry) != set(_FILE_KEYS):
            _fail("manifest_invalid", "file entry {!r} has invalid fields".format(path))
        size = entry["size"]
        digest = entry["sha256"]
        executable = entry["exec"]
        if type(size) is not int or size < 0:
            _fail("manifest_invalid", "file entry {!r} has invalid size".format(path))
        if not isinstance(digest, str) or len(digest) != 64:
            _fail("manifest_invalid", "file entry {!r} has invalid sha256".format(path))
        if any(char not in "0123456789abcdef" for char in digest):
            _fail("manifest_invalid", "file entry {!r} has invalid sha256".format(path))
        if type(executable) is not bool:
            _fail("manifest_invalid", "file entry {!r} has invalid exec".format(path))
        return {"path": path, "type": "file", "size": size, "sha256": digest, "exec": executable}
    if kind == "symlink":
        if set(entry) != set(_SYMLINK_KEYS):
            _fail("manifest_invalid", "symlink entry {!r} has invalid fields".format(path))
        target = entry["target"]
        if not isinstance(target, str):
            _fail("manifest_invalid", "symlink entry {!r} has invalid target".format(path))
        _valid_text(target, "symlink target for {!r}".format(path))
        return {"path": path, "type": "symlink", "target": target}
    if kind == "dir":
        if set(entry) != set(_DIR_KEYS):
            _fail("manifest_invalid", "directory entry {!r} has invalid fields".format(path))
        return {"path": path, "type": "dir"}
    _fail("manifest_invalid", "entry {!r} has invalid type".format(path))


def _read_file(path: bytes, initial: os.stat_result) -> Tuple[int, str, bool]:
    flags = os.O_RDONLY
    flags |= getattr(os, "O_BINARY", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as exc:
        _unreadable("cannot read file {!r}: {}".format(path, exc))
    try:
        try:
            before = os.fstat(descriptor)
        except OSError as exc:
            _unreadable("cannot inspect file {!r}: {}".format(path, exc))
        if not stat.S_ISREG(before.st_mode):
            _unreadable("file entry changed while reading {!r}".format(path))
        if (initial.st_dev, initial.st_ino) != (before.st_dev, before.st_ino):
            _unreadable("entry changed while reading {!r}".format(path))
        digest = hashlib.sha256()
        try:
            with os.fdopen(descriptor, "rb") as stream:
                descriptor = -1
                while True:
                    chunk = stream.read(1024 * 1024)
                    if not chunk:
                        break
                    digest.update(chunk)
                after = os.fstat(stream.fileno())
                current = os.lstat(path)
        except OSError as exc:
            _unreadable("cannot read file {!r}: {}".format(path, exc))
        if (after.st_dev, after.st_ino) != (current.st_dev, current.st_ino):
            _unreadable("entry changed while reading {!r}".format(path))
        if before.st_size != after.st_size or (before.st_mode & 0o100) != (after.st_mode & 0o100):
            _unreadable("entry changed while reading {!r}".format(path))
        return after.st_size, digest.hexdigest(), bool(after.st_mode & 0o100)
    finally:
        if descriptor >= 0:
            try:
                os.close(descriptor)
            except OSError as exc:
                _unreadable("cannot close file {!r}: {}".format(path, exc))


def build_manifest(root: Any) -> List[Dict[str, Any]]:
    """Build entries for a directory tree without following symlinks."""
    root_path = os.fsencode(root)
    try:
        root_stat = os.lstat(root_path)
    except OSError as exc:
        _unreadable("cannot inspect manifest root: {}".format(exc))
    if not stat.S_ISDIR(root_stat.st_mode):
        _fail("manifest_unsupported_entry", "manifest root is not a directory")

    entries = []
    pending = [("", root_path)]
    while pending:
        relative_parent, absolute_parent = pending.pop()
        try:
            with os.scandir(absolute_parent) as scan:
                children = list(scan)
        except OSError as exc:
            _unreadable("cannot scan directory: {}".format(exc))
        for child in children:
            name = _decode_text(child.name, "path {!r}".format(child.path))
            relative = relative_parent + "/" + name if relative_parent else name
            try:
                info = child.stat(follow_symlinks=False)
            except OSError as exc:
                _unreadable("cannot inspect {!r}: {}".format(relative, exc))
            mode = info.st_mode
            if stat.S_ISDIR(mode):
                entries.append({"path": relative, "type": "dir"})
                pending.append((relative, child.path))
            elif stat.S_ISREG(mode):
                size, digest, executable = _read_file(child.path, info)
                entries.append(
                    {
                        "path": relative,
                        "type": "file",
                        "size": size,
                        "sha256": digest,
                        "exec": executable,
                    }
                )
            elif stat.S_ISLNK(mode):
                try:
                    raw_target = os.readlink(child.path)
                except OSError as exc:
                    _unreadable("cannot read symlink {!r}: {}".format(relative, exc))
                target = _decode_text(raw_target, "symlink target for {!r}".format(relative))
                entries.append({"path": relative, "type": "symlink", "target": target})
            else:
                _fail("manifest_unsupported_entry", "unsupported entry type at {!r}".format(relative))
    entries.sort(key=lambda item: item["path"].encode("utf-8"))
    return entries


def normalize_manifest(entries: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Validate entries and return them in canonical order with unique paths."""
    try:
        normalized = [_normalized_entry(entry) for entry in entries]
    except TypeError as exc:
        _fail("manifest_invalid", "manifest entries must be iterable: {}".format(exc))
    normalized.sort(key=lambda item: item["path"].encode("utf-8"))
    if any(normalized[index - 1]["path"] == normalized[index]["path"] for index in range(1, len(normalized))):
        _fail("manifest_invalid", "manifest paths must be unique")
    return normalized


def _encode_entries(entries: Sequence[Mapping[str, Any]]) -> bytes:
    chunks = []
    for entry in entries:
        try:
            line = json.dumps(entry, separators=(",", ":"), ensure_ascii=False)
            chunks.append(line.encode("utf-8") + b"\n")
        except (TypeError, UnicodeEncodeError, ValueError) as exc:
            _fail("manifest_invalid", "cannot encode manifest entry: {}".format(exc))
    return b"".join(chunks)


def canonical_bytes(entries: Sequence[Mapping[str, Any]]) -> bytes:
    """Return canonical newline-delimited JSON bytes for manifest entries."""
    return _encode_entries(normalize_manifest(entries))


def manifest_digest(entries: Sequence[Mapping[str, Any]]) -> str:
    """Return the lowercase SHA-256 digest of canonical manifest bytes."""
    return hashlib.sha256(canonical_bytes(entries)).hexdigest()


def _object_from_pairs(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key {!r}".format(key))
        result[key] = value
    return result


def parse_manifest(data: bytes) -> List[Dict[str, Any]]:
    """Parse and validate canonical manifest bytes, rejecting noncanonical encodings."""
    if not isinstance(data, bytes):
        _fail("manifest_invalid", "manifest bytes must be bytes")
    if not data:
        return []
    lines = data.splitlines(keepends=True)
    if any(not line.endswith(b"\n") for line in lines):
        _fail("manifest_invalid", "every manifest entry must end with LF")
    entries = []
    previous = None
    for line in lines:
        try:
            text = line[:-1].decode("utf-8")
            pairs = json.loads(text, object_pairs_hook=_object_from_pairs)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            _fail("manifest_invalid", "invalid manifest JSON: {}".format(exc))
        if not isinstance(pairs, dict):
            _fail("manifest_invalid", "manifest entry must be a JSON object")
        kind = pairs.get("type")
        keys = _FILE_KEYS if kind == "file" else _SYMLINK_KEYS if kind == "symlink" else _DIR_KEYS
        if tuple(pairs.keys()) != keys:
            _fail("manifest_invalid", "manifest entry has invalid key order or fields")
        try:
            entry = _normalized_entry(pairs)
        except EndpointManifestError as exc:
            _fail("manifest_invalid", exc.message)
        path_bytes = entry["path"].encode("utf-8")
        if previous is not None and path_bytes <= previous:
            _fail("manifest_invalid", "manifest paths must be sorted and unique")
        previous = path_bytes
        entries.append(entry)
    if _encode_entries(entries) != data:
        _fail("manifest_invalid", "manifest bytes are not canonical")
    return entries


def encode_manifest(entries: Sequence[Mapping[str, Any]]) -> bytes:
    """Encode entries as deterministic gzip-compressed canonical bytes."""
    output = io.BytesIO()
    with gzip.GzipFile(fileobj=output, mode="wb", mtime=0, filename="") as stream:
        stream.write(canonical_bytes(entries))
    return output.getvalue()


def decode_manifest(data: bytes) -> List[Dict[str, Any]]:
    """Decode gzip manifest data and validate its canonical contents."""
    if not isinstance(data, bytes):
        _fail("manifest_invalid", "compressed manifest must be bytes")
    try:
        decoded = gzip.decompress(data)
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        _fail("manifest_invalid", "invalid compressed manifest: {}".format(exc))
    return parse_manifest(decoded)
