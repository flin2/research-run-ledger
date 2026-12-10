# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Controller operations over canonical endpoint manifests."""

import hashlib
from typing import Any, Iterable, Mapping, Sequence, Tuple

from rrun.codes import LedgerError
from rrun.endpoint import manifest as endpoint_manifest


def _endpoint_call(function: Any, *args: Any) -> Any:
    try:
        return function(*args)
    except endpoint_manifest.EndpointManifestError as exc:
        raise LedgerError(exc.code, exc.message) from exc


def build_manifest(root: Any) -> list[dict[str, Any]]:
    """Build a manifest using the same Python 3.8 endpoint implementation."""
    return _endpoint_call(endpoint_manifest.build_manifest, root)


def canonical_bytes(entries: Sequence[Mapping[str, Any]]) -> bytes:
    """Return canonical manifest bytes after validating unique paths and fields."""
    return _endpoint_call(endpoint_manifest.canonical_bytes, entries)


def manifest_digest(entries: Sequence[Mapping[str, Any]]) -> str:
    """Return the digest of canonical bytes after validating the manifest."""
    return hashlib.sha256(canonical_bytes(entries)).hexdigest()


def compare(
    expected: Sequence[Mapping[str, Any]], actual: Sequence[Mapping[str, Any]]
) -> Tuple[list[str], list[str], list[str]]:
    """Return missing, extra and mismatched paths in sorted order."""
    expected_entries = _endpoint_call(endpoint_manifest.normalize_manifest, expected)
    actual_entries = _endpoint_call(endpoint_manifest.normalize_manifest, actual)
    expected_by_path = {entry["path"]: entry for entry in expected_entries}
    actual_by_path = {entry["path"]: entry for entry in actual_entries}
    missing = [path for path in expected_by_path if path not in actual_by_path]
    extra = [path for path in actual_by_path if path not in expected_by_path]
    mismatched = [
        path for path in expected_by_path if path in actual_by_path and expected_by_path[path] != actual_by_path[path]
    ]
    return missing, extra, mismatched


def compare_directory(expected: Sequence[Mapping[str, Any]], directory: Any) -> Tuple[list[str], list[str], list[str]]:
    """Compare a manifest with a directory tree on disk."""
    return compare(expected, build_manifest(directory))


def subset(manifest: Sequence[Mapping[str, Any]], selected: Iterable[str]) -> list[dict[str, Any]]:
    """Keep selected entries, their ancestor directories and descendants of selected directories."""
    entries = _endpoint_call(endpoint_manifest.normalize_manifest, manifest)
    by_path = {entry["path"]: entry for entry in entries}
    selected_paths = set()
    for path in selected:
        if path not in by_path:
            raise ValueError("selected path {!r} is not in the manifest".format(path))
        selected_paths.add(path)

    included = selected_paths.copy()
    for path in selected_paths:
        ancestor = path.rpartition("/")[0]
        while ancestor:
            entry = by_path.get(ancestor)
            if entry is not None and entry["type"] == "dir":
                included.add(ancestor)
            ancestor = ancestor.rpartition("/")[0]
        if by_path[path]["type"] == "dir":
            prefix = path + "/"
            included.update(candidate for candidate in by_path if candidate.startswith(prefix))
    return [entry for entry in entries if entry["path"] in included]
