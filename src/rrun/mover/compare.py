# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Compare HopCopy receipts with the ledger's sealed manifest."""

from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

from rrun.common.session import _identity_mismatch
from rrun.model.manifest import subset


@dataclass(frozen=True)
class ReceiptComparison:
    """Sorted missing and extra paths and the differing fields for each path."""

    missing: list[str]
    extra: list[str]
    differing: dict[str, list[str]]

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.differing)


def _selected(manifest: Sequence[Mapping[str, Any]], selection: Iterable[str] | None) -> list[dict[str, Any]]:
    # subset validates entries and also expands selected directories and ancestors.
    if selection is None:
        selection = [entry["path"] for entry in manifest]
    return subset(manifest, selection)


def files_from(manifest: Sequence[Mapping[str, Any]], selection: Iterable[str] | None = None) -> list[str]:
    """Return selected files, symlinks and empty directories in canonical order."""
    entries = _selected(manifest, selection)
    paths = {entry["path"] for entry in entries}
    parents = {path.rpartition("/")[0] for path in paths}
    return [entry["path"] for entry in entries if entry["type"] != "dir" or entry["path"] not in parents]


def expected_entries(
    manifest: Sequence[Mapping[str, Any]], selection: Iterable[str] | None = None
) -> list[dict[str, Any]]:
    """Return receipt-shaped selected entries, ancestor directories and root."""
    entries = _selected(manifest, selection)
    by_path = {entry["path"]: entry for entry in entries}
    for path in by_path:
        ancestor = path.rpartition("/")[0]
        while ancestor:
            if ancestor not in by_path or by_path[ancestor]["type"] != "dir":
                raise ValueError("manifest has no directory ancestor {!r}".format(ancestor))
            ancestor = ancestor.rpartition("/")[0]
    expected = [{"path": ".", "type": "directory"}]
    for entry in entries:
        converted = dict(entry)
        if converted["type"] == "dir":
            converted["type"] = "directory"
        expected.append(converted)
    return expected


def compare_receipt(
    manifest: Sequence[Mapping[str, Any]], files: Sequence[Mapping[str, Any]], *, selection: Iterable[str] | None = None
) -> ReceiptComparison:
    """Compare every receipt path and meaningful field; never follow links."""
    expected = {entry["path"]: entry for entry in expected_entries(manifest, selection)}
    actual: dict[str, Mapping[str, Any]] = {}
    duplicates = set()
    for entry in files:
        if not isinstance(entry, Mapping) or not isinstance(entry.get("path"), str):
            raise ValueError("receipt entry must have a string path")
        path = entry["path"]
        if path in actual:
            duplicates.add(path)
        actual[path] = entry
    missing = sorted(expected.keys() - actual.keys())
    extra = sorted(actual.keys() - expected.keys())
    differing = {path: ["duplicate"] for path in sorted(duplicates)}
    for path in sorted(expected.keys() & actual.keys()):
        want, got = expected[path], actual[path]
        fields = differing.setdefault(path, [])
        if got.get("type") != want["type"]:
            fields.append("type")
        elif want["type"] == "file":
            for field in ("size", "sha256"):
                if type(got.get(field)) is not type(want[field]) or got.get(field) != want[field]:
                    fields.append(field)
            mode = got.get("mode")
            if type(mode) is not int or mode < 0 or bool(mode & 0o100) != want["exec"]:
                fields.append("exec")
        elif want["type"] == "symlink" and got.get("target") != want["target"]:
            fields.append("target")
        if not fields:
            del differing[path]
    return ReceiptComparison(missing, extra, differing)


def compare_identity(
    receipt: Mapping[str, Any], *, account: str, host_patterns: Sequence[str], end: str = "destination"
) -> Any:
    """Return the session identity error, or None, for the selected receipt end."""
    if end not in ("source", "destination"):
        raise ValueError("end must be source or destination")
    observed = receipt.get(end)
    if not isinstance(observed, Mapping):
        observed = {}
    return _identity_mismatch(
        account, list(host_patterns), {"user": observed.get("account"), "host": observed.get("host")}
    )
