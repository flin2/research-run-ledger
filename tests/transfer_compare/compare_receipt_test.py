# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Receipt comparison and real local stand-in acceptance."""

import copy
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from rrun.model.manifest import build_manifest
from rrun.mover.compare import compare_identity, compare_receipt, expected_entries, files_from


@pytest.fixture
def tree(tmp_path):
    root = tmp_path / "source"
    (root / "bin" / "nested").mkdir(parents=True)
    (root / "empty" / "deep").mkdir(parents=True)
    (root / "bin" / "nested" / "run").write_bytes(b"abc")
    (root / "bin" / "nested" / "run").chmod(0o751)
    (root / "plain").write_text("hello")
    (root / "link").symlink_to("bin/nested/run")
    return root


@pytest.fixture
def manifest(tree):
    return build_manifest(tree)


def receipt_entries(manifest, selection=None):
    entries = copy.deepcopy(expected_entries(manifest, selection))
    for entry in entries:
        if entry["type"] == "file":
            entry["mode"] = 0o755 if entry.pop("exec") else 0o644
        if entry["type"] == "directory":
            entry["mode"] = 0o755
    return entries


def test_full_selection(manifest):
    assert files_from(manifest) == ["bin/nested/run", "empty/deep", "link", "plain"]
    assert [e["path"] for e in expected_entries(manifest)] == [
        ".",
        "bin",
        "bin/nested",
        "bin/nested/run",
        "empty",
        "empty/deep",
        "link",
        "plain",
    ]
    assert compare_receipt(manifest, receipt_entries(manifest)).ok


def test_file_selection(manifest):
    selection = ["bin/nested/run"]
    assert files_from(manifest, selection) == selection
    assert [e["path"] for e in expected_entries(manifest, selection)] == [".", "bin", "bin/nested", *selection]
    assert compare_receipt(manifest, receipt_entries(manifest, selection), selection=selection).ok


def test_directory_selection_and_empty_selection(manifest):
    assert files_from(manifest, ["empty"]) == ["empty/deep"]
    assert [e["path"] for e in expected_entries(manifest, ["empty"])] == [".", "empty", "empty/deep"]
    assert files_from(manifest, []) == []
    assert expected_entries(manifest, []) == [{"path": ".", "type": "directory"}]
    with pytest.raises(ValueError):
        files_from(manifest, ["absent"])


@pytest.mark.parametrize(
    "change,path,field",
    [
        ("hash", "bin/nested/run", "sha256"),
        ("size", "bin/nested/run", "size"),
        ("type", "bin/nested/run", "type"),
        ("target", "link", "target"),
        ("execute", "bin/nested/run", "exec"),
        ("mode_missing", "plain", "exec"),
        ("duplicate", "plain", "duplicate"),
    ],
)
def test_differences(manifest, change, path, field):
    entries = receipt_entries(manifest)
    entry = next(e for e in entries if e["path"] == path)
    if change == "hash":
        entry["sha256"] = "0" * 64
    elif change == "size":
        entry["size"] += 1
    elif change == "type":
        entry["type"] = "directory"
    elif change == "target":
        entry["target"] = "other"
    elif change == "execute":
        entry["mode"] &= ~0o100
    elif change == "mode_missing":
        del entry["mode"]
    else:
        entries.append(dict(entry))
    result = compare_receipt(manifest, entries)
    assert not result.ok
    assert field in result.differing[path]


def test_missing_extra_and_read_only(manifest):
    entries = receipt_entries(manifest)
    for entry in entries:
        if "mode" in entry:
            entry["mode"] &= ~0o222
    assert compare_receipt(manifest, entries).ok
    entries = [e for e in entries if e["path"] != "link"]
    entries.append({"path": "extra", "type": "directory", "mode": 0o555})
    result = compare_receipt(manifest, entries)
    assert result.missing == ["link"]
    assert result.extra == ["extra"]
    assert not result.ok


def test_identity():
    receipt = {
        "destination": {"account": "example", "host": "NODE1.example"},
        "source": {"account": "source", "host": "node2.example"},
    }
    assert compare_identity(receipt, account="example", host_patterns=["node*.example"]) is None
    assert compare_identity(receipt, account="source", host_patterns=["node*.example"], end="source") is None
    assert "example" in str(compare_identity(receipt, account="other", host_patterns=["node*"]))
    assert "NODE1.example" in str(compare_identity(receipt, account="example", host_patterns=["other*"]))
    assert compare_identity({}, account="example", host_patterns=["*"]) is not None
    with pytest.raises(ValueError):
        compare_identity(receipt, account="example", host_patterns=["*"], end="other")


@pytest.mark.parametrize("selected", [False, True])
def test_local_read_only_receipt(tree, manifest, tmp_path, selected):
    command = Path(__file__).resolve().parents[1] / "standins" / "hopcopy" / "hopcopy"
    env = {key: value for key, value in os.environ.items() if not key.startswith("RRUN_HOPCOPY_")}
    env.update(RRUN_HOPCOPY_MODE="local", RRUN_HOPCOPY_STATE_DIR=str(tmp_path / "state"))
    selection = ["bin/nested/run", "empty", "link"] if selected else None
    args = []
    if selected:
        listing = tmp_path / "files-from"
        listing.write_text("\n".join(files_from(manifest, selection)) + "\n")
        args = ["--files-from", str(listing)]

    def invoke(*args):
        completed = subprocess.run(
            [sys.executable, str(command), *map(str, args)], env=env, capture_output=True, text=True, check=True
        )
        return json.loads(completed.stdout)["result"]

    result = invoke(
        "copy",
        tree,
        tmp_path / "destination",
        "--run",
        "run-1",
        "--project",
        "test",
        "--request-id",
        "request-1",
        "--json",
        "--read-only",
        *args,
    )
    receipt = invoke("receipt", result["attempt"], "--files", "--json")
    assert receipt["receipt"]["read_only"]
    assert compare_receipt(manifest, receipt["files"], selection=selection).ok
