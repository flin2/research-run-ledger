# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for the frozen endpoint manifest and controller comparisons."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from rrun import codes
from rrun.endpoint import manifest as endpoint_manifest
from rrun.model import manifest as model_manifest
from support.endpoint38 import run_endpoint_python


def _sample_tree(root: Path) -> None:
    (root / "empty").mkdir()
    (root / "nested").mkdir()
    (root / "nested" / "café").write_bytes("café".encode("utf-8"))
    (root / "script").write_bytes(b"#!/bin/sh\nexit 0\n")
    (root / "link").symlink_to("nested/café")
    (root / "script").chmod(0o700)


def test_tree_digest_is_stable_and_python38_bytes_match(tmp_path, python38):
    tree = tmp_path / "tree"
    tree.mkdir()
    _sample_tree(tree)
    first = model_manifest.build_manifest(tree)
    second = model_manifest.build_manifest(tree)
    assert model_manifest.manifest_digest(first) == model_manifest.manifest_digest(second)
    assert hashlib.sha256(model_manifest.canonical_bytes(first)).hexdigest() == model_manifest.manifest_digest(first)
    assert next(item for item in first if item["path"] == "empty") == {
        "path": "empty",
        "type": "dir",
    }

    code = (
        "import sys\n"
        "from rrun.endpoint.manifest import build_manifest, canonical_bytes\n"
        "sys.stdout.buffer.write(canonical_bytes(build_manifest(sys.argv[1])))\n"
    )
    result = run_endpoint_python(python38, code=code, args=(str(tree),))
    assert result.returncode == 0, result.stderr
    assert result.stdout.encode("utf-8") == model_manifest.canonical_bytes(first)


@pytest.mark.parametrize("interpreter", ["controller", "python38"])
@pytest.mark.parametrize("operation", ["build", "parse"])
def test_manifest_utf8_paths_in_c_locale(tmp_path, request, interpreter, operation):
    tree = tmp_path / "tree"
    tree.mkdir()
    _sample_tree(tree)
    canonical = model_manifest.canonical_bytes(model_manifest.build_manifest(tree))
    manifest_file = tmp_path / "manifest"
    manifest_file.write_bytes(canonical)
    code = (
        "import sys\n"
        "from pathlib import Path\n"
        "from rrun.endpoint.manifest import build_manifest, canonical_bytes, parse_manifest\n"
        "if sys.argv[1] == 'build':\n"
        "    entries = build_manifest(sys.argv[2])\n"
        "else:\n"
        "    entries = parse_manifest(Path(sys.argv[3]).read_bytes())\n"
        "print(canonical_bytes(entries).hex())\n"
    )
    args = (operation, str(tree), str(manifest_file))
    env = {"LC_ALL": "C", "PYTHONUTF8": "0", "PYTHONCOERCECLOCALE": "0"}
    if interpreter == "python38":
        result = run_endpoint_python(request.getfixturevalue("python38"), code=code, args=args, env=env)
    else:
        result = subprocess.run(
            [sys.executable, "-c", code, *args],
            env={**os.environ, **env},
            capture_output=True,
            text=True,
            check=False,
        )
    assert result.returncode == 0, result.stderr
    assert bytes.fromhex(result.stdout) == canonical


def test_digest_tracks_owner_execute_and_symlink_target_only(tmp_path):
    tree = tmp_path / "tree"
    tree.mkdir()
    file_path = tree / "file"
    file_path.write_bytes(b"same bytes")
    link = tree / "link"
    link.symlink_to("file")

    file_path.chmod(0o600)
    original = model_manifest.manifest_digest(model_manifest.build_manifest(tree))
    file_path.chmod(0o700)
    executable = model_manifest.manifest_digest(model_manifest.build_manifest(tree))
    assert executable != original

    file_path.chmod(0o600)
    baseline = model_manifest.manifest_digest(model_manifest.build_manifest(tree))
    file_path.chmod(0o644)
    assert model_manifest.manifest_digest(model_manifest.build_manifest(tree)) == baseline
    file_path.chmod(0o400)
    assert model_manifest.manifest_digest(model_manifest.build_manifest(tree)) == baseline
    old_mtime = file_path.stat().st_mtime
    os.utime(file_path, (old_mtime + 1000, old_mtime + 1000))
    assert model_manifest.manifest_digest(model_manifest.build_manifest(tree)) == baseline

    link.unlink()
    link.symlink_to("elsewhere")
    assert model_manifest.manifest_digest(model_manifest.build_manifest(tree)) != baseline


def test_manifest_refuses_fifo_and_non_utf8_names(tmp_path):
    tree = tmp_path / "tree"
    tree.mkdir()
    fifo = tree / "pipe"
    os.mkfifo(fifo)
    with pytest.raises(codes.LedgerError) as error:
        model_manifest.build_manifest(tree)
    assert error.value.code == "manifest_unsupported_entry"
    fifo.unlink()

    raw_name = os.fsencode(tree) + b"/bad-\xff"
    try:
        descriptor = os.open(raw_name, os.O_WRONLY | os.O_CREAT, 0o600)
    except OSError as exc:
        pytest.skip("filesystem refuses non-UTF-8 names (for example, macOS APFS): {}".format(exc))
    else:
        os.close(descriptor)
    with pytest.raises(codes.LedgerError) as error:
        model_manifest.build_manifest(tree)
    assert error.value.code == "manifest_unsupported_entry"


def test_unreadable_file_is_a_retryable_refusal(tmp_path):
    if os.geteuid() == 0:
        pytest.skip("root can read files without read permission")
    tree = tmp_path / "tree"
    tree.mkdir()
    file_path = tree / "unreadable"
    file_path.write_text("content", encoding="utf-8")
    old_mode = file_path.stat().st_mode & 0o777
    file_path.chmod(0)
    try:
        with pytest.raises(codes.LedgerError) as error:
            model_manifest.build_manifest(tree)
        assert error.value.code == "manifest_unreadable"
        record = codes.lookup("manifest_unreadable")
        assert record.exit_class == codes.REFUSED
        assert record.retry is True
        assert record.fix == ""
    finally:
        file_path.chmod(old_mode)


def test_manifest_refuses_file_replaced_during_hashing(tmp_path, monkeypatch):
    tree = tmp_path / "tree"
    tree.mkdir()
    file_path = tree / "file"
    file_path.write_bytes(b"old")
    replacement = tmp_path / "replacement"
    replacement.write_bytes(b"new")
    fdopen = os.fdopen

    def replace_after_open(*args, **kwargs):
        stream = fdopen(*args, **kwargs)
        replacement.replace(file_path)
        return stream

    monkeypatch.setattr(endpoint_manifest.os, "fdopen", replace_after_open)
    with pytest.raises(codes.LedgerError) as error:
        model_manifest.build_manifest(tree)
    assert error.value.code == "manifest_unreadable"


def test_gzip_round_trip_is_reproducible_and_parser_is_strict():
    entries = [
        {"path": "a", "type": "file", "size": 1, "sha256": "a" * 64, "exec": False},
        {"path": "z", "type": "dir"},
    ]
    canonical = endpoint_manifest.canonical_bytes(entries)
    compressed = endpoint_manifest.encode_manifest(entries)
    assert compressed == endpoint_manifest.encode_manifest(entries)
    assert endpoint_manifest.decode_manifest(compressed) == entries
    assert endpoint_manifest.parse_manifest(canonical) == entries

    first = json.dumps(entries[0], separators=(",", ":"), ensure_ascii=False).encode() + b"\n"
    last = json.dumps(entries[1], separators=(",", ":"), ensure_ascii=False).encode() + b"\n"
    invalid_inputs = [
        last + first,
        first + first,
        b'{"type":"file","path":"a","size":1,"sha256":"' + b"a" * 64 + b'","exec":false}\n',
    ]
    for data in invalid_inputs:
        with pytest.raises(endpoint_manifest.EndpointManifestError) as error:
            endpoint_manifest.parse_manifest(data)
        assert error.value.code == "manifest_invalid"


def test_manifest_comparison_and_directory_subset(tmp_path):
    expected_tree = tmp_path / "expected"
    expected_tree.mkdir()
    (expected_tree / "folder").mkdir()
    (expected_tree / "folder" / "keep").write_text("old", encoding="utf-8")
    (expected_tree / "gone").write_text("gone", encoding="utf-8")
    expected = model_manifest.build_manifest(expected_tree)
    actual_tree = tmp_path / "actual"
    actual_tree.mkdir()
    (actual_tree / "folder").mkdir()
    (actual_tree / "folder" / "keep").write_text("new", encoding="utf-8")
    (actual_tree / "extra").write_text("extra", encoding="utf-8")
    actual = model_manifest.build_manifest(actual_tree)
    assert model_manifest.compare(expected, actual) == (["gone"], ["extra"], ["folder/keep"])
    assert model_manifest.compare_directory(expected, actual_tree) == (
        ["gone"],
        ["extra"],
        ["folder/keep"],
    )

    selected = model_manifest.subset(expected, ["folder"])
    assert [item["path"] for item in selected] == ["folder", "folder/keep"]
    assert model_manifest.manifest_digest(selected) != model_manifest.manifest_digest(expected)
    with pytest.raises(ValueError, match="not-in-manifest"):
        model_manifest.subset(expected, ["not-in-manifest"])


def test_manifest_subset_of_file_includes_ancestors(tmp_path):
    expected_tree = tmp_path / "expected"
    staged_tree = tmp_path / "staged"
    for tree in (expected_tree, staged_tree):
        folder = tree / "output" / "model"
        folder.mkdir(parents=True)
        (folder / "fit.csv").write_bytes(b"fit")
    (expected_tree / "output" / "model" / "other.csv").write_bytes(b"other")

    expected = model_manifest.build_manifest(expected_tree)
    selected = model_manifest.subset(expected, ["output/model/fit.csv"])
    assert model_manifest.compare_directory(selected, staged_tree) == ([], [], [])

    (staged_tree / "output" / "model" / "other.csv").write_bytes(b"other")
    assert model_manifest.compare_directory(selected, staged_tree) == (
        [],
        ["output/model/other.csv"],
        [],
    )


def test_empty_manifest_has_empty_canonical_bytes(tmp_path):
    empty_tree = tmp_path / "empty-tree"
    empty_tree.mkdir()
    assert endpoint_manifest.canonical_bytes(model_manifest.build_manifest(empty_tree)) == b""
    assert endpoint_manifest.manifest_digest([]) == hashlib.sha256(b"").hexdigest()
