# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Sealing standalone site trees and checking their manifest."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import time

import pytest

from rrun.endpoint import manifest, seal
from rrun.model import manifest as controller


def tree(tmp_path, patterns):
    for name in ("state", "output", "logs", "scratch"):
        (tmp_path / name).mkdir()
    (tmp_path / "launch.json").write_text(json.dumps({"expect": patterns}))
    (tmp_path / "output" / "fits").mkdir()
    (tmp_path / "output" / "fits" / "a.csv").write_text("a")
    (tmp_path / "output" / "fits" / "b.csv").write_text("b")
    (tmp_path / "output" / "empty").mkdir()
    (tmp_path / "output" / "exec").write_text("hi")
    (tmp_path / "output" / "exec").chmod(0o755)
    (tmp_path / "output" / "link").symlink_to("fits/a.csv")
    (tmp_path / "scratch" / "secret").write_text("secret")
    return tmp_path


def test_expectations_and_canonical_manifest(tmp_path):
    root = tree(tmp_path, ["output/**/*.csv", "output/*.csv"])
    receipt = seal.seal(root)
    entries = manifest.decode_manifest((root / "state" / receipt["manifest_file"]).read_bytes())
    assert receipt["expectations"] == "unmet"
    assert receipt["unmet_patterns"] == ["output/*.csv"]
    assert manifest.canonical_bytes(entries) == controller.canonical_bytes(entries)
    assert receipt["digest"] == controller.manifest_digest(entries)
    assert not any(e["path"].startswith(("state/", "scratch/")) for e in entries)
    assert manifest.canonical_bytes(entries) == controller.canonical_bytes(
        [e for e in controller.build_manifest(root) if e["path"] in {x["path"] for x in entries}]
    )


def test_tree_changed_refuses_receipt(tmp_path, monkeypatch):
    root = tree(tmp_path, [])
    original = seal._entries

    def writing(root):
        result = original(root)
        (root / "output" / "new").write_text("late")
        return result

    monkeypatch.setattr(seal, "_entries", writing)
    with pytest.raises(seal.SealError) as error:
        seal.seal(root)
    assert error.value.code == "seal_tree_changed"
    assert not list((root / "state").glob("seal.*.json"))


def test_copied_seal_under_python38(tmp_path, python38):
    root = tree(tmp_path, ["output/**/*.csv"])
    for module in (seal, manifest):
        shutil.copyfile(module.__file__, root / Path(module.__file__).name)
    proc = subprocess.run([python38, str(root / "seal.py"), str(root)], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    receipt = json.loads((root / "state" / "seal.1.json").read_text())
    entries = manifest.decode_manifest((root / "state" / receipt["manifest_file"]).read_bytes())
    assert receipt["digest"] == controller.manifest_digest(entries)
    assert (root / "state" / receipt["manifest_file"]).read_bytes() == manifest.encode_manifest(entries)
    assert receipt["expectations"] == "met"


def test_modified_file_refused(tmp_path, monkeypatch):
    root = tree(tmp_path, [])
    original = seal._entries

    def writing(root):
        result = original(root)
        os.utime(root / "output" / "exec", ns=(time.time_ns(), time.time_ns()))
        return result

    monkeypatch.setattr(seal, "_entries", writing)
    with pytest.raises(seal.SealError):
        seal.seal(root)


def test_append_during_hash_refused(tmp_path, monkeypatch):
    root = tree(tmp_path, [])
    original = manifest.build_manifest

    def write_during_hash(path):
        result = original(path)
        if Path(path).name == "output":
            with (root / "output" / "exec").open("a") as stream:
                stream.write("later")
        return result

    monkeypatch.setattr(manifest, "build_manifest", write_during_hash)
    with pytest.raises(seal.SealError) as error:
        seal.seal(root)
    assert error.value.code == "seal_tree_changed"
    assert not list((root / "state").glob("seal.*.json"))


def test_future_timestamps_seal(tmp_path):
    root = tree(tmp_path, [])
    future = time.time() + 3600
    for directory in (root / "output", root / "logs"):
        for path in [directory, *directory.rglob("*")]:
            os.utime(path, (future, future), follow_symlinks=False)
    receipt = seal.seal(root)
    assert receipt["expectations"] == "none"
    assert (root / "state" / "seal.1.json").is_file()
