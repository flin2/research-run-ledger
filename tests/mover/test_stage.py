# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run-root claiming and snapshot publication tests."""

from concurrent.futures import ThreadPoolExecutor
import ctypes
import errno
import io
from pathlib import Path
import shutil
import tarfile
from threading import Barrier
from types import SimpleNamespace

import pytest

from rrun.endpoint import layout, manifest, stage
from rrun.endpoint.server import OpError


class Context:
    def __init__(self, stop=None):
        self.stop = stop

    def checkpoint(self, name):
        if name == self.stop:
            raise InterruptedError(name)


def arguments(tmp_path, token="1" * 32):
    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    (source / "f").write_text("payload")
    entries = manifest.build_manifest(source)
    return source, {
        "root": str(tmp_path / "root"),
        "store_id": "a" * 32,
        "project": "example",
        "snapshot": "a" * 12 + "-" + manifest.manifest_digest(entries)[:12],
        "token": token,
        "manifest": entries,
    }


def copy_stage(source, args):
    prepared = stage.stage_prepare(args, Context())
    if prepared["status"] == "staging":
        shutil.copytree(source, prepared["path"], dirs_exist_ok=True, symlinks=True)
    return prepared


def test_layout_and_claim(tmp_path):
    root = str(tmp_path / "root")
    assert layout.run_path(root, "example", "20261206T1200Z-abcdef") == str(
        tmp_path / "root/example/runs/20261206T1200Z-abcdef"
    )
    assert stage.claim_root({"root": root, "store_id": "a" * 32}, Context())["root"] == root
    assert stage.claim_root({"root": root, "store_id": "a" * 32}, Context())["root"] == root
    with pytest.raises(OpError, match="storage.root") as exc:
        stage.claim_root({"root": root, "store_id": "b" * 32}, Context())
    assert exc.value.code == "root_claimed"


def test_claim_race(tmp_path):
    root = str(tmp_path / "root")

    def claim(store_id):
        try:
            stage.claim_root({"root": root, "store_id": store_id * 32}, Context())
            return "won"
        except OpError as exc:
            return exc.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ["a", "b"]))
    assert sorted(results) == ["root_claimed", "won"]


def test_snapshot_name_must_match_manifest_before_root_creation(tmp_path):
    _source, args = arguments(tmp_path)
    args["snapshot"] = "a" * 12 + "-" + "0" * 12
    with pytest.raises(OpError) as exc:
        stage.stage_prepare(args, Context())
    assert exc.value.code == "snapshot_mismatch"
    assert not Path(args["root"]).exists()


@pytest.mark.parametrize("checkpoint", ["ep.stage.copied", "ep.stage.published"])
def test_checkpoint_resume(tmp_path, checkpoint):
    source, args = arguments(tmp_path)
    copy_stage(source, args)
    with pytest.raises(InterruptedError):
        stage.stage_publish(args, Context(checkpoint))
    result = stage.stage_publish(args, Context())
    assert result["status"] in ("published", "reused")
    assert manifest.build_manifest(result["path"]) == args["manifest"]


def test_damaged_and_corrupt_staging(tmp_path):
    source, args = arguments(tmp_path)
    prepared = copy_stage(source, args)
    Path(prepared["path"], "f").write_text("wrong")
    with pytest.raises(OpError) as exc:
        stage.stage_publish(args, Context())
    assert exc.value.code == "snapshot_mismatch"
    final = Path(layout.snapshot_path(args["root"], args["project"], args["snapshot"]))
    assert not final.exists()
    Path(prepared["path"], "f").write_text("payload")
    stage.stage_publish(args, Context())
    (final / "f").chmod(0o600)
    (final / "f").write_text("bad")
    with pytest.raises(OpError) as exc:
        stage.stage_prepare(args, Context())
    assert exc.value.code == "snapshot_damaged"
    assert (final / "f").read_text() == "bad"


def test_concurrent_publish(tmp_path):
    source, first = arguments(tmp_path)
    second = dict(first, token="2" * 32)
    copy_stage(source, first)
    copy_stage(source, second)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda args: stage.stage_publish(args, Context()), [first, second]))
    assert sorted(row["status"] for row in results) == ["published", "reused"]
    assert manifest.build_manifest(results[0]["path"]) == first["manifest"]


def test_fallback_concurrent_publish(tmp_path, monkeypatch):
    source, first = arguments(tmp_path)
    second = dict(first, token="2" * 32)
    copy_stage(source, first)
    copy_stage(source, second)
    monkeypatch.setattr(stage.ctypes, "CDLL", lambda *args, **kwargs: SimpleNamespace())
    barrier = Barrier(2)

    class RacingContext:
        def checkpoint(self, name):
            if name == "ep.stage.copied":
                barrier.wait(timeout=10)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda args: stage.stage_publish(args, RacingContext()), [first, second]))
    assert sorted(result["status"] for result in results) == ["published", "reused"]
    assert manifest.build_manifest(results[0]["path"]) == first["manifest"]


def test_fallback_refuses_existing_empty_directory(tmp_path, monkeypatch):
    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    target.mkdir()
    monkeypatch.setattr(stage.ctypes, "CDLL", lambda *args, **kwargs: SimpleNamespace())
    with pytest.raises(FileExistsError):
        stage._rename_no_replace(str(source), str(target))
    assert source.is_dir()
    assert target.is_dir()


@pytest.mark.parametrize("occupied", [False, True])
def test_fallback_race_replaces_only_empty_destination(tmp_path, monkeypatch, occupied):
    source = tmp_path / "source"
    target = tmp_path / "target"
    source.mkdir()
    (source / "new").write_text("new")
    old_rename = stage.os.rename
    monkeypatch.setattr(stage.ctypes, "CDLL", lambda *args, **kwargs: SimpleNamespace())

    def create_competitor(src, dst):
        target.mkdir()
        if occupied:
            (target / "keep").write_text("existing")
        return old_rename(src, dst)

    monkeypatch.setattr(stage.os, "rename", create_competitor)
    if occupied:
        with pytest.raises(OSError) as exc:
            stage._rename_no_replace(str(source), str(target))
        assert exc.value.errno in (errno.EEXIST, errno.ENOTEMPTY)
        assert (target / "keep").read_text() == "existing"
        assert (source / "new").read_text() == "new"
    else:
        stage._rename_no_replace(str(source), str(target))
        assert (target / "new").read_text() == "new"
        assert not source.exists()


def test_no_follow_during_stage_cleanup(tmp_path):
    source, args = arguments(tmp_path)
    prepared = copy_stage(source, args)
    outsider = tmp_path / "outside"
    outsider.mkdir()
    (outsider / "keep").write_text("safe")
    stage_dir = Path(prepared["path"]).parent / (".staging-" + args["token"])
    (stage_dir / "link").symlink_to(outsider, target_is_directory=True)
    stage.stage_publish(args, Context())
    assert (outsider / "keep").read_text() == "safe"


def test_tombstone_resume(tmp_path):
    source, args = arguments(tmp_path)
    copy_stage(source, args)
    result = stage.stage_publish(args, Context())
    with pytest.raises(InterruptedError):
        stage.snapshot_remove(args, Context("ep.tombstoned"))
    assert not Path(result["path"]).exists()
    assert stage.snapshot_remove(args, Context())["status"] == "removed"


def test_tombstone_resume_preserves_new_snapshot(tmp_path):
    source, args = arguments(tmp_path)
    copy_stage(source, args)
    result = stage.stage_publish(args, Context())
    with pytest.raises(InterruptedError):
        stage.snapshot_remove(args, Context("ep.tombstoned"))
    copy_stage(source, args)
    assert stage.stage_publish(args, Context())["status"] == "published"
    outcome = stage.snapshot_remove(args, Context())
    assert outcome["status"] == "removed"
    assert outcome["replacement_present"] is True
    assert manifest.build_manifest(result["path"]) == args["manifest"]


def test_interrupted_prepare_with_owner_but_no_tree(tmp_path):
    source, args = arguments(tmp_path)
    prepared = stage.stage_prepare(args, Context())
    Path(prepared["path"]).rmdir()
    repeated = stage.stage_prepare(args, Context())
    assert Path(repeated["path"]).is_dir()
    shutil.copytree(source, repeated["path"], dirs_exist_ok=True)
    assert stage.stage_publish(args, Context())["status"] == "published"


def test_writable_published_tree_is_damaged(tmp_path):
    source, args = arguments(tmp_path)
    copy_stage(source, args)
    result = stage.stage_publish(args, Context())
    Path(result["path"]).chmod(0o755)
    with pytest.raises(OpError) as exc:
        stage.stage_prepare(args, Context())
    assert exc.value.code == "snapshot_damaged"


def test_published_directories_files_and_executable_are_read_only(tmp_path):
    source, args = arguments(tmp_path)
    nested = source / "nested"
    nested.mkdir()
    script = nested / "script"
    script.write_text("#!/bin/sh\n")
    script.chmod(0o755)
    (source / "link").symlink_to("nested/script")
    args["manifest"] = manifest.build_manifest(source)
    args["snapshot"] = "a" * 12 + "-" + manifest.manifest_digest(args["manifest"])[:12]
    copy_stage(source, args)
    result = stage.stage_publish(args, Context())
    final = Path(result["path"])
    assert manifest.build_manifest(final) == args["manifest"]
    for path in (final, final / "nested", final / "nested/script", final / "f"):
        assert path.stat().st_mode & 0o222 == 0
    assert (final / "nested/script").stat().st_mode & 0o100
    assert (final / "link").readlink() == Path("nested/script")


def test_other_staging_and_unowned_symlink_are_preserved(tmp_path):
    source, args = arguments(tmp_path)
    snapshots = Path(layout.snapshots_path(args["root"], args["project"]))
    snapshots.mkdir(parents=True)
    other = snapshots / (".staging-" + "2" * 32)
    other.mkdir()
    (other / "keep").write_text("other owner")
    link = snapshots / (".staging-" + args["token"])
    link.symlink_to(other, target_is_directory=True)
    with pytest.raises(OpError) as exc:
        stage.stage_prepare(args, Context())
    assert exc.value.code == "staging_invalid"
    assert link.is_symlink()
    assert (other / "keep").read_text() == "other owner"
    link.unlink()
    copy_stage(source, args)
    stage.stage_publish(args, Context())
    assert (other / "keep").read_text() == "other owner"


@pytest.mark.parametrize(
    "name,link,kind",
    [
        ("../escape", "", "file"),
        ("/escape", "", "file"),
        ("link", "../escape", "link"),
        ("device", "", "device"),
        ("duplicate", "", "duplicate"),
    ],
)
def test_unsafe_stream_is_refused(tmp_path, name, link, kind):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w") as tar:
        entry = tarfile.TarInfo(name)
        if kind == "link":
            entry.type, entry.linkname = tarfile.SYMTYPE, link
        elif kind == "device":
            entry.type = tarfile.CHRTYPE
        tar.addfile(entry)
        if kind == "duplicate":
            tar.addfile(entry)
    data.seek(0)
    with pytest.raises(OpError) as exc:
        stage.unpack_stream(data, str(tmp_path))
    assert exc.value.code == "archive_invalid"


@pytest.mark.parametrize("code", [errno.EINVAL, errno.ENOSYS])
def test_filesystem_without_noreplace_falls_back(tmp_path, monkeypatch, code):
    source = tmp_path / "source"
    (source / "inner").mkdir(parents=True)
    target = tmp_path / "target"

    def refused(*args):
        ctypes.set_errno(code)
        return -1

    libc = SimpleNamespace(renameat2=refused, renamex_np=refused)
    monkeypatch.setattr(stage.ctypes, "CDLL", lambda *args, **kwargs: libc)
    monkeypatch.setattr(stage.ctypes, "get_errno", lambda: code)
    stage._rename_no_replace(str(source), str(target))
    assert (target / "inner").is_dir() and not source.exists()
    occupied = tmp_path / "occupied"
    (occupied / "kept").mkdir(parents=True)
    other = tmp_path / "other"
    other.mkdir()
    with pytest.raises(FileExistsError):
        stage._rename_no_replace(str(other), str(occupied))
    assert (occupied / "kept").is_dir()
