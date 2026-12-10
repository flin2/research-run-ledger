# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Snapshot identity, layout and refusal tests."""

import io
import os
import subprocess
import tarfile

import pytest

from rrun.codes import LedgerError
from rrun.mover.snapshot import _safe_extract, build_snapshot


def git(repo, *args):
    return (
        subprocess.run(["git", "-C", str(repo), *args], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        .stdout.decode()
        .strip()
    )


def repo(path, object_format="sha1", project=True):
    path.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", "--object-format=" + object_format, str(path)], check=True)
    git(path, "config", "user.email", "a@example.invalid")
    git(path, "config", "user.name", "Example")
    if project:
        (path / "rrun-project.toml").write_text('schema = 1\n[project]\nkey = "proj"\nid = "' + "a" * 32 + '"\n')
    (path / "file").write_text("one")
    git(path, "add", ".")
    git(path, "commit", "-qm", "initial")
    return path


def snap(repo_path, dest, with_paths=()):
    dest.mkdir()
    return build_snapshot(repo_path, with_paths, dest)


@pytest.mark.parametrize("fmt", ["sha1", "sha256"])
def test_identity_layout_and_changes(tmp_path, fmt):
    if (
        fmt == "sha256"
        and subprocess.run(
            ["git", "init", "--object-format=sha256", str(tmp_path / "probe")],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode
    ):
        pytest.skip("Git lacks SHA-256")
    anchor = repo(tmp_path / "first", fmt)
    lib = repo(tmp_path / "group" / "lib", fmt, False)
    first = snap(anchor, tmp_path / "out1", ["../group/lib"])
    assert first.anchor_layout == "proj"
    assert first.repositories == (
        ("proj", git(anchor, "rev-parse", "HEAD")),
        ("group/lib", git(lib, "rev-parse", "HEAD")),
    )
    assert (first.root / "group/lib/file").read_text() == "one"
    assert first.file_count == len(first.manifest)
    work = tmp_path / "work"
    git(anchor, "worktree", "add", "--detach", str(work))
    assert snap(work, tmp_path / "out2", ["../group/lib"]).digest == first.digest
    clone = tmp_path / "another"
    subprocess.run(["git", "clone", "-q", str(anchor), str(clone)], check=True)
    assert snap(clone, tmp_path / "out3", ["../group/lib"]).digest == first.digest
    (anchor / "untracked").write_text("ignored")
    assert snap(anchor, tmp_path / "out4", ["../group/lib"]).digest == first.digest
    (anchor / "file").write_text("dirty")
    with pytest.raises(LedgerError, match="file") as exc:
        snap(anchor, tmp_path / "dirty")
    assert exc.value.code == "repository_unclean"
    (anchor / "file").write_text("one")
    os.chmod(anchor / "file", 0o755)
    git(anchor, "add", "file")
    git(anchor, "commit", "-qm", "executable")
    executable = snap(anchor, tmp_path / "out5")
    assert executable.digest != snap(work, tmp_path / "out6").digest
    (anchor / "link").symlink_to("file")
    git(anchor, "add", "link")
    git(anchor, "commit", "-qm", "link")
    linked = snap(anchor, tmp_path / "out7")
    (anchor / "link").unlink()
    (anchor / "link").symlink_to("missing")
    git(anchor, "add", "link")
    git(anchor, "commit", "-qm", "retarget")
    assert snap(anchor, tmp_path / "out8").digest != linked.digest


def test_bad_repositories_and_paths(tmp_path):
    anchor = repo(tmp_path / "anchor")
    lib = repo(tmp_path / "lib", project=False)
    repo(tmp_path / "group" / "nested", project=False)
    for index, paths in enumerate(
        [["../../escape"], ["."], ["../lib", "../lib"], ["../proj"], ["../group", "../group/nested"]]
    ):
        with pytest.raises(LedgerError) as exc:
            snap(anchor, tmp_path / ("bad" + str(index)), paths)
        assert exc.value.code in ("with_path_invalid", "repository_not_found")
    with pytest.raises(LedgerError) as exc:
        snap(anchor, tmp_path / "missing", ["../missing"])
    assert exc.value.code == "repository_not_found"
    git(anchor, "update-index", "--add", "--cacheinfo", "160000," + git(lib, "rev-parse", "HEAD") + ",sub")
    git(anchor, "commit", "-qm", "submodule")
    with pytest.raises(LedgerError) as exc:
        snap(anchor, tmp_path / "submodule")
    assert exc.value.code == "submodule_unsupported"


@pytest.mark.parametrize(
    "name,kind,link",
    [
        ("../escape", "file", ""),
        ("/absolute", "file", ""),
        ("link", "link", "../../escape"),
        ("dev", "device", ""),
        ("dup", "duplicate", ""),
    ],
)
def test_unsafe_tar(tmp_path, name, kind, link):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w") as tar:
        info = tarfile.TarInfo(name)
        if kind == "link":
            info.type, info.linkname = tarfile.SYMTYPE, link
        if kind == "device":
            info.type = tarfile.CHRTYPE
        tar.addfile(info)
        if kind == "duplicate":
            tar.addfile(info)
    data.seek(0)
    target = tmp_path / "tree" / "repo"
    target.mkdir(parents=True)
    with pytest.raises(LedgerError) as exc:
        _safe_extract(data, target, target.parent)
    assert exc.value.code == "snapshot_unsafe_entry"


def test_staged_changes_and_refresh_leave_index_untouched(tmp_path):
    anchor = repo(tmp_path / "anchor")
    index = anchor / ".git" / "index"
    before = index.read_bytes(), index.stat().st_mtime_ns
    os.utime(anchor / "file", (1000000000, 1000000000))
    snap(anchor, tmp_path / "clean")
    assert (index.read_bytes(), index.stat().st_mtime_ns) == before
    (anchor / "file").write_text("staged")
    git(anchor, "add", "file")
    with pytest.raises(LedgerError, match="file") as exc:
        snap(anchor, tmp_path / "staged")
    assert exc.value.code == "repository_unclean"


def test_no_commit_and_overlapping_repositories(tmp_path):
    anchor = repo(tmp_path / "anchor")
    outer = repo(tmp_path / "outer", project=False)
    repo(outer / "inner", project=False)
    repo(tmp_path / "proj", project=False)
    for i, paths in enumerate((["../outer", "../outer/inner"], ["../proj"], ["../outer", "../outer"])):
        with pytest.raises(LedgerError) as exc:
            snap(anchor, tmp_path / ("overlap" + str(i)), paths)
        assert exc.value.code == "with_path_invalid"
    empty = tmp_path / "empty"
    empty.mkdir()
    subprocess.run(["git", "init", "-q", str(empty)], check=True)
    (empty / "rrun-project.toml").write_text((anchor / "rrun-project.toml").read_text())
    with pytest.raises(LedgerError) as exc:
        snap(empty, tmp_path / "unborn")
    assert exc.value.code == "repository_not_found"


def test_ignores_global_git_configuration(tmp_path, monkeypatch):
    anchor = repo(tmp_path / "anchor")
    before = snap(anchor, tmp_path / "before")
    config = tmp_path / "global"
    config.write_text("[tar]\n  umask = 000\n[core]\n  quotePath = false\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "core.filemode")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "false")
    assert snap(anchor, tmp_path / "after").digest == before.digest


def test_assume_unchanged_cannot_hide_changes(tmp_path):
    anchor = repo(tmp_path / "anchor")
    git(anchor, "update-index", "--assume-unchanged", "file")
    (anchor / "file").write_text("changed")
    with pytest.raises(LedgerError, match="file") as exc:
        snap(anchor, tmp_path / "out")
    assert exc.value.code == "repository_unclean"
