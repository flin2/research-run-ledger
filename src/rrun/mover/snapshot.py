# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Build a deterministic snapshot from clean Git repositories."""

from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
from typing import Any

from rrun.codes import LedgerError
from rrun.model.ids import snapshot_name
from rrun.model.manifest import build_manifest, manifest_digest
from rrun.sites.project import find_project


@dataclass(frozen=True)
class SnapshotTree:
    """Extracted content and provenance for a snapshot."""

    root: Path
    anchor_layout: str
    manifest: list[dict[str, Any]]
    digest: str
    directory_name: str
    anchor_commit: str
    repositories: tuple[tuple[str, str], ...]
    file_count: int
    byte_total: int


def _git(
    repo: Path, *args: str, check: bool = True, index: Path | None = None, input_data: bytes | None = None
) -> subprocess.CompletedProcess[bytes]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(LC_ALL="C", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_PAGER="cat", PAGER="cat")
    env["GIT_OPTIONAL_LOCKS"] = "0"
    if index is not None:
        env["GIT_INDEX_FILE"] = str(index)
    try:
        result = subprocess.run(
            ["git", *args], cwd=repo, env=env, input=input_data, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
    except OSError as exc:
        raise LedgerError("repository_not_found", "cannot run Git for {}: {}".format(repo, exc)) from exc
    if check and result.returncode:
        raise LedgerError(
            "repository_not_found", "Git failed in {}: {}".format(repo, os.fsdecode(result.stderr).strip())
        )
    return result


def _root(path: Path) -> Path:
    result = _git(path, "rev-parse", "--show-toplevel")
    return Path(os.fsdecode(result.stdout.rstrip(b"\n"))).resolve()


def _unsafe(name: str) -> None:
    raise LedgerError("snapshot_unsafe_entry", "unsafe snapshot archive entry: {!r}".format(name), path=name)


def _safe_extract(archive: Any, dest: Path, tree: Path) -> None:
    """Extract ordinary files, directories and safe symlinks without following archive links."""
    seen: set[str] = set()
    with tarfile.open(fileobj=archive, mode="r:") as tar:
        for member in tar:
            name = member.name
            parts = name.split("/")
            if not name or name.startswith("/") or any(p in ("", ".", "..") for p in parts):
                _unsafe(name)
            if name in seen or not (member.isdir() or member.isfile() or member.issym()):
                _unsafe(name)
            seen.add(name)
            target = dest.joinpath(*parts)
            parent = target.parent
            # No member may traverse a symlink created by an earlier member.
            if not parent.resolve().is_relative_to(dest.resolve()):
                _unsafe(name)
            for ancestor in (parent, *parent.parents):
                if ancestor == dest.parent:
                    break
                if ancestor.is_symlink():
                    _unsafe(name)
            if os.path.lexists(target):
                _unsafe(name)
            parent.mkdir(parents=True, exist_ok=True)
            if member.isdir():
                target.mkdir()
            elif member.issym():
                link = member.linkname
                if not link or link.startswith("/") or not (parent / link).resolve().is_relative_to(tree.resolve()):
                    _unsafe(name)
                target.symlink_to(link)
            else:
                source = tar.extractfile(member)
                if source is None:
                    _unsafe(name)
                with source, target.open("xb") as output:
                    shutil.copyfileobj(source, output)
                target.chmod(0o755 if member.mode & 0o100 else 0o644)


def build_snapshot(start: Any, with_paths: Any, destination: Any) -> SnapshotTree:
    """Build TREE under destination and return its manifest and repository commits."""
    project = find_project(start)
    anchor = _root(project.root)
    worktrees = _git(anchor, "worktree", "list", "--porcelain", "-z").stdout.split(b"\0")
    main = Path(os.fsdecode(worktrees[0][len(b"worktree ") :])).resolve()
    parent = main.parent
    locations: list[tuple[Path, str]] = [(anchor, project.key)]
    layout_paths = [Path(project.key)]
    for value in with_paths:
        candidate = (main / value).resolve()
        if not candidate.is_relative_to(parent) or candidate == parent:
            raise LedgerError(
                "with_path_invalid", "with path outside checkout parent: {}".format(value), path=str(value)
            )
        layout = candidate.relative_to(parent)
        if (
            candidate == main
            or candidate.is_relative_to(main)
            or main.is_relative_to(candidate)
            or any(candidate == p or candidate.is_relative_to(p) or p.is_relative_to(candidate) for p, _ in locations)
            or any(layout == p or layout.is_relative_to(p) or p.is_relative_to(layout) for p in layout_paths)
        ):
            raise LedgerError("with_path_invalid", "overlapping with path: {}".format(value), path=str(value))
        if not candidate.is_dir() or _root(candidate) != candidate:
            raise LedgerError(
                "repository_not_found", "with path is not a repository root: {}".format(value), path=str(value)
            )
        locations.append((candidate, layout.as_posix()))
        layout_paths.append(layout)
    Path(destination).mkdir(parents=True, exist_ok=True)
    commits = []
    dirty = []
    for repo, layout in locations:
        commit = _git(repo, "rev-parse", "--verify", "HEAD^{commit}")
        commit_id = commit.stdout.decode("ascii").strip()
        index_path = Path(os.fsdecode(_git(repo, "rev-parse", "--git-path", "index").stdout.rstrip(b"\n")))
        if not index_path.is_absolute():
            index_path = repo / index_path
        with tempfile.TemporaryDirectory(dir=destination) as temporary:
            index_copy = Path(temporary).resolve() / "index"
            if index_path.exists():
                shutil.copyfile(index_path, index_copy)
            tracked = _git(repo, "ls-files", "-z", index=index_copy).stdout
            if tracked:
                _git(
                    repo,
                    "update-index",
                    "-z",
                    "--no-assume-unchanged",
                    "--no-skip-worktree",
                    "--stdin",
                    index=index_copy,
                    input_data=tracked,
                )
            _git(repo, "update-index", "-q", "--refresh", check=False, index=index_copy)
            status = _git(
                repo,
                "status",
                "--porcelain=v1",
                "-z",
                "--untracked-files=no",
                "--ignore-submodules=none",
                index=index_copy,
            ).stdout
        if status:
            dirty.append((str(repo), [os.fsdecode(x) for x in status.split(b"\0") if x][:20]))
        entries = _git(repo, "ls-tree", "-r", "-z", commit_id).stdout.split(b"\0")
        for entry in entries:
            if entry.startswith(b"160000 "):
                name = os.fsdecode(entry.partition(b"\t")[2])
                raise LedgerError("submodule_unsupported", "submodule in {}: {}".format(repo, name), path=name)
        commits.append((layout, commit_id))
    if dirty:
        raise LedgerError("repository_unclean", "tracked changes: {}".format(dirty), repositories=dirty)
    tree = Path(destination) / "TREE"
    tree.mkdir(parents=True, exist_ok=False)
    for (repo, layout), (_, commit_id) in zip(locations, commits):
        target = tree / layout
        target.mkdir(parents=True)
        with tempfile.TemporaryFile(dir=destination) as archive:
            env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
            env.update(LC_ALL="C", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_PAGER="cat", PAGER="cat")
            proc = subprocess.run(
                ["git", "archive", "--format=tar", commit_id], cwd=repo, env=env, stdout=archive, stderr=subprocess.PIPE
            )
            if proc.returncode:
                raise LedgerError(
                    "repository_not_found", "cannot archive {}: {}".format(repo, os.fsdecode(proc.stderr))
                )
            archive.seek(0)
            _safe_extract(archive, target, tree)
    manifest = build_manifest(tree)
    digest = manifest_digest(manifest)
    files = [item for item in manifest if item["type"] == "file"]
    return SnapshotTree(
        tree,
        project.key,
        manifest,
        digest,
        snapshot_name(commits[0][1], digest),
        commits[0][1],
        tuple(commits),
        len(manifest),
        sum(x["size"] for x in files),
    )
