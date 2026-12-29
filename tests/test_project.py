# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for the tracked project TOML file and Git-boundary search."""

import os
from pathlib import Path
import subprocess

import pytest

from rrun import codes
from rrun.sites.project import (
    PROJECT_FILENAME,
    find_project,
    init_project,
    read_project,
    repository_root,
)


def test_init_project_writes_and_reads_project_file(tmp_path):
    project = init_project(
        tmp_path,
        key="example-project",
        site='cluster"1',
        retrieval_root="results/runs",
        expect=("output/*.csv", "logs/*.out"),
    )
    file_path = tmp_path / PROJECT_FILENAME
    assert read_project(file_path) == project
    assert file_path.read_text(encoding="utf-8").startswith('schema = 2\n\n[project]\nkey = "example-project"\nid = "')
    with pytest.raises(codes.LedgerError) as error:
        init_project(tmp_path, key="example-project")
    assert error.value.code == "project_exists"


@pytest.mark.parametrize("settings", [{"expect": ("r:*.csv",)}, {"retrieval_root": "r:out"}])
def test_project_posix_settings_allow_colons(tmp_path, settings):
    project = init_project(tmp_path, key="example", **settings)
    assert read_project(tmp_path / PROJECT_FILENAME) == project


def test_project_reader_rejects_unknown_key_with_file_and_key(tmp_path):
    project = init_project(tmp_path, key="example")
    del project
    path = tmp_path / PROJECT_FILENAME
    with path.open("a", encoding="utf-8") as stream:
        stream.write("unknown = true\n")
    with pytest.raises(codes.LedgerError) as error:
        read_project(path)
    assert error.value.code == "project_file_invalid"
    assert path.name in str(error.value)
    assert "defaults.unknown" in str(error.value)


def test_find_project_nested_and_stops_at_git_boundary(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    project = init_project(root, key="example")
    nested = root / "src" / "package"
    nested.mkdir(parents=True)
    found = find_project(nested)
    assert found == project
    assert found.root == root.resolve()

    outer = tmp_path / "outer"
    outer.mkdir()
    init_project(outer, key="outer")
    boundary = outer / "clone"
    (boundary / ".git").mkdir(parents=True)
    child = boundary / "nested"
    child.mkdir()
    with pytest.raises(codes.LedgerError) as error:
        find_project(child)
    assert error.value.code == "project_not_found"
    assert error.value.details["directory"] == boundary.resolve().as_posix()

    bounded_root = outer / "bounded"
    bounded_root.mkdir()
    bounded_project = init_project(bounded_root, key="bounded")
    (bounded_root / ".git").mkdir()
    bounded_nested = bounded_root / "nested"
    bounded_nested.mkdir()
    found_at_boundary = find_project(bounded_nested)
    assert found_at_boundary == bounded_project
    assert found_at_boundary.root == bounded_root.resolve()


def _git(root: Path, *arguments: str) -> None:
    subprocess.run(["git", "-C", str(root), *arguments], check=True, capture_output=True)


def test_repository_root_preserves_trailing_space(tmp_path):
    repository = tmp_path / "repository "
    nested = repository / "nested"
    nested.mkdir(parents=True)
    _git(repository, "init", "-q")
    assert repository_root(nested) == repository.resolve()


def test_find_project_in_linked_worktree(tmp_path):
    repository = tmp_path / "repository"
    repository.mkdir()
    _git(repository, "init", "-q")
    init_project(repository, key="example")
    (repository / "tracked.txt").write_text("content", encoding="utf-8")
    _git(repository, "add", ".rrun/project.toml", "tracked.txt")
    subprocess.run(
        [
            "git",
            "-C",
            str(repository),
            "-c",
            "user.name=alice",
            "-c",
            "user.email=alice@example.invalid",
            "commit",
            "-m",
            "initial",
        ],
        check=True,
        capture_output=True,
    )
    worktree = tmp_path / "linked-worktree"
    subprocess.run(
        [
            "git",
            "-C",
            str(repository),
            "worktree",
            "add",
            "-q",
            "-b",
            "worktree-test",
            str(worktree),
        ],
        check=True,
        capture_output=True,
    )
    nested = worktree / "nested"
    nested.mkdir()
    found = find_project(nested)
    assert found == read_project(worktree / PROJECT_FILENAME)
    assert found.root == worktree.resolve()
    assert os.path.isfile(worktree / ".git")


@pytest.mark.parametrize(
    "field,value,refused",
    [
        # The central ledger is chosen by its name alone, so the ID beside it is what gets refused.
        ("name", '"default"', "id"),
        ("name", '"../elsewhere"', "name"),
        ("name", '"not--a--name"', "name"),
        ("id", '"' + "A" * 32 + '"', "id"),
        ("id", '"123"', "id"),
        ("path", '"/absolute"', "path"),
        ("path", '""', "path"),
    ],
)
def test_project_reader_checks_ledger_binding_fields(tmp_path, field, value, refused):
    init_project(tmp_path, key="example")
    path = tmp_path / PROJECT_FILENAME
    fields = {"name": '"example"', "id": '"' + "a" * 32 + '"'}
    fields[field] = value
    with path.open("a", encoding="utf-8") as stream:
        stream.write("\n[ledger]\n")
        for key, value in fields.items():
            stream.write(f"{key} = {value}\n")
    with pytest.raises(codes.LedgerError) as error:
        read_project(tmp_path)
    assert error.value.code == "project_file_invalid"
    assert error.value.details["key"] == "ledger." + refused
