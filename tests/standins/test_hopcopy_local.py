# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the local stand-in through the same command interface as replay."""

from hashlib import sha256
import os
import stat
import subprocess
import sys
from types import SimpleNamespace

import pytest

from .test_hopcopy_fixtures import ROOT, check_output

COMMAND = ROOT / "tests/standins/hopcopy/hopcopy"


@pytest.fixture
def hopcopy(tmp_path):
    env = {key: value for key, value in os.environ.items() if not key.startswith("RRUN_HOPCOPY_")}
    env.update(
        RRUN_HOPCOPY_MODE="local",
        RRUN_HOPCOPY_STATE_DIR=str(tmp_path / "state"),
        RRUN_HOPCOPY_ACCOUNT="example",
        RRUN_HOPCOPY_HOST="localhost",
    )

    def invoke(*argv, exit_code=0, **hooks):
        argv = [str(arg) for arg in argv]
        command = [sys.executable, str(COMMAND), *argv]
        result = subprocess.run(command, env=dict(env, **hooks), text=True, capture_output=True, check=False)
        assert not result.stderr
        assert result.returncode == exit_code, result.stdout
        return check_output(argv, result.stdout.splitlines(), result.returncode)

    def copy(source, destination, *options, request="request-1", **kwargs):
        return invoke(
            "copy",
            source,
            destination,
            "--run",
            "run-1",
            "--project",
            "test",
            "--request-id",
            request,
            "--json",
            *options,
            **kwargs,
        )

    return SimpleNamespace(command=invoke, copy=copy)


def test_local_version(hopcopy):
    assert hopcopy.command("version", "--json")["result"]["contract_version"] == 1


@pytest.mark.parametrize("selected", [False, True])
def test_local_tree_receipt_and_selection(hopcopy, tmp_path, selected):
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    (source / "bin").mkdir(parents=True)
    (source / "empty").mkdir()
    (source / "unlisted").write_bytes(b"not requested")
    (source / "bin/run").write_bytes(b"abc")
    (source / "bin/run").chmod(0o751)
    (source / "bin/extra").write_bytes(b"not requested either")
    (source / "link").symlink_to("bin/run")
    options = []
    if selected:
        selected_paths = tmp_path / "selected"
        selected_paths.write_text("bin/run\nempty\nlink\n")
        options = ["--files-from", selected_paths]
    result = hopcopy.copy(source, f"example-site:{destination}", "--read-only", "--yes-large", *options)["result"]
    assert result["outcome"] == "published"
    assert result["destination"] == {"site": "example-site", "path": str(destination)}
    receipt = hopcopy.command("receipt", result["attempt"], "--files", "--json")["result"]
    assert receipt["receipt"] == result["receipt"]
    assert receipt["receipt"]["destination"]["account"] == "example"
    assert receipt["receipt"]["destination"]["host"] == "localhost"
    assert receipt["receipt"]["read_only"]
    files = {entry["path"]: entry for entry in receipt["files"]}
    expected = {".", "bin", "bin/run", "empty", "link"}
    if not selected:
        expected |= {"unlisted", "bin/extra"}
    assert files.keys() == expected
    actual = {path.relative_to(destination).as_posix() for path in destination.rglob("*")}
    assert actual | {"."} == expected
    assert all(files[name]["type"] == "directory" for name in (".", "bin", "empty"))
    assert files["bin/run"] == {
        "type": "file",
        "path": "bin/run",
        "mode": 0o551,
        "sha256": sha256(b"abc").hexdigest(),
        "size": 3,
    }
    assert files["link"] == {"type": "symlink", "path": "link", "target": "bin/run"}
    assert (destination / "bin/run").read_bytes() == b"abc"
    assert stat.S_IMODE((destination / "bin/run").stat().st_mode) == 0o551
    assert (destination / "link").readlink().as_posix() == "bin/run"


def test_local_repeated_request_and_already_present(hopcopy, tmp_path):
    source = tmp_path / "file"
    destination = tmp_path / "destination"
    source.write_text("abc")
    first = hopcopy.copy(source, destination)["result"]
    with_same = hopcopy.copy(source, destination, "--if-exists", "same", request="another")["result"]
    assert with_same["outcome"] == "already_present"
    assert (with_same["phase"], with_same["cleanup"]) == ("created", "none")
    assert with_same["attempt"] != first["attempt"]
    assert with_same["receipt"]["file_count"] == 1

    source.write_text("changed")
    repeated = hopcopy.copy(source, destination)["result"]
    assert repeated == first
    assert destination.read_text() == "abc"
    refused = hopcopy.copy(source, destination, "--if-exists", "same", request="refused", exit_code=3)
    assert refused["error"]["code"] == "destination_exists"
    assert refused["result"] is None
    source.write_text("abc")
    assert hopcopy.copy(source, destination, "--if-exists", "same", request="refused", exit_code=3) == refused


def test_local_read_only_reuse_refuses_writable_destination(hopcopy, tmp_path):
    source, destination = tmp_path / "source", tmp_path / "destination"
    source.write_bytes(b"abc")
    destination.write_bytes(b"abc")
    destination.chmod(0o644)
    rejected = hopcopy.copy(source, destination, "--if-exists", "same", "--read-only", exit_code=3)
    assert rejected["error"]["code"] == "destination_exists"
    assert stat.S_IMODE(destination.stat().st_mode) == 0o644


def test_local_interrupted_request_resumes(hopcopy, tmp_path):
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    source.mkdir()
    (source / "one").write_bytes(b"abc")
    (source / "two").write_bytes(b"def")
    selected = tmp_path / "selection"
    selected.write_text("one\ntwo\n")
    interrupted = hopcopy.copy(
        source,
        destination,
        "--files-from",
        selected,
        exit_code=130,
        RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES="4",
    )
    assert interrupted["error"]["code"] == "interrupted"
    attempt = interrupted["result"]["attempt"]
    assert not destination.exists()
    stage = tmp_path / f".hopcopy-{attempt}" / "payload"
    assert (stage / "one").read_bytes() == b"abc"
    assert (stage / "two").read_bytes() == b"d"
    selected.unlink()
    repeated = hopcopy.copy(source, destination, "--files-from", selected, exit_code=6)
    assert repeated["error"]["code"] == "attempt_open"
    assert repeated["result"] == interrupted["result"]
    assert (stage / "two").read_bytes() == b"d"
    resumed = hopcopy.command("resume", attempt, "--json")["result"]
    assert resumed["attempt"] == attempt
    assert resumed["outcome"] == "published"
    assert not stage.parent.exists()
    assert (destination / "one").read_bytes() == b"abc"
    assert (destination / "two").read_bytes() == b"def"
    assert hopcopy.command("resume", attempt, "--json")["result"] == resumed
    assert hopcopy.copy(source, destination)["result"] == resumed


@pytest.mark.parametrize(("exit_code", "error"), [(5, "publication_uncertain"), (6, "cleanup_pending")])
def test_local_post_publication_hook(hopcopy, tmp_path, exit_code, error):
    source = tmp_path / "file"
    destination = tmp_path / "destination"
    source.write_text("abc")
    failed = hopcopy.copy(source, destination, exit_code=exit_code, RRUN_HOPCOPY_POST_PUBLISH_EXIT=str(exit_code))
    assert failed["error"]["code"] == error
    assert (failed["result"]["receipt"] is None) == (exit_code == 5)
    assert destination.read_text() == "abc"
    attempt = failed["result"]["attempt"]
    source.unlink()
    assert hopcopy.command("receipt", attempt, "--files", "--json")["result"]["receipt"]["attempt"] == attempt
    resumed = hopcopy.command("resume", attempt, "--json")["result"]
    assert resumed["attempt"] == attempt
    assert resumed["outcome"] == "published"
    assert hopcopy.copy(source, destination)["result"] == resumed


def test_local_tamper_receipt(hopcopy, tmp_path):
    source = tmp_path / "file"
    destination = tmp_path / "destination"
    source.write_text("abc")
    attempt = hopcopy.copy(source, destination)["result"]["attempt"]
    args = ("receipt", attempt, "--files", "--json")
    original = hopcopy.command(*args)["result"]
    changed = hopcopy.command(*args, RRUN_HOPCOPY_TAMPER_RECEIPT="1")["result"]
    assert original["receipt"] == changed["receipt"]
    assert changed["files"] == [dict(original["files"][0], sha256="0" * 64)]
    assert hopcopy.command(*args)["result"] == original
    assert destination.read_text() == "abc"
