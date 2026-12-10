# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
import pwd
import shutil
from pathlib import Path

import pytest

from support.relay import StandInRelay
from support.sites import tool_env as make_tool_env
from support.trees import make_tree, snapshot


@pytest.mark.rclone
@pytest.mark.parametrize("variant", ["plain", "encrypted", "crypt"])
def test_relay_variants_copy_and_list(variant, tmp_path, tool_env):
    relay = StandInRelay(tmp_path / "relay", variant)
    source = tmp_path / "payload with spaces.txt"
    source.write_text("stand-in payload\n", encoding="utf-8")

    copied = relay.rclone("copyto", str(source), f"{relay.remote.rstrip('/')}/{source.name}")
    assert copied.returncode == 0, copied.stderr
    listed = relay.rclone("ls", relay.remote)
    assert listed.returncode == 0, listed.stderr
    assert source.name in listed.stdout

    if variant == "crypt":
        stored_names = [path.name for path in relay.crypt_backing.rglob("*")]
        assert source.name not in stored_names
        assert all(
            source.name not in str(path.relative_to(relay.crypt_backing)) for path in relay.crypt_backing.rglob("*")
        )


def test_tree_round_trip_preserves_names_modes_and_links(tmp_path):
    source = make_tree(tmp_path / "source", marker="round-trip")
    destination = tmp_path / "destination"
    shutil.copytree(source, destination, symlinks=True, copy_function=shutil.copy2)

    assert snapshot(source) == snapshot(destination)


def test_tool_env_keeps_developer_home_untouched(tmp_path, monkeypatch):
    developer_home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    created = []
    mkdir = Path.mkdir

    def record_mkdir(path, *args, **kwargs):
        created.append(path.resolve())
        return mkdir(path, *args, **kwargs)

    monkeypatch.setattr(Path, "mkdir", record_mkdir)
    env = make_tool_env(tmp_path)

    assert Path(env["HOME"]).resolve() != developer_home.resolve()
    assert Path(env["HOME"]).is_relative_to(tmp_path.resolve())
    assert Path(env["XDG_CONFIG_HOME"]).is_relative_to(tmp_path.resolve())
    assert Path(env["XDG_STATE_HOME"]).is_relative_to(tmp_path.resolve())
    assert len(created) == 3
    assert all(path.is_relative_to(tmp_path.resolve()) for path in created)
    assert not any(key.startswith("RCLONE_") or key == "SSH_AUTH_SOCK" for key in env)
    for key in tuple(os.environ):
        if key.startswith("RCLONE_") or key == "SSH_AUTH_SOCK":
            monkeypatch.delenv(key, raising=False)
    for key in ("HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(key, env[key])
