# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise cleanup against backup configuration changes."""

import sqlite3

from clean.test_clean_integration import _codes, _fetch, _invoke, _ready, _row
from submit.test_integration import prepared  # noqa: F401
from support.sites import write_config

from rrun.store.backup import create_dir_backup


def test_cleanup_directory_listing(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, _, base = prepared
    run = _ready(prepared, capsys, monkeypatch)["run_id"]
    _fetch(repo, run, host_id="same", state_home=base / "other")
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        db.execute("DELETE FROM manifest_copies")
    (base / "backup").mkdir()
    target = "dir:" + str(base / "backup")
    create_dir_backup(base / "store", target)
    row = _row(_invoke(capsys, 3, "clean", run))
    assert "clean_manifest_on_store" in _codes(row)
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={
            "store": {"home": "local", "path": str(base / "store")},
            "backup": {"targets": [target], "off_disk": [target]},
        },
    )
    assert "clean_manifest_on_store" in _codes(_row(_invoke(capsys, 3, "clean", run)))
    monkeypatch.setattr("rrun.store.offdisk._directory_on_other_device", lambda *_: True)
    assert _row(_invoke(capsys, 0, "clean", run))["cleaned"]
