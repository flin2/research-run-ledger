# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import sqlite3
from pathlib import Path

import pytest

from rrun.store import Store
from rrun.store.backup import _validate_copy, create_dir_backup


def test_online_copy_records_snapshot(tmp_path):
    root = tmp_path / "store"
    with Store(root):
        target = "dir:" + str(tmp_path / "destination")
        Path(target[4:]).mkdir()
        result = create_dir_backup(root, target)
    copy = Path(target[4:]) / result["name"]
    # No temporary copy or WAL sidecar is left beside the published backup.
    assert sorted(p.name for p in Path(target[4:]).iterdir() if p.name != "manifests") == [result["name"]]
    assert _validate_copy(copy) == result["commit_seq"] == 0
    assert result["size"] == copy.stat().st_size
    with sqlite3.connect(root / "store.sqlite3") as connection:
        assert connection.execute("SELECT name, commit_seq, verified_at FROM backups").fetchone() == (
            result["name"],
            0,
            result["verified_at"],
        )


def test_checkpoint_does_not_publish_or_record(tmp_path, monkeypatch):
    root = tmp_path / "store"
    with Store(root):
        target = "dir:" + str(tmp_path / "destination")
        Path(target[4:]).mkdir()

        def stop(name):
            assert name == "backup.validated"
            raise RuntimeError("stop")

        monkeypatch.setattr("rrun.store.backup.checkpoint", stop)
        with pytest.raises(RuntimeError, match="stop"):
            create_dir_backup(root, target)
        assert not list(Path(target[4:]).glob("*.sqlite3"))
        with sqlite3.connect(root / "store.sqlite3") as connection:
            assert connection.execute("SELECT count(*) FROM backups").fetchone()[0] == 0
        monkeypatch.undo()
        assert create_dir_backup(root, target)["name"]


def test_snapshot_during_writes(tmp_path):
    import threading
    import time

    root = tmp_path / "store"
    with Store(root):
        ready = threading.Event()
        stop = threading.Event()

        def writer():
            with sqlite3.connect(root / "store.sqlite3") as connection:
                index = 0
                while not stop.is_set():
                    connection.execute(
                        "INSERT INTO clients VALUES (?, NULL, ?, ?)",
                        (str(index), "2026-01-01", "2026-01-01"),
                    )
                    connection.commit()
                    index += 1
                    ready.set()
                    time.sleep(0.001)

        thread = threading.Thread(target=writer)
        thread.start()
        try:
            assert ready.wait(5)
            target = "dir:" + str(tmp_path / "destination")
            Path(target[4:]).mkdir()
            result = create_dir_backup(root, target)
            assert _validate_copy(Path(target[4:]) / result["name"]) == result["commit_seq"]
        finally:
            stop.set()
            thread.join()


def test_checkpoint_process_exit_and_retry(tmp_path):
    import subprocess
    import sys

    root = tmp_path / "store"
    target = "dir:" + str(tmp_path / "destination")
    Path(target[4:]).mkdir()
    with Store(root):
        script = (
            "import sys\n"
            "from pathlib import Path\n"
            "from rrun.common.checkpoints import install_test_hook\n"
            "from rrun.store.backup import create_dir_backup\n"
            "install_test_hook({'RRUN_TEST': 'checkpoint=backup.validated'})\n"
            "create_dir_backup(Path(sys.argv[1]), sys.argv[2])\n"
        )
        completed = subprocess.run([sys.executable, "-c", script, str(root), target], check=False)
        assert completed.returncode == 86
        assert not list(Path(target[4:]).glob("*.sqlite3"))
        with sqlite3.connect(root / "store.sqlite3") as connection:
            assert connection.execute("SELECT count(*) FROM backups").fetchone()[0] == 0
        assert create_dir_backup(root, target)["name"]


def test_validation_rejects_schema_and_foreign_key_errors(tmp_path):
    root = tmp_path / "store"
    with Store(root):
        target = "dir:" + str(tmp_path / "destination")
        Path(target[4:]).mkdir()
        result = create_dir_backup(root, target)
    snapshot = Path(target[4:]) / result["name"]
    with sqlite3.connect(snapshot) as connection:
        connection.execute("UPDATE meta SET schema_version = 100")
    with pytest.raises(ValueError, match="schema version"):
        _validate_copy(snapshot)
    with sqlite3.connect(snapshot) as connection:
        connection.execute("UPDATE meta SET schema_version = 1")
        connection.execute("INSERT INTO manifest_roles VALUES (?, ?)", ("a" * 64, "seal"))
    with pytest.raises(ValueError, match="foreign_key_check"):
        _validate_copy(snapshot)
