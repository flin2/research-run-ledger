# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Removal checks and tombstone recovery on the supported endpoint interpreter."""

import json
import fcntl
import os
from textwrap import dedent
from types import SimpleNamespace

import pytest

from rrun.endpoint import cleanup

from support.endpoint38 import python38, run_endpoint_python  # noqa: F401


def test_all_targets_checked_and_tombstone_resumes(tmp_path, python38):  # noqa: F811
    result = run_endpoint_python(
        python38,
        code=dedent("""
        import json
        from pathlib import Path
        import sys
        from rrun.endpoint import cleanup

        class Stop(Exception):
            pass

        class Checkpoints:
            def __init__(self, stop):
                self.stop = stop
            def checkpoint(self, name):
                assert name == 'ep.tombstoned'
                if self.stop:
                    raise Stop

        base = Path(sys.argv[1])
        root, neighbor = base / 'root', base / 'neighbor'
        root.mkdir()
        neighbor.mkdir()
        keep = neighbor / 'keep'
        keep.write_text('untouched')
        (root / '.rrun-root').write_text(json.dumps({'schema': 1, 'store_id': 'store'}))
        a, b = root / 'a', root / 'b'
        for directory in (a, b):
            directory.mkdir()
            (directory / 'out').write_text('1234')
        (a / 'outside').symlink_to(neighbor)
        a.chmod(0o555)
        targets = [cleanup._target('snapshot', str(p), str(root)) for p in (a, b)]
        for i, target in enumerate(targets):
            target.update(target_id=i, state='planned')
        assert [t['size'] for t in targets] == [4, 4]
        args = dict(root=str(root), store_id='store', run_id='test/run', targets=targets)
        saved = root / 'saved'
        b.rename(saved)
        b.symlink_to(neighbor)
        try:
            cleanup.apply(args, Checkpoints(False))
        except ValueError:
            assert a.is_dir()
        else:
            raise AssertionError('symlink accepted')
        b.unlink()
        saved.rename(b)
        try:
            cleanup.apply(args, Checkpoints(True))
        except Stop:
            assert not a.exists() and b.is_dir()
            assert len(list(root.glob('.tombstone-*'))) == 1
        else:
            raise AssertionError('checkpoint not reached')
        a.mkdir()
        try:
            cleanup.apply(args, Checkpoints(False))
        except ValueError:
            assert a.is_dir() and b.is_dir()
        else:
            raise AssertionError('replacement accepted')
        a.rmdir()
        assert cleanup.apply(args, Checkpoints(False)) == {'target_ids': [0, 1]}
        assert cleanup.apply(args, Checkpoints(False)) == {'target_ids': [0, 1]}
        assert keep.read_text() == 'untouched'
        assert sorted(p.name for p in root.iterdir()) == ['.rrun-root']
        print(json.dumps('verified'))
        """),
        args=(str(tmp_path),),
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == "verified"


def test_run_cleanup_closes_locked_file_before_nfs_removal(tmp_path, monkeypatch):
    root = tmp_path / "root"
    run = root / "run"
    state = run / "state"
    state.mkdir(parents=True)
    (root / ".rrun-root").write_text(json.dumps({"schema": 1, "store_id": "store"}))
    (state / "submit.lock").touch()
    target = cleanup._target("run_directory", str(run), str(root))
    target.update(target_id=0, state="planned")
    args = dict(root=str(root), store_id="store", run_id="test/run", targets=[target])
    tombstone = root / cleanup._tombstone(args["run_id"], str(run))
    opened = {}
    real_open, real_close, real_unlink = os.open, os.close, os.unlink

    def opened_file(path, *args, **kwargs):
        fd = real_open(path, *args, **kwargs)
        if path == "submit.lock":
            opened[fd] = None
        return fd

    def closed_file(fd):
        parent = opened.pop(fd, None)
        real_close(fd)
        if parent is not None:
            real_unlink(".nfs-lock", dir_fd=parent)
            real_close(parent)

    def unlink(path, *, dir_fd=None):
        if path == "submit.lock" and opened:
            fd = next(iter(opened))
            os.rename(path, ".nfs-lock", src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
            opened[fd] = os.dup(dir_fd)
        else:
            real_unlink(path, dir_fd=dir_fd)

    def checkpoint(name):
        assert name == "ep.tombstoned"
        assert not run.exists()
        with (tombstone / "state" / "submit.lock").open("rb") as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)

    monkeypatch.setattr(os, "open", opened_file)
    monkeypatch.setattr(os, "close", closed_file)
    monkeypatch.setattr(os, "unlink", unlink)
    assert cleanup.OPS["clean_apply"](args, SimpleNamespace(checkpoint=checkpoint)) == {"target_ids": [0]}
    assert not run.exists() and not tombstone.exists() and not opened
