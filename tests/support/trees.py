# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
import stat
from pathlib import Path


def snapshot(root: Path) -> dict[str, tuple[str, int | None, bytes | str | None]]:
    """Map each path below root to its type, mode and content or target."""
    result = {}
    for directory, dirnames, filenames in os.walk(root):
        for name in dirnames + filenames:
            path = Path(directory) / name
            relative = str(path.relative_to(root))
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                result[relative] = ("symlink", None, os.readlink(path))
            elif stat.S_ISDIR(info.st_mode):
                result[relative] = ("directory", stat.S_IMODE(info.st_mode), None)
            else:
                result[relative] = ("file", stat.S_IMODE(info.st_mode), path.read_bytes())
    return result


def make_tree(root: Path, marker: str = "payload") -> Path:
    """Create a tree with awkward names, file modes, symlinks and empty entries."""
    root.mkdir(parents=True)
    empty_directory = root / "empty dir"
    empty_directory.mkdir()
    os.chmod(empty_directory, 0o711)
    (root / "nested" / "deeper").mkdir(parents=True)
    (root / "nested" / "space name.txt").write_text(marker + " spaced\n", encoding="utf-8")
    (root / "nested" / "deeper" / "ünïcødé ✓.txt").write_text(marker + " unicode\n", encoding="utf-8")
    (root / 'quote\'s "double" $dollar;semi').write_text(marker + " shell\n", encoding="utf-8")
    (root / "-leading-dash").write_text(marker + " dash\n", encoding="utf-8")
    (root / "a:colon").write_text(marker + " colon\n", encoding="utf-8")
    (root / "empty file").write_bytes(b"")
    executable = root / "run me.sh"
    executable.write_text("#!/bin/sh\n# " + marker + "\n", encoding="utf-8")
    executable.chmod(0o750)
    private = root / "private.txt"
    private.write_text(marker + " private\n", encoding="utf-8")
    private.chmod(0o600)
    os.symlink("nested/space name.txt", root / "link to text")
    os.symlink("../outside/dangling", root / "dangling link")
    return root
