# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Durable filesystem operations for client state."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import tempfile
from typing import Any


def fsync_directory(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def ensure_directory(directory: Path) -> None:
    """Create a directory and sync each parent that gained an entry."""
    try:
        directory.mkdir(mode=0o700)
    except FileNotFoundError:
        ensure_directory(directory.parent)
        directory.mkdir(mode=0o700, exist_ok=True)
    except FileExistsError:
        if not directory.is_dir():
            raise
        return
    fsync_directory(directory.parent)


def atomic_json(path: Path, value: object, *, replace: bool = True) -> None:
    with _atomic_output(path, replace=replace) as stream:
        json.dump(value, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        stream.write("\n")


def atomic_text(path: Path, value: str, *, replace: bool = True) -> None:
    """Publish a durable UTF-8 file with private permissions."""
    with _atomic_output(path, replace=replace) as stream:
        stream.write(value)


@contextmanager
def _atomic_output(path: Path, *, replace: bool):
    descriptor, temporary_name = tempfile.mkstemp(prefix=".tmp-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            yield stream
            stream.flush()
            os.fsync(stream.fileno())
        if replace:
            os.replace(temporary, path)
        else:
            os.link(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    fsync_directory(path.parent)


def read_json_object(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("{} does not contain a JSON object".format(path.name))
    return value
