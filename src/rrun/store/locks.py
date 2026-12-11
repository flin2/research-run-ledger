# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Cross-process file locks shared by store writers and maintenance."""

import fcntl
import os
from pathlib import Path


MAINTENANCE_LOCK_NAME = "maintenance.lock"
INSTALL_MARKER_NAME = "maintenance.installing.json"


class FileLock:
    """Hold one advisory lock file until release or context exit."""

    def __init__(
        self, path: str | os.PathLike[str], mode: int, *, nonblocking: bool = False, create_parent: bool = True
    ):
        self.path = Path(path)
        if create_parent:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.descriptor = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        flags = mode | (fcntl.LOCK_NB if nonblocking else 0)
        try:
            fcntl.flock(self.descriptor, flags)
        except BaseException:
            os.close(self.descriptor)
            raise

    def release(self) -> None:
        """Release the held lock and close its descriptor."""
        if self.descriptor is None:
            return
        descriptor, self.descriptor = self.descriptor, None
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    def __enter__(self) -> "FileLock":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()


def maintenance_lock_path(store_dir: str | os.PathLike[str]) -> Path:
    """Return the shared writer and exclusive maintenance lock path."""
    return Path(store_dir) / MAINTENANCE_LOCK_NAME


def install_marker_path(store_dir: str | os.PathLike[str]) -> Path:
    """Return the durable marker used to recover an interrupted installation."""
    return Path(store_dir) / INSTALL_MARKER_NAME
