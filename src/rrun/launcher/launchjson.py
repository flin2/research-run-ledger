# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Validate and publish immutable launch records."""

import json
import os
from pathlib import Path
import tempfile

from rrun.codes import LedgerError
from rrun.endpoint.launcher import validate as _validate


def validate(data):
    """Return a validated schema 1 record or a stable refusal."""
    try:
        return _validate(data)
    except (ValueError, TypeError, KeyError) as exc:
        raise LedgerError("launch_json_invalid", str(exc)) from exc


def write(path, data):
    """Publish atomically, refusing to replace an existing launch file."""
    validate(data)
    path = Path(path)
    fd, temporary = tempfile.mkstemp(prefix=".launch-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)
    finally:
        os.unlink(temporary)
