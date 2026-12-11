# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Site paths shared by snapshot placement, submission and cleanup."""

import os
import re


def _component(value):
    if not isinstance(value, str) or not value or value in (".", "..") or "/" in value or "\x00" in value:
        raise ValueError("invalid path component")
    return value


def root_path(root):
    if not isinstance(root, str) or not os.path.isabs(root) or "\x00" in root:
        raise ValueError("run root must be an absolute path")
    return os.path.normpath(root)


def project_path(root, project):
    _component(project)
    if re.fullmatch(r"[a-z][a-z0-9-]{1,39}", project) is None or project.endswith("-") or "--" in project:
        raise ValueError("invalid project key")
    return os.path.join(root_path(root), project)


def snapshots_path(root, project):
    return os.path.join(project_path(root, project), "snapshots")


def snapshot_path(root, project, snapshot):
    if not isinstance(snapshot, str) or re.fullmatch(r"[0-9a-f]{12}-[0-9a-f]{12}", snapshot) is None:
        raise ValueError("invalid snapshot name")
    return os.path.join(snapshots_path(root, project), snapshot)


def run_path(root, project, runname):
    pattern = r"[0-9]{8}T[0-9]{4}Z-[0-9a-f]{6}(?:[0-9a-f]{6})?"
    if not isinstance(runname, str) or re.fullmatch(pattern, runname) is None:
        raise ValueError("invalid run name")
    return os.path.join(project_path(root, project), "runs", runname)
