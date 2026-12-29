# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Site paths, root markers and folder modes shared by snapshot placement, submission and cleanup."""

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


def root_marker(store_id, root, site, shared):
    """Return what `.rrun-root` holds for a new root; a root of several accounts also names its site and path."""
    if shared:
        return {"schema": 2, "store_id": store_id, "site": site, "root": root}
    return {"schema": 1, "store_id": store_id}


def marker_problem(value, store_id, root, site, shared):
    """Say why a root's marker does not allow this store, site and path, or return None when it does.

    Every reader of `.rrun-root` goes through here. Several accounts need schema 2, which one account also accepts.
    """
    schema = value.get("schema") if isinstance(value, dict) else None
    keys = {1: {"schema", "store_id"}, 2: {"schema", "store_id", "site", "root"}}
    if type(schema) is not int or set(value) != keys.get(schema):
        return "its marker is invalid"
    if value["store_id"] != store_id:
        return "it is claimed by another store"
    if schema == 1:
        return "it was claimed for one account, and a site with several accounts needs a new folder" if shared else None
    for name, expected in (("site", site), ("root", root)):
        if value[name] != expected:
            return "it is claimed with {} {!r}, not {!r}".format(name, value[name], expected)
    return None


def shared_directory(path, gid):
    """Create a folder that two accounts write, with the root's group whatever the umask; leave an existing one."""
    try:
        os.mkdir(path)
    except FileExistsError:
        return
    if os.stat(path).st_gid != gid:
        os.chown(path, -1, gid)
    os.chmod(path, 0o2775)


def expand_place(path, home, user):
    """Expand a storage path of one account at the site: `~`, $HOME and $USER."""
    if not isinstance(path, str) or not path or "\0" in path:
        raise ValueError("invalid storage path")
    if path == "~" or path.startswith("~/"):
        path = home + path[1:]
    path = path.replace("${HOME}", home).replace("$HOME", home).replace("${USER}", user).replace("$USER", user)
    if not os.path.isabs(path) or "$" in path:
        raise ValueError("storage path must resolve to an absolute path")
    return os.path.normpath(path)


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
