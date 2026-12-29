# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Bounded inspection of paths within a run directory."""

import base64
import fnmatch
import grp
import os
import pwd
import re
import stat
import sys
import tempfile

from .server import OpError

MAX_BYTES = 1024 * 1024
MAX_ENTRIES = 1000


def _path(args):
    root = os.path.realpath(args["root"])
    relative = args.get("path", ".")
    path = os.path.realpath(os.path.join(root, relative))
    if os.path.commonpath((root, path)) != root:
        raise OpError("path_outside_run", "path escapes the run directory")
    return path


def _limit(args, name, default, cap):
    value = args.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > cap:
        raise ValueError("{} must be between 0 and {}".format(name, cap))
    return value


def _regular(path):
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOFOLLOW", 0))
    source = os.fdopen(fd, "rb")
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        source.close()
        raise ValueError("path is not a regular file")
    return source


def tail(args, ctx):
    """Return the last lines of a byte-bounded read."""
    limit = _limit(args, "bytes", MAX_BYTES, MAX_BYTES)
    lines = _limit(args, "lines", 20, MAX_BYTES)
    path = _path(args)
    with _regular(path) as source:
        size = os.fstat(source.fileno()).st_size
        start = max(0, size - limit)
        source.seek(start)
        data = source.read(limit)
    text = data.decode("utf-8", "replace")
    pattern = args.get("grep")
    if pattern:
        regex = re.compile(pattern)
        text = "".join(line for line in text.splitlines(keepends=True) if regex.search(line))
    text = "".join(text.splitlines(keepends=True)[-lines:]) if lines else ""
    return {"text": text, "offset": start + len(data), "truncated": start > 0}


def cat(args, ctx):
    """Read a small regular file, refusing anything larger than the cap."""
    limit = _limit(args, "bytes", MAX_BYTES, MAX_BYTES)
    with _regular(_path(args)) as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("path is not a regular file")
        if info.st_size > limit:
            raise OpError("file_too_large", "file exceeds the {} byte cap".format(limit))
        data = source.read(limit + 1)
        if len(data) > limit:
            raise OpError("file_too_large", "file exceeds the {} byte cap".format(limit))
    return {"text": data.decode("utf-8", "replace"), "size": len(data)}


def incremental(args, ctx):
    """Read at most one chunk from an offset."""
    limit = _limit(args, "bytes", MAX_BYTES, MAX_BYTES)
    offset = _limit(args, "offset", 0, (1 << 63) - 1)
    with _regular(_path(args)) as source:
        size = os.fstat(source.fileno()).st_size
        if offset > size:
            offset = 0
        source.seek(offset)
        data = source.read(limit)
    return {
        "text": data.decode("utf-8", "replace"),
        "data": base64.b64encode(data).decode("ascii"),
        "offset": offset + len(data),
        "size": size,
        "reset": args.get("offset", 0) > size,
    }


def listing(args, ctx):
    """List a bounded number of entries in one directory."""
    root = _path(args)
    pattern = args.get("glob", "*")
    start = _limit(args, "start", 0, 100000)
    items = []
    truncated = False
    with os.scandir(root) as entries:
        for number, entry in enumerate(entries):
            if number < start:
                continue
            if number >= start + MAX_ENTRIES:
                truncated = True
                break
            if not fnmatch.fnmatchcase(entry.name, pattern):
                continue
            info = entry.stat(follow_symlinks=False)
            items.append(
                {
                    "name": entry.name,
                    "size": info.st_size,
                    "mtime": info.st_mtime,
                    "directory": stat.S_ISDIR(info.st_mode),
                    "symlink": entry.is_symlink(),
                }
            )
    items.sort(key=lambda row: row["name"])
    return {"items": items, "truncated": truncated, "next": start + MAX_ENTRIES if truncated else None}


def _name(lookup, number, field):
    try:
        return getattr(lookup(number), field)
    except KeyError:
        return str(number)


def _new_file(folder):
    """Make one file in a folder, say who owns it and which group it got, and remove it."""
    descriptor, path = tempfile.mkstemp(prefix=".rrun-probe-", dir=folder)
    try:
        info = os.fstat(descriptor)
    finally:
        os.close(descriptor)
        os.unlink(path)
    return {
        "owner": _name(pwd.getpwuid, info.st_uid, "pw_name"),
        "group": _name(grp.getgrgid, info.st_gid, "gr_name"),
        "folder_group": _name(grp.getgrgid, os.stat(folder).st_gid, "gr_name"),
    }


def probe(args, ctx):
    """Inspect configured storage places and the running interpreter."""
    places = []
    for name, path in args.get("places", {}).items():
        expanded = os.path.expanduser(os.path.expandvars(path))
        try:
            info = os.statvfs(expanded)
            place = {"name": name, "path": expanded, "ok": True, "free_bytes": info.f_bavail * info.f_frsize}
            places.append({**place, **_new_file(expanded)})
        except OSError as exc:
            places.append({"name": name, "path": expanded, "ok": False, "error": str(exc)})
    return {"python": sys.version.split()[0], "executable": sys.executable, "places": places}


def _guard(operation):
    def call(args, ctx):
        try:
            return operation(args, ctx)
        except OpError:
            raise
        except FileNotFoundError as exc:
            raise OpError("file_not_found", str(exc)) from exc
        except (OSError, ValueError, re.error) as exc:
            raise OpError("file_unavailable", str(exc)) from exc

    return call


OPS = {
    "listing_tail": _guard(tail),
    "listing_cat": _guard(cat),
    "listing_read": _guard(incremental),
    "listing_list": _guard(listing),
    "listing_probe": _guard(probe),
}
