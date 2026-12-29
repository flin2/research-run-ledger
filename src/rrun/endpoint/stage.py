# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Claim run roots and publish verified snapshot trees."""

import ctypes
import errno
import json
import os
import pwd
import re
import secrets
import shlex
import shutil
import stat
import sys
import tarfile

from . import layout, manifest
from .launcher import RUN_SCRATCH_FORMS
from .server import OpError, endpoint_home


def _shared_root(root):
    """Return the group of a root that two accounts write, making only a named ledger's folders below it."""
    parent = os.path.dirname(root)
    base = os.path.dirname(parent) if os.path.basename(parent) == "_ledgers" else root
    try:
        gid = os.stat(base).st_gid
    except OSError as exc:
        raise OpError("storage_resolution_failed", "shared run root is not available: {}".format(exc)) from exc
    if base != root:
        layout.shared_directory(parent, gid)
        layout.shared_directory(root, gid)
    return gid


def claim_root(args, ctx):
    """Atomically claim root for one store, or check the existing claim."""
    root = layout.root_path(args["root"])
    store_id = args["store_id"]
    if not isinstance(store_id, str) or re.fullmatch(r"[0-9a-f]{32}", store_id) is None:
        raise ValueError("invalid store ID")
    site, shared = args.get("site"), args.get("shared", False)
    if shared:
        gid = _shared_root(root)
    else:
        os.makedirs(root, exist_ok=True)
    marker = os.path.join(root, ".rrun-root")
    temp = os.path.join(root, ".rrun-claim-" + secrets.token_hex(16))
    descriptor = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as out:
            if shared:
                os.fchown(out.fileno(), -1, gid)
                os.fchmod(out.fileno(), 0o640)
            json.dump(layout.root_marker(store_id, root, site, shared), out, separators=(",", ":"))
            out.flush()
            os.fsync(out.fileno())
        try:
            os.link(temp, marker)
        except FileExistsError:
            pass
    finally:
        os.unlink(temp)
    try:
        descriptor = os.open(marker, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(descriptor, "r", encoding="utf-8") as source:
            info = os.fstat(source.fileno())
            value = json.load(source)
        problem = "its marker is invalid"
        if stat.S_ISREG(info.st_mode):
            problem = layout.marker_problem(value, store_id, root, site, shared)
    except (OSError, ValueError, UnicodeError):
        problem = "its marker cannot be read"
    if problem is not None:
        raise OpError("root_claimed", "run root {} cannot be used: {}; change storage.root".format(root, problem))
    return {"root": root}


def _root_problem(configured, root):
    """Say why `storage.root` cannot serve two accounts; both must name the folder by its physical path."""
    physical = os.path.realpath(root)
    if configured is None:
        return "a site with [[account]] cannot use storage.resolver; set storage.root = {!r}".format(physical)
    if configured != physical:
        return "storage.root {!r} is not the physical path of the folder; set storage.root = {!r}".format(
            configured, physical
        )
    try:
        os.stat(physical)
    except PermissionError:
        # The lowest folder that can be looked up is the one that cannot be entered.
        closed = os.path.dirname(physical)
        while not os.path.isdir(closed):
            closed = os.path.dirname(closed)
        return "this account cannot enter {}, a folder above storage.root".format(closed)
    except OSError:
        pass
    quoted = shlex.quote(physical)
    if not os.path.isdir(physical):
        return "storage.root does not exist; set it up with: mkdir {0} && chgrp GROUP {0} && chmod 2775 {0}".format(
            quoted
        )
    if os.stat(physical).st_mode & 0o070 != 0o070:
        return "the group of storage.root lacks rwx; set it up with: chgrp GROUP {0} && chmod 2775 {0}".format(quoted)
    return None


def _scratch_problem(path, accounts, root):
    """Say why a scratch place cannot serve two accounts: each needs its own folder outside the shared root."""
    if path in RUN_SCRATCH_FORMS:
        return "is inside the run directory, which the other account may read"
    current = pwd.getpwuid(os.geteuid())
    root = os.path.realpath(root)
    seen = {}
    for name in accounts:
        try:
            entry = current if name == current.pw_name else pwd.getpwnam(name)
        except KeyError:
            return "cannot be checked, as the site knows no account {!r}".format(name)
        home = endpoint_home(current) if name == current.pw_name else entry.pw_dir
        place = os.path.realpath(layout.expand_place(path, home, entry.pw_name))
        if os.path.commonpath((root, place)) == root:
            return "lies in the shared root for account {!r}: {}".format(name, place)
        if place in seen:
            return "is the same folder for accounts {!r} and {!r}: {}; $USER in the path separates the accounts".format(
                seen[place], name, place
            )
        seen[place] = name
    return None


def shared_check(args, ctx):
    """Check, for a site with several accounts, the root and the scratch places as configured there."""
    try:
        return {
            "root": _root_problem(args["configured"], args["root"]),
            "scratch": {
                name: _scratch_problem(path, args["accounts"], args["root"]) for name, path in args["scratch"].items()
            },
        }
    except (OSError, ValueError) as exc:
        raise OpError("storage_resolution_failed", str(exc)) from exc


def _paths(args):
    root, project, snapshot, token = (args[k] for k in ("root", "project", "snapshot", "token"))
    if not isinstance(token, str) or re.fullmatch(r"[0-9a-f]{32}", token) is None:
        raise ValueError("invalid staging token")
    final = layout.snapshot_path(root, project, snapshot)
    parent = layout.snapshots_path(root, project)
    stage = os.path.join(parent, ".staging-" + token)
    return final, stage, os.path.join(parent, ".staging-tree-" + token)


def _verified(path, expected):
    try:
        return manifest.build_manifest(path) == manifest.normalize_manifest(expected)
    except (manifest.EndpointManifestError, OSError):
        return False


def _expected(args):
    expected = manifest.normalize_manifest(args["manifest"])
    if args["snapshot"].rsplit("-", 1)[-1] != manifest.manifest_digest(expected)[:12]:
        raise OpError("snapshot_mismatch", "snapshot name does not match the expected manifest digest")
    return expected


def _verify_published(path, expected):
    if not _verified(path, expected):
        raise OpError("snapshot_damaged", "published snapshot is damaged: {}; do not repair it in place".format(path))
    for parent, dirs, files in os.walk(path, followlinks=False):
        for item in [parent] + [os.path.join(parent, name) for name in dirs + files]:
            if not os.path.islink(item) and os.stat(item, follow_symlinks=False).st_mode & 0o222:
                raise OpError("snapshot_damaged", "published snapshot is writable: {}".format(item))


def _owner(stage, token):
    try:
        if os.path.islink(stage) or not os.path.isdir(stage):
            raise ValueError("invalid staging directory")
        descriptor = os.open(os.path.join(stage, "owner.json"), os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(descriptor, "r", encoding="utf-8") as source:
            owner = json.load(source)
    except (OSError, ValueError) as exc:
        raise OpError("staging_invalid", "staging owner record is missing or invalid") from exc
    if owner != {"schema": 1, "token": token} or os.path.islink(stage):
        raise OpError("staging_invalid", "staging owner record does not match")


def stage_prepare(args, ctx):
    """Claim the root and prepare the snapshot path for the chosen mover."""
    final, stage, tree = _paths(args)
    transfer = args.get("transfer", False)
    if type(transfer) is not bool:
        raise ValueError("transfer must be a boolean")
    if not transfer:
        expected = _expected(args)
    root = claim_root(args, ctx)["root"]
    shared = args.get("shared", False)
    project_dir = os.path.dirname(os.path.dirname(final))
    snapshots_dir = os.path.dirname(final)
    for directory in (project_dir, snapshots_dir):
        if os.path.islink(directory):
            raise OpError("staging_invalid", "project and snapshots directories must not be symlinks")
        if shared:
            layout.shared_directory(directory, os.stat(root).st_gid)
        else:
            os.makedirs(directory, exist_ok=True)
    if transfer:
        if os.path.lexists(final):
            if os.path.islink(final) or not os.path.isdir(final):
                raise OpError("staging_invalid", "snapshot is not a directory")
            # A transfer command publishes with the source's modes, which followed the workstation's umask up to 0.2.0.
            if os.stat(final).st_uid == os.geteuid():
                _readonly(final)
            return {"status": "present", "path": final}
        return {"status": "absent", "path": final}
    if os.path.lexists(final):
        _verify_published(final, expected)
        if os.path.lexists(stage):
            _owner(stage, args["token"])
            _discard(stage, tree)
        return {"status": "reused", "path": final}
    if not os.path.lexists(stage):
        initial = os.path.join(snapshots_dir, ".staging-init-" + secrets.token_hex(16))
        os.mkdir(initial, 0o700)
        try:
            with open(os.path.join(initial, "owner.json"), "x", encoding="utf-8") as out:
                json.dump({"schema": 1, "token": args["token"]}, out)
            try:
                _rename_no_replace(initial, stage)
            except FileExistsError:
                pass
        finally:
            if os.path.lexists(initial):
                _remove_tree(initial)
    _owner(stage, args["token"])
    try:
        os.mkdir(tree, 0o700)
    except FileExistsError:
        pass
    if os.path.islink(tree) or not os.path.isdir(tree):
        raise OpError("staging_invalid", "staging tree is missing or not a directory")
    return {"status": "staging", "path": tree}


def _readonly(tree):
    for parent, dirs, files in os.walk(tree, topdown=False, followlinks=False):
        for name in files:
            path = os.path.join(parent, name)
            if not os.path.islink(path):
                mode = os.stat(path, follow_symlinks=False).st_mode
                os.chmod(path, 0o555 if mode & 0o100 else 0o444)
        for name in dirs:
            path = os.path.join(parent, name)
            if not os.path.islink(path):
                os.chmod(path, 0o555)
    os.chmod(tree, 0o555)


# A filesystem without no-replace support (some NFS, Lustre or GPFS versions) answers with one of these.
_NO_EXCLUSIVE_RENAME = {errno.EINVAL, errno.ENOSYS, errno.ENOTSUP, getattr(errno, "EOPNOTSUPP", errno.ENOTSUP)}


def _posix_rename(source, destination):
    if os.name != "posix" or not stat.S_ISDIR(os.lstat(source).st_mode):
        raise OSError(errno.ENOTSUP, "fallback rename requires a POSIX directory", source)
    if os.path.lexists(destination):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), destination)
    # A destination created empty after this check can still be replaced by POSIX rename.
    try:
        os.rename(source, destination)
    except OSError as exc:
        # Systems differ in the error for an occupied destination (ENOTEMPTY, EEXIST, or EACCES
        # on macOS for a read-only one); an existing destination is always "already there".
        if os.path.lexists(destination):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), destination) from exc
        raise


def _rename_no_replace(source, destination):
    """Use an exclusive rename where available, or a checked POSIX directory rename."""
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform.startswith("linux") and hasattr(libc, "renameat2"):
        result = libc.renameat2(-100, os.fsencode(source), -100, os.fsencode(destination), 1)
    elif sys.platform == "darwin" and hasattr(libc, "renamex_np"):
        result = libc.renamex_np(os.fsencode(source), os.fsencode(destination), 4)
    else:
        _posix_rename(source, destination)
        return
    if result:
        error = ctypes.get_errno()
        if error in _NO_EXCLUSIVE_RENAME:
            _posix_rename(source, destination)
            return
        raise OSError(error, os.strerror(error), destination)


def _remove_tree(path):
    if not shutil.rmtree.avoids_symlink_attacks:
        raise OpError("staging_invalid", "safe directory removal is unavailable")

    def writable(fd):
        os.fchmod(fd, 0o700)
        with os.scandir(fd) as children:
            for child in children:
                if child.is_dir(follow_symlinks=False):
                    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
                    subdir = os.open(child.name, flags, dir_fd=fd)
                    try:
                        writable(subdir)
                    finally:
                        os.close(subdir)

    try:
        root_fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise OpError("staging_invalid", "refusing to remove a non-directory tree") from exc
    try:
        writable(root_fd)
    finally:
        os.close(root_fd)
    shutil.rmtree(path)


def _discard(stage, tree):
    for path in (tree, stage):
        if os.path.lexists(path):
            tomb = os.path.join(os.path.dirname(stage), ".tombstone-" + secrets.token_hex(16))
            _rename_no_replace(path, tomb)
            _remove_tree(tomb)


def stage_publish(args, ctx):
    """Verify and publish the caller's prepared tree without replacing another."""
    final, stage, tree = _paths(args)
    expected = _expected(args)
    claim_root(args, ctx)
    if os.path.lexists(final):
        _verify_published(final, expected)
        if os.path.lexists(stage):
            _owner(stage, args["token"])
            _discard(stage, tree)
        return {"status": "reused", "path": final}
    _owner(stage, args["token"])
    ctx.checkpoint("ep.stage.copied")
    if not _verified(tree, expected):
        raise OpError("snapshot_mismatch", "staging tree does not match the expected manifest")
    _readonly(tree)
    if not _verified(tree, expected):
        raise OpError("snapshot_mismatch", "staging tree changed during verification")
    try:
        _rename_no_replace(tree, final)
    except OSError as exc:
        if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY):
            raise
        _verify_published(final, expected)
        _discard(stage, tree)
        return {"status": "reused", "path": final}
    ctx.checkpoint("ep.stage.published")
    _discard(stage, tree)
    return {"status": "published", "path": final}


def stage_reset(args, ctx):
    """Remove only the caller's unpublished tree to restart a non-resumable copy."""
    final, stage, tree = _paths(args)
    claim_root(args, ctx)
    _owner(stage, args["token"])
    if os.path.lexists(final):
        _verify_published(final, _expected(args))
        _discard(stage, tree)
        return {"status": "reused", "path": final}
    if os.path.lexists(tree):
        tomb = os.path.join(os.path.dirname(tree), ".tombstone-" + secrets.token_hex(16))
        _rename_no_replace(tree, tomb)
        _remove_tree(tomb)
    os.mkdir(tree, 0o700)
    return {"status": "staging", "path": tree}


def stage_copy_state(args, ctx):
    """Check a partial tree and make it writable when a retry needs to update it."""
    _final, stage, tree = _paths(args)
    _owner(stage, args["token"])
    if _verified(tree, args["manifest"]):
        return {"verified": True}
    for parent, dirs, files in os.walk(tree, followlinks=False):
        os.chmod(parent, 0o700)
        for name in files:
            path = os.path.join(parent, name)
            if not os.path.islink(path):
                os.chmod(path, os.stat(path, follow_symlinks=False).st_mode | 0o600)
        for name in dirs:
            path = os.path.join(parent, name)
            if not os.path.islink(path):
                os.chmod(path, 0o700)
    return {"verified": False}


def stage_capabilities(args, ctx):
    return {"rsync": shutil.which("rsync") is not None}


class _SocketWriter:
    def __init__(self, channel):
        self.channel = channel

    def write(self, data):
        self.channel.sendall(data)
        return len(data)

    def flush(self):
        pass


def _inside(root, target):
    return os.path.commonpath((os.path.realpath(root), os.path.realpath(target))) == os.path.realpath(root)


def _parents_safe(root, relative):
    parent = root
    for part in relative.split("/")[:-1]:
        parent = os.path.join(parent, part)
        if os.path.islink(parent) or not os.path.isdir(parent):
            raise OpError("archive_invalid", "archive path has an unsafe parent: {}".format(relative))


def unpack_stream(stream, root):
    """Extract a tar stream, refusing duplicate or escaping paths and links."""
    seen = set()
    try:
        with tarfile.open(fileobj=stream, mode="r|") as tar:
            for member in tar:
                name = member.name
                parts = name.split("/")
                if not name or name.startswith("/") or any(part in ("", ".", "..") for part in parts):
                    raise OpError("archive_invalid", "invalid archive path {!r}".format(name))
                if name in seen or not (member.isdir() or member.isfile() or member.issym()):
                    raise OpError("archive_invalid", "duplicate or unsupported archive entry {!r}".format(name))
                seen.add(name)
                _parents_safe(root, name)
                target = os.path.join(root, *parts)
                if os.path.lexists(target):
                    raise OpError("archive_invalid", "archive entry already exists: {!r}".format(name))
                if member.isdir():
                    os.mkdir(target, 0o700)
                elif member.issym():
                    link = member.linkname
                    if (
                        not link
                        or os.path.isabs(link)
                        or not _inside(root, os.path.join(os.path.dirname(target), link))
                    ):
                        raise OpError("archive_invalid", "archive link escapes its root: {!r}".format(name))
                    os.symlink(link, target)
                else:
                    source = tar.extractfile(member)
                    if source is None:
                        raise OpError("archive_invalid", "archive file has no contents")
                    descriptor = os.open(
                        target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600
                    )
                    with source, os.fdopen(descriptor, "wb") as output:
                        shutil.copyfileobj(source, output)
                    os.chmod(target, 0o755 if member.mode & 0o100 else 0o644)
    except (tarfile.TarError, EOFError) as exc:
        raise OpError("archive_invalid", "invalid or truncated tar stream: {}".format(exc)) from exc


def pack_stream(stream, root, entries):
    """Send exactly the supplied manifest paths as a tar stream."""
    entries = manifest.normalize_manifest(entries)
    with tarfile.open(fileobj=stream, mode="w|") as tar:
        for entry in entries:
            name = entry["path"]
            _parents_safe(root, name)
            path = os.path.join(root, *name.split("/"))
            if os.path.islink(path):
                link = os.readlink(path)
                if os.path.isabs(link) or not _inside(root, os.path.join(os.path.dirname(path), link)):
                    raise OpError("archive_invalid", "source link escapes its root: {!r}".format(name))
            tar.add(path, arcname=name, recursive=False)


def stage_receive(args, ctx):
    """Replace this attempt's partial tree with a safely extracted tar stream."""
    channel = ctx.channel(args["channel_token"])
    try:
        result = stage_reset(args, ctx)
        if result["status"] != "staging":
            raise OpError("staging_invalid", "snapshot was published before stream reception")
        with channel.makefile("rb") as source:
            unpack_stream(source, result["path"])
    finally:
        channel.close()
    return {"status": "copied"}


def retrieval_send(args, ctx):
    """Send the selected output and log entries over the second channel."""
    root = layout.root_path(args["root"])
    entries = manifest.normalize_manifest(args["manifest"])
    if any(entry["path"].split("/", 1)[0] not in ("output", "logs") for entry in entries):
        raise OpError("archive_invalid", "retrieval selection must be inside output or logs")
    channel = ctx.channel(args["channel_token"])
    try:
        pack_stream(_SocketWriter(channel), root, entries)
    finally:
        channel.close()
    return {"status": "sent"}


def snapshot_remove(args, ctx):
    """Tombstone one explicitly selected snapshot and finish an interrupted removal."""
    final, _stage, _tree = _paths(args)
    claim_root(args, ctx)
    tomb = os.path.join(os.path.dirname(final), ".tombstone-" + args["token"])
    if os.path.lexists(final) and not os.path.lexists(tomb):
        if os.path.islink(final) or not os.path.isdir(final):
            raise OpError("staging_invalid", "snapshot is not a directory")
        _rename_no_replace(final, tomb)
        ctx.checkpoint("ep.tombstoned")
    if os.path.lexists(tomb):
        _remove_tree(tomb)
    return {"status": "removed", "path": final, "replacement_present": os.path.lexists(final)}


OPS = {
    "claim_root": claim_root,
    "shared_check": shared_check,
    "stage_prepare": stage_prepare,
    "stage_publish": stage_publish,
    "stage_reset": stage_reset,
    "stage_receive": stage_receive,
    "stage_copy_state": stage_copy_state,
    "stage_capabilities": stage_capabilities,
    "retrieval_send": retrieval_send,
    "snapshot_remove": snapshot_remove,
}
