# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Inspect and remove only frozen, checked cleanup targets."""

from contextlib import ExitStack, contextmanager
import fcntl
import hashlib
import json
import os
import re
import stat
import subprocess
import sys

from . import layout, launcher, reconcile
from .server import OpError

_DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_STAGE = re.compile(r"\.staging-(tree-)?([0-9a-f]{32})")
_ATTEMPT = re.compile(r"[A-Za-z0-9_.-]+\.r[0-9]+")


def _absolute(path):
    if not isinstance(path, str) or not path.startswith("/") or os.path.normpath(path) != path or path.startswith("//"):
        raise ValueError("cleanup requires canonical absolute paths")
    return path


@contextmanager
def _directory(path, *, parent=None):
    fd = os.open("/", _DIR) if parent is None else os.dup(parent)
    try:
        for leaf in path.split("/"):
            if leaf:
                child = os.open(leaf, _DIR, dir_fd=fd)
                os.close(fd)
                fd = child
        yield fd
    finally:
        os.close(fd)


class _Root:
    def __init__(self, path, resolved, fd):
        self.path = path
        self.resolved = resolved
        self.fd = fd

    def relative(self, path):
        path = _absolute(path)
        if os.path.commonpath((self.path, path)) != self.path:
            raise ValueError("cleanup target is outside its root: " + path)
        return path[len(self.path) :].lstrip("/")

    def directory(self, path):
        return _directory(self.relative(path), parent=self.fd)

    def physical_path(self, path):
        return os.path.join(self.resolved, self.relative(path))


@contextmanager
def _open_root(path):
    # Follow configuration symlinks only up to the root. Pin that directory for the entire walk below it.
    resolved = os.path.realpath(_absolute(path))
    with _directory(resolved) as fd:
        if not os.path.samestat(os.fstat(fd), os.stat(path)):
            raise ValueError("cleanup root changed: " + path)
        yield _Root(path, resolved, fd)


def _status(parent, leaf):
    try:
        return os.stat(leaf, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None


def _identity(info):
    if info is None:
        return None
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("cleanup target is not a directory")
    return [info.st_dev, info.st_ino]


def _read_json(parent, leaf):
    return json.loads(reconcile._read_file(parent, leaf, reconcile._MAX_RECEIPT))


def _claim(fd, store_id):
    if _read_json(fd, ".rrun-root") != {"schema": 1, "store_id": store_id}:
        raise ValueError("run root is not claimed by this store")


def _walk(fd, device):
    """Count regular-file bytes and check every directory without following symlinks."""
    size = 0
    with os.scandir(fd) as entries:
        for entry in entries:
            info = entry.stat(follow_symlinks=False)
            if info.st_dev != device:
                raise ValueError("cleanup target crosses a filesystem boundary")
            if stat.S_ISDIR(info.st_mode):
                child = os.open(entry.name, _DIR, dir_fd=fd)
                try:
                    if not os.path.samestat(info, os.fstat(child)):
                        raise ValueError("cleanup directory changed")
                    size += _walk(child, device)
                finally:
                    os.close(child)
            elif stat.S_ISREG(info.st_mode):
                size += info.st_size
    return size


def _size(parent, leaf, path, expected):
    info = _status(parent, leaf)
    if not info or _identity(info) != expected:
        raise ValueError("cleanup target changed: " + path)
    if info.st_dev != os.fstat(parent).st_dev or (sys.platform.startswith("linux") and launcher._mounts_inside(path)):
        raise ValueError("cleanup target contains a mount: " + path)
    fd = os.open(leaf, _DIR, dir_fd=parent)
    try:
        if not os.path.samestat(info, os.fstat(fd)):
            raise ValueError("cleanup target changed: " + path)
        return _walk(fd, info.st_dev)
    finally:
        os.close(fd)


def _target(kind, path, root, scratch=None, *, opened=None):
    path, root = _absolute(path), _absolute(root)
    if path == root or os.path.commonpath((root, path)) != root:
        raise ValueError("cleanup target is outside its root: " + path)
    identity, size = None, 0
    try:
        with ExitStack() as stack:
            opened = opened or stack.enter_context(_open_root(root))
            with opened.directory(os.path.dirname(path)) as parent:
                leaf = os.path.basename(path)
                identity = _identity(_status(parent, leaf))
                if identity is not None:
                    size = _size(parent, leaf, opened.physical_path(path), identity)
    except FileNotFoundError:
        # An absent ancestor makes the target absent too.
        if identity is not None:
            raise
    return {"kind": kind, "path": path, "root": root, "identity": identity, "size": size, "scratch": scratch}


def _staging(args, opened):
    root = args["root"]
    directory = layout.snapshots_path(root, args["project"])
    known = set(args["stage_tokens"])
    with opened.directory(directory) as fd:
        for leaf in sorted(os.listdir(fd)):
            match = _STAGE.fullmatch(leaf)
            if match is None or match[1] or match[2] in known:
                continue
            token = match[2]
            if not stat.S_ISDIR(_status(fd, leaf).st_mode):
                raise ValueError("orphan staging owner is not a directory")
            owner = os.open(leaf, _DIR, dir_fd=fd)
            try:
                if _read_json(owner, "owner.json") != {"schema": 1, "token": token}:
                    raise ValueError("orphan staging owner record does not match")
            finally:
                os.close(owner)
            tree = ".staging-tree-" + token
            if _status(fd, tree) is not None:
                yield _target("snapshot", os.path.join(directory, tree), root, opened=opened)
            yield _target("snapshot", os.path.join(directory, leaf), root, opened=opened)


def _scratch(args, inspected, state):
    targets, issues = [], []
    recovery = args["recovery"]
    for item in inspected["cleanup"]:
        attempt = item["attempt"]
        try:
            if _ATTEMPT.fullmatch(attempt) is None or "error" in item:
                raise ValueError(item.get("error", "invalid attempt identity"))
            receipt = item["receipt"]
            if receipt.get("state") == "pending" and "scratch_path" in receipt and receipt["scratch_path"] is None:
                # A failed mkdir can leave an owner record for a directory that never existed.
                try:
                    owner = _scratch_owner(args, state, attempt)
                except FileNotFoundError:
                    continue
                candidate = _scratch_target(
                    args, inspected, attempt, {**receipt, "scratch_path": owner.get("scratch_path")}
                )
                if candidate["kind"] == "node_local_scratch":
                    raise ValueError("node-local scratch needs a completed reconcile recovery receipt")
                if candidate["identity"] is not None:
                    raise ValueError("scratch exists without its recorded cleanup path")
                continue
            target = _scratch_target(args, inspected, attempt, receipt)
            targets.append(target)
            _scratch_proof(args, inspected, state, target, recovery)
        except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as exc:
            issues.append("{}: {}".format(attempt, exc))
    # Inspection includes an error for each owner record without a cleanup receipt.
    # An attempt marker on its own does not identify a scratch target.
    return targets, issues


def _scratch_target(args, inspected, attempt, receipt):
    root = inspected["scratch_root"]
    path = receipt.get("scratch_path")
    node = inspected["node_local"]
    status = receipt.get("state")
    if (
        node is None
        or not isinstance(root, str)
        or not isinstance(path, str)
        or os.path.dirname(path) != root
        or not os.path.basename(path).startswith("rrun-")
        or (node and root != args["node_scratch"])
        or (not node and root != args["shared_scratch"])
    ):
        raise ValueError("scratch location differs from the frozen run or site")
    proof = {"attempt": attempt, "state": status, "evidence": receipt.get("evidence"), "owner": None}
    if node:
        return {
            "kind": "node_local_scratch",
            "root": _absolute(root),
            "path": _absolute(path),
            "identity": None,
            "size": 0 if status == "removed" else None,
            "scratch": proof,
        }
    return _target("scratch_place", path, root, proof)


def _scratch_owner(args, state, attempt, path=None):
    owner = _read_json(state, "scratch_owner." + attempt + ".json")
    if (
        not isinstance(owner, dict)
        or owner.get("schema") != 1
        or owner.get("run_id") != args["run_id"]
        or owner.get("attempt") != attempt
        or (path is not None and owner.get("scratch_path") != path)
        or owner.get("job") != attempt.split(".", 1)[0]
    ):
        raise ValueError("outside scratch owner record differs")
    return owner


def _scratch_proof(args, inspected, state, target, recovery):
    proof = target["scratch"]
    path, attempt = target["path"], proof["attempt"]
    if proof["state"] == "removed":
        if not isinstance(proof["evidence"], dict) or not proof["evidence"]:
            raise ValueError("scratch removal receipt has no evidence")
        if target["identity"] is not None:
            raise ValueError("scratch exists despite its removal receipt")
        return
    if proof["state"] != "pending":
        raise ValueError("invalid scratch cleanup receipt")
    if target["kind"] == "node_local_scratch":
        raise ValueError("node-local scratch needs a completed reconcile recovery receipt")

    owner = _scratch_owner(args, state, attempt, path)
    proof["owner"] = owner
    if target["identity"] is None:
        raise ValueError("pending scratch is absent without a removal receipt")
    with _open_root(target["root"]) as root, root.directory(path) as fd:
        if _identity(os.fstat(fd)) != target["identity"] or _read_json(fd, ".rrun-owner.json") != owner:
            raise ValueError("inside and outside scratch owner records differ")
        _check_scratch(root.physical_path(path))
    if args["attested"]:
        return
    if inspected["driver"] == "slurm":
        proof["evidence"] = reconcile._slurm_evidence(recovery, state, attempt, owner)
    elif inspected["driver"] == "direct":
        proof["evidence"] = reconcile._direct_evidence(recovery, attempt, owner)
    else:
        raise ValueError("scheduler cannot confirm scratch recovery")


def _check_scratch(path):
    if sys.platform.startswith("linux"):
        reconcile._check_scratch(path, path)
    else:
        # Refuse child owners, transfer markers, symlinks and mounts on other platforms too.
        for directory, dirs, files in os.walk(path, followlinks=False, onerror=_raise):
            for name in dirs + files:
                if name == ".xfer-owner" or (name == ".rrun-owner.json" and directory != path):
                    raise ValueError("scratch contains an open child or transfer")
                item = os.path.join(directory, name)
                if os.path.islink(item) or os.path.ismount(item):
                    raise ValueError("scratch contains a symlink or mount")


def _raise(error):
    raise error


def inspect(args, ctx):
    """Read site targets, sizes, and scratch evidence without changing the site."""
    with _open_root(args["root"]) as opened:
        _claim(opened.fd, args["store_id"])
        return _inspect(args, ctx, opened)


def _inspect(args, ctx, opened):
    root = opened.path
    directory = args["run_directory"]
    if directory != layout.run_path(root, args["project"], args["run_id"].split("/")[-1]):
        raise OpError("clean_target_unsafe", "run directory differs from its registered layout")
    targets = [_target("run_directory", directory, root, opened=opened)]
    issues = []
    if targets[0]["identity"] is None:
        issues.append("run directory is absent and scratch evidence is unavailable")
    else:
        with opened.directory(directory) as fd:
            if _identity(os.fstat(fd)) != targets[0]["identity"]:
                raise OpError("clean_target_unsafe", "run directory changed during cleanup inspection")
            launch = _read_json(fd, "launch.json")
            if launch.get("run_id") != args["run_id"] or launch.get("dir_run") != directory:
                raise OpError("clean_target_unsafe", "launch record differs from the run")
            if launch.get("driver") != args["driver"]:
                raise OpError("clean_target_unsafe", "configured scheduler differs from the frozen launch")
            inspected = reconcile.inspect_state({"run_directory": opened.physical_path(directory)}, ctx)
        with opened.directory(os.path.join(directory, "state")) as state:
            if args.get("discard_unsealed") and any(reconcile._RECEIPT.fullmatch(name) for name in os.listdir(state)):
                raise OpError("clean_discard_unsealed_unavailable", "a seal receipt exists at the site")
            scratch, issues = _scratch(args, inspected, state)
            targets.extend(scratch)
            issues.extend(_reconcile_writers(args, inspected, state))
    if args["snapshot"]:
        targets.append(_target("snapshot", args["snapshot"], root, opened=opened))
    try:
        targets.extend(_staging(args, opened))
    except FileNotFoundError:
        # No snapshots directory means no staging targets.
        if os.path.lexists(opened.physical_path(layout.snapshots_path(root, args["project"]))):
            raise
    return {"targets": targets, "scratch_issues": issues}


def _reconcile_writers(args, inspected, state):
    for item in inspected["seal_submissions"]:
        if item["name"] not in args["job_names"]:
            yield "unregistered seal submission " + item["name"]
    for name in os.listdir(state):
        match = re.fullmatch(r"(reconcile\.rrun-clean-[a-f0-9]{12})\.started", name)
        if match:
            try:
                job_id = reconcile._read_file(state, match[1] + ".id", 64).decode().strip()
                if re.fullmatch(r"[0-9]+(?:;[A-Za-z0-9_.-]+)?", job_id) is None:
                    raise ValueError("invalid node recovery job ID")
                status = reconcile._node_job_status(args["recovery"], job_id)
                if not status.startswith("node recovery job ended "):
                    yield status
            except (OSError, ValueError) as exc:
                yield "node recovery job is unconfirmed: {}".format(exc)


def _tombstone(run_id, path):
    key = hashlib.sha256((run_id + "\0" + path).encode()).hexdigest()
    return ".tombstone-" + key


def _preflight(stack, run_id, target, state, opened):
    path, root = _absolute(target["path"]), _absolute(target["root"])
    if path == root or os.path.commonpath((root, path)) != root:
        raise ValueError("cleanup target is outside its root: " + path)
    if target["kind"] == "node_local_scratch":
        if target["identity"] is not None or target["scratch"]["state"] != "removed":
            raise ValueError("node-local scratch has no removal receipt")
        return None
    leaf, tomb = os.path.basename(path), _tombstone(run_id, path)
    try:
        if target["kind"] == "scratch_place":
            opened = stack.enter_context(_open_root(root))
        elif root != opened.path:
            raise ValueError("cleanup target differs from the claimed run root: " + path)
        parent = stack.enter_context(opened.directory(os.path.dirname(path)))
    except FileNotFoundError:
        return None
    original = _identity(_status(parent, leaf))
    moved = _identity(_status(parent, tomb))
    if original is not None and moved is not None:
        raise ValueError("original target reappeared beside its tombstone: " + path)
    identity = original or moved
    if identity is None:
        return parent, leaf, tomb, None, None, False
    if identity != target["identity"] or target["state"] != "planned":
        raise ValueError("cleanup target was replaced or reappeared: " + path)
    selected = leaf if original is not None else tomb
    selected_path = os.path.join(os.path.dirname(path), selected)
    physical_path = opened.physical_path(selected_path)
    _size(parent, selected, physical_path, identity)
    scratch = target["kind"] == "scratch_place"
    if scratch:
        _preflight_scratch(target, state, parent, selected, physical_path, tomb=original is None)
    return parent, leaf, tomb, selected, identity, scratch


def _preflight_scratch(target, state, parent, leaf, path, *, tomb):
    proof = target["scratch"]
    owner = proof["owner"]
    if state is None or not owner or _read_json(state, "scratch_owner." + proof["attempt"] + ".json") != owner:
        raise ValueError("outside scratch owner changed: " + path)
    with _directory(leaf, parent=parent) as fd:
        if not (tomb and not os.listdir(fd)) and _read_json(fd, ".rrun-owner.json") != owner:
            raise ValueError("inside scratch owner changed: " + path)
    _check_scratch(path)


def _remove(parent, name, identity, keep_owner=False):
    fd = os.open(name, _DIR, dir_fd=parent)
    try:
        if _identity(os.fstat(fd)) != identity:
            raise ValueError("cleanup directory changed during removal")
        os.fchmod(fd, 0o700)
        with os.scandir(fd) as entries:
            for entry in entries:
                if keep_owner and entry.name == ".rrun-owner.json":
                    continue
                info = entry.stat(follow_symlinks=False)
                if info.st_dev != identity[0]:
                    raise ValueError("cleanup directory crosses a filesystem boundary")
                if stat.S_ISDIR(info.st_mode):
                    _remove(fd, entry.name, _identity(info))
                else:
                    os.unlink(entry.name, dir_fd=fd)
        if _identity(_status(parent, name)) != identity:
            raise ValueError("cleanup directory moved during removal")
        if keep_owner and _status(fd, ".rrun-owner.json") is not None:
            if os.listdir(fd) != [".rrun-owner.json"]:
                raise ValueError("scratch contents changed during removal")
            os.unlink(".rrun-owner.json", dir_fd=fd)
    finally:
        os.close(fd)
    os.rmdir(name, dir_fd=parent)


def _move_to_tombstone(entry, ctx):
    if entry is None:
        return
    parent, leaf, tomb, selected, identity, _ = entry
    if selected == leaf:
        if _identity(_status(parent, leaf)) != identity or _status(parent, tomb) is not None:
            raise ValueError("cleanup target changed before tombstoning")
        os.rename(leaf, tomb, src_dir_fd=parent, dst_dir_fd=parent)
        ctx.checkpoint("ep.tombstoned")


def _delete(entry):
    if entry is None:
        return
    parent, _, tomb, selected, identity, scratch = entry
    if selected is not None:
        _remove(parent, tomb, identity, keep_owner=scratch)


def _verify_absent(entry):
    if entry is not None:
        parent, leaf, tomb, _, _, _ = entry
        if _status(parent, leaf) is not None or _status(parent, tomb) is not None:
            raise ValueError("cleanup could not verify absence: " + leaf)


def _run_state(stack, run_id, targets, opened, *, lock):
    run = next((target for target in targets if target["kind"] == "run_directory"), None)
    if run is None:
        return None
    path = run["path"]
    tomb = os.path.join(os.path.dirname(path), _tombstone(run_id, path))
    for directory in (path, tomb):
        try:
            state = stack.enter_context(opened.directory(os.path.join(directory, "state")))
        except FileNotFoundError:
            continue
        if lock:
            try:
                fd = os.open("submit.lock", os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=state)
            except FileNotFoundError:
                return state
            stack.callback(os.close, fd)
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError("run submission lock is not a regular file")
            fcntl.flock(fd, fcntl.LOCK_EX)
        return state
    return None


def apply(args, ctx, *, plan=False):
    """Preflight the reservation in full, then tombstone and verify its targets."""
    with ExitStack() as stack, ExitStack() as run_state:
        opened = stack.enter_context(_open_root(args["root"]))
        _claim(opened.fd, args["store_id"])
        if not plan:
            fcntl.flock(opened.fd, fcntl.LOCK_EX)
        # Keep the outside owner record available until scratch removal has completed.
        targets = sorted(args["targets"], key=lambda target: target["kind"] == "run_directory")
        state = _run_state(run_state, args["run_id"], targets, opened, lock=not plan)
        entries = [_preflight(stack, args["run_id"], target, state, opened) for target in targets]
        if not plan:
            for target, entry in zip(targets, entries):
                _move_to_tombstone(entry, ctx)
                if target["kind"] == "run_directory":
                    # NFS retains an unlinked lock file until the last open descriptor closes.
                    run_state.close()
                _delete(entry)
            for entry in entries:
                _verify_absent(entry)
    return {"target_ids": sorted(target["target_id"] for target in args["targets"])}


def _checked(op):
    def run(args, ctx):
        try:
            return op(args, ctx)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise OpError("clean_target_unsafe", str(exc)) from exc

    return run


def preflight(args, ctx):
    return apply(args, ctx, plan=True)


OPS = {"clean_inspect": _checked(inspect), "clean_apply": _checked(apply), "clean_preflight": _checked(preflight)}
