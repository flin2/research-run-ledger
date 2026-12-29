# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Inspect and remove only frozen, checked cleanup targets."""

from contextlib import ExitStack, contextmanager
import fcntl
import hashlib
import json
import os
import pwd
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


def _claim(fd, args):
    # A root claimed for one account holds only runs from before the site had several, which may still be removed.
    marker = _read_json(fd, ".rrun-root")
    problem = layout.marker_problem(marker, args["store_id"], args["root"], args.get("site"), False)
    if problem is not None:
        raise ValueError("run root {} cannot be used: {}".format(args["root"], problem))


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
            info = _status(fd, leaf)
            # Another account's copy is its own to finish, and its staging folder is not readable here.
            if info.st_uid != os.geteuid():
                continue
            if not stat.S_ISDIR(info.st_mode):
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
            if receipt.get("state") == "not_created":
                continue
            interrupted = (
                receipt.get("state") == "pending" and "scratch_path" in receipt and receipt["scratch_path"] is None
            )
            if interrupted:
                # The job ended while it created the folder; without an owner record there was none to create.
                try:
                    owner = _scratch_owner(args, state, attempt)
                except FileNotFoundError:
                    continue
                receipt = {**receipt, "scratch_path": owner.get("scratch_path")}
            target = _scratch_target(args, inspected, attempt, receipt)
            if interrupted and target["kind"] == "scratch_place" and target["identity"] is None:
                reconcile.check_above(target["root"])
                continue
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
        or not launcher.is_attempt_scratch(path, root, attempt, args["run_directory"])
        # A node's place comes from the run's launch file alone; a shared one must also be the stored place.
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
    try:
        owner = _scratch_owner(args, state, attempt, path)
    except FileNotFoundError:
        # Launchers up to 0.2.0 removed the record after the folder and before they wrote the receipt.
        owner = None
    if target["kind"] == "node_local_scratch":
        # Without a record no node is left to ask; where the scheduler can confirm the attempt, reconcile does it.
        if owner is not None or not args["attested"] or os.path.lexists(path):
            raise ValueError("node-local scratch needs a completed reconcile recovery receipt")
    elif target["identity"] is None:
        reconcile.check_above(target["root"])
    else:
        if owner is None:
            raise ValueError("scratch exists but its outside owner record is missing")
        with _open_root(target["root"]) as root, root.directory(path) as fd:
            if _identity(os.fstat(fd)) != target["identity"]:
                raise ValueError("scratch target changed: " + path)
            reconcile._check_inside(fd, owner)
            _check_scratch(root.physical_path(path))
    proof["owner"] = owner
    _confirm_over(args, inspected, state, proof, recovery)
    if target["identity"] is None:
        # Nothing is left to remove: the plan lists the folder as removed, on the evidence that the attempt is over.
        proof["state"], target["size"] = "removed", 0


def _confirm_over(args, inspected, state, proof, recovery):
    attempt, owner = proof["attempt"], proof["owner"]
    if args["attested"]:
        proof["evidence"] = {"mechanism": "attestation"}
    elif inspected["driver"] == "slurm":
        proof["evidence"] = reconcile._slurm_evidence(recovery, state, attempt, owner)
    elif inspected["driver"] == "direct":
        proof["evidence"] = reconcile._direct_evidence(recovery, attempt, owner)
    else:
        raise ValueError("scheduler cannot confirm scratch recovery")


def _check_scratch(path):
    if sys.platform.startswith("linux"):
        reconcile._check_scratch(path, path)
    else:
        # Refuse child owners, transfer markers and mounts on other platforms too.
        for directory, dirs, files in os.walk(path, followlinks=False, onerror=_raise):
            for name in dirs + files:
                if name == ".xfer-owner" or (name == ".rrun-owner.json" and directory != path):
                    raise ValueError("scratch contains an open child or transfer")
                item = os.path.join(directory, name)
                if os.path.ismount(item):
                    raise ValueError("scratch contains a mount point")


def _raise(error):
    raise error


def inspect(args, ctx):
    """Read site targets, sizes, and scratch evidence without changing the site."""
    with _open_root(args["root"]) as opened:
        _claim(opened.fd, args)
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
            # A run's own scratch is counted once, not also as part of the run directory.
            targets[0]["size"] -= sum(
                target["size"] or 0
                for target in scratch
                if os.path.commonpath((directory, target["path"])) == directory
            )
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
    # A recovery job's last write is its attempt's receipt, so a settled one needs no word from the scheduler.
    settled = {
        "reconcile." + reconcile.node_job_name(item["attempt"])
        for item in inspected["cleanup"]
        if item.get("receipt", {}).get("state") in ("removed", "not_created")
    }
    for item in inspected["seal_submissions"]:
        # No job of an abandoned run that passed the site check is left, so an unrecorded seal job writes nothing more.
        if item["name"] not in args["job_names"] and not args["recovery"].get("abandoned"):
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
            except FileNotFoundError as exc:
                # The connection broke before the ID of an accepted job was written.
                if match[1] not in settled:
                    yield "node recovery job is unconfirmed: {}".format(exc)
            except (OSError, ValueError) as exc:
                yield "node recovery job is unconfirmed: {}".format(exc)


def _tombstone(run_id, path):
    key = hashlib.sha256((run_id + "\0" + path).encode()).hexdigest()
    return ".tombstone-" + key


def _parent(stack, parents, target, opened):
    """Open the folder above a target once for all targets that share it, since an array can have many attempts."""
    root, above = target["root"], os.path.dirname(target["path"])
    if (root, above) not in parents:
        if target["kind"] == "scratch_place":
            opened = stack.enter_context(_open_root(root))
        elif root != opened.path:
            raise ValueError("cleanup target differs from the claimed run root: " + target["path"])
        parents[root, above] = opened, stack.enter_context(opened.directory(above))
    return parents[root, above]


def _preflight(stack, parents, run_id, target, state, opened, run_present):
    path, root = _absolute(target["path"]), _absolute(target["root"])
    if path == root or os.path.commonpath((root, path)) != root:
        raise ValueError("cleanup target is outside its root: " + path)
    if target["kind"] == "node_local_scratch":
        if target["identity"] is not None or target["scratch"]["state"] != "removed":
            raise ValueError("node-local scratch has no removal receipt")
        return None
    leaf, tomb = os.path.basename(path), _tombstone(run_id, path)
    try:
        opened, parent = _parent(stack, parents, target, opened)
    except FileNotFoundError:
        # The run folder is removed after all scratch, so without it a missing place says nothing.
        if run_present and target["kind"] == "scratch_place" and target["identity"] is not None:
            reconcile.check_above(root)
            raise
        return None
    original = _identity(_status(parent, leaf))
    moved = _identity(_status(parent, tomb))
    if original is not None and moved is not None:
        raise ValueError("original target reappeared beside its tombstone: " + path)
    identity = original or moved
    if identity is None:
        return parent, leaf, tomb, None, None, False
    # A reservation outlives its session, and a network file system has another device number on each login node.
    if target["identity"] is None or identity[1] != target["identity"][1] or target["state"] != "planned":
        raise ValueError("cleanup target was replaced or reappeared: " + path)
    selected = leaf if original is not None else tomb
    selected_path = os.path.join(os.path.dirname(path), selected)
    physical_path = opened.physical_path(selected_path)
    _size(parent, selected, physical_path, identity)
    scratch = target["kind"] == "scratch_place"
    if scratch:
        _preflight_scratch(target, state, parent, selected, physical_path)
    return parent, leaf, tomb, selected, identity, scratch


def _preflight_scratch(target, state, parent, leaf, path):
    proof = target["scratch"]
    owner = proof["owner"]
    if state is None or not owner or _read_json(state, "scratch_owner." + proof["attempt"] + ".json") != owner:
        raise ValueError("outside scratch owner changed: " + path)
    with _directory(leaf, parent=parent) as fd:
        reconcile._check_inside(fd, owner)
    _check_scratch(path)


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
        launcher.remove_folder(parent, tomb, identity, keep_owner=scratch)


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
        _claim(opened.fd, args)
        if not plan:
            fcntl.flock(opened.fd, fcntl.LOCK_EX)
        # Keep the outside owner record available until scratch removal has completed.
        targets = sorted(args["targets"], key=lambda target: target["kind"] == "run_directory")
        state = _run_state(run_state, args["run_id"], targets, opened, lock=not plan)
        run_present = any(
            target["kind"] == "run_directory" and os.path.isdir(opened.physical_path(target["path"]))
            for target in targets
        )
        parents = {}
        entries = [_preflight(stack, parents, args["run_id"], target, state, opened, run_present) for target in targets]
        if not plan:
            for target, entry in zip(targets, entries):
                _move_to_tombstone(entry, ctx)
                if target["kind"] == "run_directory":
                    # NFS retains an unlinked lock file until the last open descriptor closes.
                    run_state.close()
                _delete(entry)
                # Checked at once: a run's own scratch lies inside the run directory, which is removed after it.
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


def owner(args, ctx):
    """Name who owns a snapshot's folder, or its tombstone after a removal that was cut short; None when gone."""
    path = _absolute(args["path"])
    with _open_root(args["root"]) as opened:
        _claim(opened.fd, args)
        # A schema 1 marker means that only one account ever placed anything here.
        if _read_json(opened.fd, ".rrun-root")["schema"] == 1:
            return {"owner": None}
        try:
            with opened.directory(os.path.dirname(path)) as parent:
                info = _status(parent, os.path.basename(path)) or _status(parent, _tombstone(args["run_id"], path))
        except FileNotFoundError:
            info = None
    if info is None:
        return {"owner": None}
    try:
        return {"owner": pwd.getpwuid(info.st_uid).pw_name}
    except KeyError:
        return {"owner": str(info.st_uid)}


OPS = {
    "clean_inspect": _checked(inspect),
    "clean_apply": _checked(apply),
    "clean_preflight": _checked(preflight),
    "clean_owner": _checked(owner),
}
