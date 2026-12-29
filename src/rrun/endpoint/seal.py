# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Seal the output and log trees on a Python 3.8 site."""

import datetime
import fnmatch
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

try:
    from . import manifest
except ImportError:
    import manifest


class SealError(Exception):
    """A seal could not safely be made."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def match_pattern(pattern, path):
    """Apply the ledger's component-wise glob rule."""
    pattern = [p for p in pattern.strip("/").split("/") if p not in ("", ".")]
    path = [p for p in path.strip("/").split("/") if p not in ("", ".")]

    def match(i, j):
        if i == len(pattern):
            return j == len(path)
        if pattern[i] == "**":
            return any(match(i + 1, k) for k in range(j, len(path) + 1))
        return j < len(path) and fnmatch.fnmatchcase(path[j], pattern[i]) and match(i + 1, j + 1)

    return match(0, 0)


def _time():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _entries(root):
    entries = []
    for name in ("output", "logs"):
        path = root / name
        if not path.is_dir() or path.is_symlink():
            raise SealError("seal_tree_changed", "missing or invalid tree: " + name)
        entries.append({"path": name, "type": "dir"})
        for item in manifest.build_manifest(path):
            entries.append(dict(item, path=name + "/" + item["path"]))
    return manifest.normalize_manifest(entries)


def _snapshot(root):
    """Record filesystem evidence without following symlinks or using a clock."""
    snapshot = {}
    try:
        for name in ("output", "logs"):
            top = root / name
            pending = [top]
            while pending:
                path = pending.pop()
                info = path.lstat()
                relative = path.relative_to(root).as_posix()
                kind = stat.S_IFMT(info.st_mode)
                if path == top and not stat.S_ISDIR(info.st_mode):
                    raise SealError("seal_tree_changed", "missing or invalid tree: " + name)
                target = os.readlink(path) if stat.S_ISLNK(info.st_mode) else None
                snapshot[relative] = (
                    kind,
                    info.st_size,
                    info.st_mtime_ns,
                    info.st_ctime_ns,
                    info.st_ino,
                    info.st_dev,
                    info.st_mode & 0o100,
                    target,
                )
                if stat.S_ISDIR(info.st_mode):
                    pending.extend(path.iterdir())
    except OSError as exc:
        raise SealError("seal_tree_changed", "cannot scan output trees: {}".format(exc)) from exc
    return snapshot


def _share_entry(fd, gid):
    """Give an open file or folder the root's group and group read, changing only what differs."""
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode) and not stat.S_ISREG(info.st_mode):
        return
    if info.st_gid != gid:
        os.fchown(fd, -1, gid)
        info = os.fstat(fd)
    mode = stat.S_IMODE(info.st_mode)
    wanted = mode | stat.S_IRGRP
    if stat.S_ISDIR(info.st_mode) or mode & stat.S_IXUSR:
        wanted |= stat.S_IXGRP
    if wanted != mode:
        os.fchmod(fd, wanted)


def _share(root, report):
    """Let the other account of a shared root read what the run left, without following a link.

    Best effort: a failure is reported and never fails the run or its seal.
    """
    gid = os.stat(str(root)).st_gid

    def failed(exc):
        if not isinstance(exc, FileNotFoundError):
            report("seal: cannot share with the group: {}".format(exc))

    for name in ("output", "logs", "checkpoint"):
        top = str(root / name)
        if os.path.islink(top):
            continue
        try:
            for _parent, _folders, files, folder in os.fwalk(top, onerror=failed, follow_symlinks=False):
                try:
                    _share_entry(folder, gid)
                except OSError as exc:
                    failed(exc)
                for leaf in files:
                    try:
                        if not stat.S_ISREG(os.stat(leaf, dir_fd=folder, follow_symlinks=False).st_mode):
                            continue
                        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
                        try:
                            _share_entry(fd, gid)
                        finally:
                            os.close(fd)
                    except OSError as exc:
                        failed(exc)
        except OSError as exc:
            failed(exc)


def _report(message):
    print(message, flush=True)


def seal(run_dir, seal_job=None, report=_report):
    """Write a digest-named manifest and an exclusive numbered seal receipt."""
    started_at = _time()
    root = Path(run_dir)
    data = json.loads((root / "launch.json").read_text(encoding="utf-8"))
    patterns = []
    for pattern in data["expect"]:
        pattern = pattern.strip()
        while pattern.startswith("./"):
            pattern = pattern[2:]
        patterns.append(pattern)
    # Before the evidence below is taken, as sharing changes modes and change times.
    if data.get("shared_group"):
        _share(root, report)
    before = _snapshot(root)
    try:
        entries = _entries(root)
    except (OSError, manifest.EndpointManifestError) as exc:
        if before != _snapshot(root):
            raise SealError("seal_tree_changed", "output trees changed during seal") from exc
        raise
    after = _snapshot(root)
    if before != after or set(before) != {entry["path"] for entry in entries}:
        raise SealError("seal_tree_changed", "output trees changed during seal")
    unmet = [p for p in patterns if not any(match_pattern(p, e["path"]) for e in entries)]
    result = "none" if not patterns else "unmet" if unmet else "met"
    digest = manifest.manifest_digest(entries)
    encoded = manifest.encode_manifest(entries)
    state = root / "state"
    filename = digest + ".jsonl.gz"
    destination = state / filename
    fd, temporary = tempfile.mkstemp(prefix=".manifest-", dir=str(state))
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, destination)
        except FileExistsError:
            if destination.read_bytes() != encoded:
                raise SealError("seal_manifest_conflict", "existing manifest differs")
    finally:
        os.unlink(temporary)
    receipt = {
        "schema": 1,
        "digest": digest,
        "file_count": len(entries),
        "byte_total": sum(e["size"] for e in entries if e["type"] == "file"),
        "started_at": started_at,
        "finished_at": _time(),
        "expectations": result,
        "unmet_patterns": unmet,
        "seal_job": seal_job,
        "manifest_file": filename,
    }
    fd, temporary = tempfile.mkstemp(prefix=".seal-", dir=str(state))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(receipt, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        while True:
            numbers = [int(m.group(1)) for p in state.iterdir() if (m := re.fullmatch(r"seal\.([0-9]+)\.json", p.name))]
            number = max(numbers, default=0) + 1
            try:
                os.link(temporary, state / ("seal." + str(number) + ".json"))
                break
            except FileExistsError:
                continue
    finally:
        os.unlink(temporary)
    return receipt


def main():
    try:
        if len(sys.argv) != 2:
            raise ValueError("usage: seal.py RUN_DIR")
        seal(sys.argv[1], os.environ.get("RRUN_SEAL_JOB"))
        return 0
    except (OSError, ValueError, KeyError, SealError, manifest.EndpointManifestError) as exc:
        print("seal error: {}: {}".format(getattr(exc, "code", "seal_failed"), exc), flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
