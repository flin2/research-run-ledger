# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Collect direct user-unit properties and receipts within one poll budget."""

import math
from pathlib import Path
from queue import Empty, Queue
import re
from threading import Thread
from time import monotonic

from .observe import _command, _remaining

_JOB = re.compile(r"direct-[0-9a-f]{12}(?:_[0-9]+)?\Z")
_UNIT = re.compile(r"rrun-direct-[0-9a-f]{12}(?:_[0-9]+)?\.service\Z")


def _read_files(sources, deadline):
    files = []
    for source in sources:
        if not _remaining(deadline):
            raise TimeoutError("receipt read budget exhausted")
        path = Path(source["path"])
        try:
            path.stat()
        except FileNotFoundError:
            continue
        candidates = path.iterdir() if path.is_dir() else [path]
        pattern = re.compile(r"(?:exit_status|attempt_started)\." + re.escape(source["job_id"]) + r"\.r[0-9]+")
        for candidate in candidates:
            if not _remaining(deadline):
                raise TimeoutError("receipt read budget exhausted")
            if pattern.fullmatch(candidate.name):
                files.append([source["job_id"], candidate.name, candidate.read_text(encoding="utf-8")])
    return files


def _bounded_receipts(sources, deadline):
    if not _remaining(deadline):
        raise TimeoutError("receipt read budget exhausted")
    if not sources:
        return []
    replies = Queue(maxsize=1)

    def read():
        try:
            replies.put((True, _read_files(sources, deadline)))
        except Exception as exc:
            replies.put((False, exc))

    Thread(target=read, name="direct-receipts", daemon=True).start()
    try:
        ok, value = replies.get(timeout=_remaining(deadline))
    except Empty as exc:
        raise TimeoutError("receipt read budget exhausted") from exc
    if not ok:
        raise value
    if not _remaining(deadline):
        raise TimeoutError("receipt read budget exhausted")
    return value


def observe_direct(args, ctx):
    """List user units, read their properties and collect direct-job receipts."""
    timeout = args.get("timeout", 30)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0 or not math.isfinite(timeout):
        raise ValueError("timeout must be a finite nonnegative number")
    deadline = monotonic() + timeout
    if ctx is not None and ctx.deadline is not None:
        deadline = min(deadline, ctx.deadline)
    systemctl = args.get("systemctl", "systemctl")
    properties = args["properties"]
    sources = args.get("receipts", [])
    if not isinstance(systemctl, str) or not systemctl or "\x00" in systemctl:
        raise ValueError("systemctl must be an executable path")
    if not isinstance(properties, str) or not re.fullmatch(r"[A-Za-z0-9,]+", properties):
        raise ValueError("invalid systemctl properties")
    if not isinstance(sources, list):
        raise ValueError("receipts must be a list")
    for source in sources:
        if (
            not isinstance(source, dict)
            or not isinstance(source.get("job_id"), str)
            or not _JOB.fullmatch(source["job_id"])
            or not isinstance(source.get("path"), str)
            or "\x00" in source["path"]
            or not Path(source["path"]).is_absolute()
        ):
            raise ValueError("invalid direct receipt source")
    env = {"TZ": "UTC", "LC_ALL": "C", "SYSTEMD_PAGER": "cat"}

    def run(argv):
        return _command([systemctl, "--user"] + argv, env, deadline)

    listing = run(["list-units", "--all", "--plain", "--no-legend", "--no-pager", "rrun-*.service"])
    if listing["status"] != 0:
        raise RuntimeError(listing["stderr"] or "systemctl list-units failed")
    units = set()
    for line in listing["stdout"].splitlines():
        fields = line.split()
        if fields and _UNIT.fullmatch(fields[0]):
            units.add(fields[0])
    units.update("rrun-" + source["job_id"] + ".service" for source in sources)
    rows = []
    for unit in sorted(units):
        result = run(["show", "--property=" + properties, "--", unit])
        if result["status"] != 0 and "LoadState=not-found" not in result["stdout"]:
            raise RuntimeError(result["stderr"] or "systemctl show failed")
        if "LoadState=not-found" not in result["stdout"]:
            rows.append(result["stdout"].strip())
    return {"rows": "\n\n".join(rows), "files": _bounded_receipts(sources, deadline)}


OPS = {"observe_direct": observe_direct}
