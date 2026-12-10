# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Standalone Python 3.8 job launcher and frozen launch-file validation."""

import json
import math
import os
from pathlib import Path
import re
import secrets
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

_KEYS = {
    "schema",
    "run_id",
    "driver",
    "dir_run",
    "dir_snapshot",
    "dir_output",
    "dir_checkpoint",
    "dir_resume_checkpoint",
    "scratch_place",
    "node_scratch",
    "process_tracking",
    "term_wait_seconds",
    "inline_seal",
    "expect",
    "jobs",
}
_PATHS = {
    "dir_run",
    "dir_snapshot",
    "dir_output",
    "dir_checkpoint",
    "dir_resume_checkpoint",
    "scratch_place",
    "node_scratch",
}
_NULL_PATHS = {"dir_resume_checkpoint", "scratch_place", "node_scratch"}
_JOB_KEYS = {"entrypoint", "args", "cpus", "array"}


def validate(data):
    """Refuse unknown or malformed fields in a schema 1 launch record."""
    if not isinstance(data, dict) or set(data) != _KEYS or type(data["schema"]) is not int or data["schema"] != 1:
        raise ValueError("invalid launch keys or schema")
    if not isinstance(data["run_id"], str) or not data["run_id"] or "\x00" in data["run_id"]:
        raise ValueError("invalid run ID")
    if data["driver"] not in ("slurm", "torque", "direct") or data["process_tracking"] not in ("cgroup", "none"):
        raise ValueError("invalid driver or process tracking")
    for key in _PATHS:
        value = data[key]
        if value is None and key in _NULL_PATHS:
            continue
        if not isinstance(value, str) or "\x00" in value or not os.path.isabs(value):
            raise ValueError("invalid path: " + key)
    if data["scratch_place"] is None and data["node_scratch"] is None:
        raise ValueError("no scratch place")
    wait = data["term_wait_seconds"]
    if isinstance(wait, bool) or not isinstance(wait, (int, float)) or not math.isfinite(wait) or wait < 0:
        raise ValueError("invalid TERM wait")
    if type(data["inline_seal"]) is not bool:
        raise ValueError("invalid inline seal")
    if not isinstance(data["expect"], list):
        raise ValueError("invalid expectations")
    for pattern in data["expect"]:
        if not isinstance(pattern, str) or "\x00" in pattern:
            raise ValueError("invalid expectations")
        pattern = pattern.strip()
        while pattern.startswith("./"):
            pattern = pattern[2:]
        if not pattern or pattern.startswith("/") or ".." in pattern.split("/"):
            raise ValueError("invalid expectations")
    jobs = data["jobs"]
    if not isinstance(jobs, dict) or not jobs:
        raise ValueError("jobs must be a nonempty object")
    for name, job in jobs.items():
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"[A-Za-z0-9_-]+", name)
            or not isinstance(job, dict)
            or set(job) != _JOB_KEYS
        ):
            raise ValueError("invalid job")
        entry = job["entrypoint"]
        if (
            not isinstance(entry, str)
            or not entry
            or "\x00" in entry
            or os.path.isabs(entry)
            or ".." in Path(entry).parts
        ):
            raise ValueError("invalid entrypoint")
        if not isinstance(job["args"], list) or any(not isinstance(a, str) or "\x00" in a for a in job["args"]):
            raise ValueError("invalid arguments")
        if type(job["cpus"]) is not int or job["cpus"] < 1 or type(job["array"]) is not bool:
            raise ValueError("invalid resources")
    if data["inline_seal"] and (len(jobs) != 1 or next(iter(jobs.values()))["array"]):
        raise ValueError("inline sealing requires one non-array job")
    return data


def identity(driver, array, env):
    """Return receipt stem, job ID and array index from scheduler variables."""
    if driver == "slurm":
        job = env.get("SLURM_ARRAY_JOB_ID") or env.get("SLURM_JOB_ID", "")
        index = env.get("SLURM_ARRAY_TASK_ID", "")
        restart = env.get("SLURM_RESTART_COUNT", "0")
    elif driver == "torque":
        raw = env.get("PBS_JOBID", "")
        match = re.fullmatch(r"([0-9]+)(?:\[([0-9]*)\])?(?:\.[A-Za-z0-9_.-]+)?", raw)
        if not match:
            raise ValueError("invalid PBS_JOBID")
        job = match.group(1)
        index = env.get("PBS_ARRAYID") or env.get("PBS_ARRAY_INDEX") or match.group(2) or ""
        restart = env.get("PBS_RESTART_COUNT", "0")
    else:
        job = env.get("RRUN_DIRECT_JOB_ID", "")
        match = re.fullmatch(r"direct-[0-9a-f]{12}(?:_([0-9]+))?", job)
        if not match:
            raise ValueError("invalid RRUN_DIRECT_JOB_ID")
        index = match.group(1) or ""
        restart = env.get("RRUN_DIRECT_RESTART_COUNT", "0")
    if (driver != "direct" and not re.fullmatch(r"[0-9]+", job)) or not re.fullmatch(r"[0-9]+", restart):
        raise ValueError("invalid scheduler identity")
    if bool(index) != array or (index and not re.fullmatch(r"[0-9]+", index)):
        raise ValueError("invalid array index")
    stem = job + (("." + index) if index and driver != "direct" else "") + ".r" + restart
    return stem, job, index


def _write(path, value, *, durable=False):
    with open(path, "x", encoding="utf-8") as stream:
        stream.write(value)
        if durable:
            stream.flush()
            os.fsync(stream.fileno())
    if durable:
        fd = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _claim_attempt(state, stem, automatic):
    """Claim one attempt, recording a failure only after acquiring its marker."""
    base, restart = stem.rsplit(".r", 1)
    if automatic:
        pattern = re.compile(r"(?:attempt_started|exit_status)\." + re.escape(base) + r"\.r([0-9]+)")
        restart = max(
            (int(match.group(1)) + 1 for entry in state.iterdir() if (match := pattern.fullmatch(entry.name))),
            default=0,
        )
    timestamp = (str(int(time.time())) + "\n").encode("ascii")
    while True:
        candidate = base + ".r" + str(restart)
        try:
            fd = os.open(str(state / ("attempt_started." + candidate)), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
            break
        except FileExistsError:
            if not automatic:
                raise
            restart += 1
    try:
        try:
            if os.write(fd, timestamp) != len(timestamp):
                raise OSError("short attempt marker write")
        finally:
            os.close(fd)
    except OSError:
        try:
            _write(state / ("exit_status." + candidate), "1\n")
        except OSError as exc:
            print("launcher error: cannot write exit receipt: {}".format(exc), flush=True)
        raise
    return candidate


def _json(path, value):
    _write(path, json.dumps(value, sort_keys=True) + "\n")


def _replace_json(path, value):
    fd, name = tempfile.mkstemp(prefix=".cleanup-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True)
            stream.write("\n")
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def _cgroup_evidence():
    """Inspect a non-root unified cgroup and all descendants; fail closed."""
    lines = Path("/proc/self/cgroup").read_text().splitlines()
    paths = [line[3:] for line in lines if line.startswith("0::/")]
    if len(paths) != 1 or paths[0] == "/" or ".." in Path(paths[0]).parts:
        raise ValueError("no isolated unified cgroup")
    root = Path("/sys/fs/cgroup") / paths[0].lstrip("/")
    if not root.is_dir() or root.is_symlink():
        raise ValueError("cgroup unavailable")
    found = set()
    for directory, dirs, files in os.walk(root, followlinks=False, onerror=lambda e: (_ for _ in ()).throw(e)):
        if any((Path(directory) / d).is_symlink() for d in dirs) or "cgroup.procs" not in files:
            raise ValueError("incomplete cgroup traversal")
        found.update(int(pid) for pid in (Path(directory) / "cgroup.procs").read_text().split())
    if found != {os.getpid()}:
        raise ValueError("other processes or missing launcher in cgroup")
    return {"mechanism": "cgroup", "path": paths[0], "pids": sorted(found)}


def _open_scratch_parent(scratch):
    """Open each ancestor without following links and retain the final parent."""
    if not hasattr(os, "O_NOFOLLOW") or not Path("/proc/self/fd").is_dir():
        raise ValueError("safe directory traversal unavailable")
    parts = Path(scratch).parts
    if not os.path.isabs(scratch) or ".." in parts:
        raise ValueError("invalid scratch path")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd, parts[-1]
    except BaseException:
        os.close(fd)
        raise


def _mounts_inside(scratch):
    # mountinfo also exposes bind mounts, which ismount() can miss.
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        if len(fields) < 10 or "-" not in fields:
            raise ValueError("unreadable mount table")
        mount = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), fields[4])
        if os.path.commonpath((scratch, mount)) == scratch:
            return True
    return False


def _cleanup(scratch, owner_path, owner, tracking):
    evidence = {"mechanism": tracking}
    parent_fd = None
    scratch_fd = None
    try:
        if tracking != "cgroup":
            raise ValueError("process tracking unavailable")
        evidence = _cgroup_evidence()
        if not os.path.isabs(scratch) or ".." in Path(scratch).parts:
            raise ValueError("invalid scratch path")
        # The launcher creates the attempt directly under the frozen scratch root.
        root, leaf = os.path.split(scratch)
        physical = os.path.join(os.path.realpath(root), leaf)
        parent_fd, leaf = _open_scratch_parent(physical)
        if not os.path.samestat(os.fstat(parent_fd), os.stat(root)):
            raise ValueError("scratch root changed: " + root)
        scratch_fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
        target = Path("/proc/self/fd") / str(parent_fd) / leaf
        if _mounts_inside(physical) or os.path.ismount(target):
            raise ValueError("scratch is not a safe directory")
        owner_fd = os.open(".rrun-owner.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=scratch_fd)
        with os.fdopen(owner_fd, encoding="utf-8") as stream:
            inside_owner = json.load(stream)
        if inside_owner != owner or json.loads(Path(owner_path).read_text()) != owner:
            raise ValueError("owner records differ")
        path = Path("/proc/self/fd") / str(scratch_fd)
        for directory, dirs, files in os.walk(path, followlinks=False, onerror=lambda e: (_ for _ in ()).throw(e)):
            for name in dirs + files:
                item = Path(directory) / name
                if item.is_symlink() or os.path.ismount(item):
                    raise ValueError("symlink or mount in scratch")
        if not shutil.rmtree.avoids_symlink_attacks:
            raise ValueError("safe directory removal unavailable")
        if not os.path.samestat(os.fstat(scratch_fd), os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)):
            raise ValueError("scratch target changed")
        shutil.rmtree(target)
        os.unlink(owner_path)
        return {
            "schema": 1,
            "state": "removed",
            "reason": "cgroup empty and owner records match",
            "scratch_path": scratch,
            "evidence": evidence,
        }
    except (OSError, ValueError, TypeError) as exc:
        return {"schema": 1, "state": "pending", "reason": str(exc), "scratch_path": scratch, "evidence": evidence}
    finally:
        if scratch_fd is not None:
            os.close(scratch_fd)
        if parent_fd is not None:
            os.close(parent_fd)


def seal(data):
    """Seal after logs close without changing the payload result on failure."""
    if data["inline_seal"]:
        try:
            try:
                from . import seal as seal_module
            except ImportError:
                import seal as seal_module
            seal_module.seal(data["dir_run"])
        except Exception as exc:
            print("seal error: {}: {}".format(getattr(exc, "code", "seal_failed"), exc), flush=True)


def run(run_dir, job_name):
    run_dir = os.path.abspath(run_dir)
    data = validate(json.loads((Path(run_dir) / "launch.json").read_text(encoding="utf-8")))
    if data["dir_run"] != run_dir:
        raise ValueError("run directory mismatch")
    job = data["jobs"][job_name]
    stem, job_id, index = identity(data["driver"], job["array"], os.environ)
    state = Path(run_dir) / "state"
    term_at = [None]
    child = [None]

    def terminate(signum, frame):
        if term_at[0] is None:
            term_at[0] = time.monotonic()
            if child[0] is not None:
                try:
                    os.killpg(child[0].pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass

    old_handler = signal.signal(signal.SIGTERM, terminate)
    try:
        automatic = data["driver"] == "torque" and "PBS_RESTART_COUNT" not in os.environ
        stem = _claim_attempt(state, stem, automatic)
    except OSError:
        signal.signal(signal.SIGTERM, old_handler)
        raise
    # The scheduler's stream holds every attempt of this job or task; name the one starting.
    print("launcher: attempt {}".format(stem), flush=True)
    cleanup_path = state / ("cleanup." + stem)
    _replace_json(
        cleanup_path,
        {"schema": 1, "state": "pending", "reason": "attempt in progress", "scratch_path": None, "evidence": {}},
    )
    scratch = None
    code = 1
    owner_path = state / ("scratch_owner." + stem + ".json")
    owner = None
    try:
        path = os.path.join(data["scratch_place"] or data["node_scratch"], "rrun-" + secrets.token_hex(16))
        owner = {
            "schema": 1,
            "run_id": data["run_id"],
            "job": job_id,
            "attempt": stem,
            "host": socket.gethostname(),
            "scratch_path": path,
        }
        _write(owner_path, json.dumps(owner, sort_keys=True) + "\n", durable=True)
        os.mkdir(path, mode=0o700)
        scratch = path
        _json(Path(scratch) / ".rrun-owner.json", owner)
        _replace_json(
            cleanup_path,
            {"schema": 1, "state": "pending", "reason": "attempt in progress", "scratch_path": scratch, "evidence": {}},
        )
        env = {
            "DIR_RUN": run_dir,
            "DIR_SNAPSHOT": data["dir_snapshot"],
            "DIR_OUTPUT": data["dir_output"],
            "DIR_SCRATCH": scratch,
            "TMPDIR": scratch,
            "DIR_CHECKPOINT": data["dir_checkpoint"],
            "DIR_RESUME_CHECKPOINT": data["dir_resume_checkpoint"] or "",
            "RUN_ID": data["run_id"],
            "RUN_JOB": job_name,
            "RUN_TASK_INDEX": index,
            "RUN_CPUS": str(job["cpus"]),
        }
        if term_at[0] is not None:
            raise InterruptedError("terminated before payload start")
        logs = Path(run_dir) / "logs"
        with open(logs / (job_name + "." + stem + ".out"), "xb") as out, open(
            logs / (job_name + "." + stem + ".err"), "xb"
        ) as err:
            proc = subprocess.Popen(
                [str(Path(data["dir_snapshot"]) / job["entrypoint"])] + job["args"],
                env=env,
                cwd=data["dir_snapshot"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
            )
            child[0] = proc
            if term_at[0] is not None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            selector = selectors.DefaultSelector()
            for pipe, destination in ((proc.stdout, out), (proc.stderr, err)):
                os.set_blocking(pipe.fileno(), False)
                selector.register(pipe, selectors.EVENT_READ, destination)

            def drain(timeout):
                for key, _ in selector.select(timeout):
                    try:
                        chunk = os.read(key.fileobj.fileno(), 1024 * 1024)
                    except BlockingIOError:
                        continue
                    if chunk:
                        key.data.write(chunk)
                    else:
                        selector.unregister(key.fileobj)

            try:
                while proc.poll() is None:
                    if term_at[0] is not None and time.monotonic() - term_at[0] >= data["term_wait_seconds"]:
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        break
                    drain(0.02)
                code = proc.wait()
                drain(0)
                if code < 0:
                    code = 128 - code
            finally:
                selector.close()
                proc.stdout.close()
                proc.stderr.close()
        seal(data)
    except InterruptedError:
        code = 143
    except (OSError, ValueError) as exc:
        print("launcher error: {}".format(exc), flush=True)
    finally:
        cleanup = (
            _cleanup(scratch, owner_path, owner, data["process_tracking"])
            if scratch and owner
            else {
                "schema": 1,
                "state": "pending",
                "reason": "scratch setup incomplete",
                "scratch_path": scratch,
                "evidence": {},
            }
        )
        _replace_json(cleanup_path, cleanup)
        _write(state / ("exit_status." + stem), str(code) + "\n")
        signal.signal(signal.SIGTERM, old_handler)
    return code


def main():
    try:
        if len(sys.argv) != 3:
            raise ValueError("usage: launcher.py RUN_DIR JOB_NAME")
        return run(sys.argv[1], sys.argv[2])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print("launcher error: {}".format(exc), flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
