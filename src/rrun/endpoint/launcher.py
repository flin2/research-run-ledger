# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Standalone Python 3.8 job launcher and frozen launch-file validation."""

from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import pwd
import re
import secrets
import selectors
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time

_COMMON_KEYS = {
    "schema",
    "run_id",
    "driver",
    "dir_run",
    "dir_snapshot",
    "dir_output",
    "dir_checkpoint",
    "dir_resume_checkpoint",
    "process_tracking",
    "term_wait_seconds",
    "inline_seal",
    "expect",
    "jobs",
}
# A run keeps the launch file it was prepared with, so later versions read both schemas; new runs get schema 2.
_KEYS = {
    1: _COMMON_KEYS | {"scratch_place", "node_scratch"},
    2: _COMMON_KEYS | {"env", "scratch", "dir_cache", "shared_group"},
}
_PATHS = ("dir_run", "dir_snapshot", "dir_output", "dir_checkpoint", "dir_resume_checkpoint")
_NULL_PATHS = {"dir_resume_checkpoint", "scratch_place", "node_scratch", "dir_cache"}
_SCRATCH_KEYS = {"kind", "place", "parent", "min_free_bytes", "quota_free_command", "owner"}
_OWNER_TEXT = {"machine", "account", "owner", "project", "purpose"}
_JOB_KEYS = {"entrypoint", "args", "cpus", "array"}
_ENV_REFERENCE = re.compile(r"\$(?:(HOME|USER)(?![A-Za-z0-9_])|\{(HOME|USER)\})")
# What a payload takes from its job: the scheduler's own variables and the devices that it assigned.
_JOB_PREFIXES = ("SLURM_", "SLURMD_", "PBS_")
_JOB_DEVICES = {
    "CUDA_VISIBLE_DEVICES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "GPU_DEVICE_ORDINAL",
    "ZE_AFFINITY_MASK",
}


def check_env(name, value):
    """Refuse an entry that `[env]` does not allow; the site file, the spec and the launch file share this rule."""
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError("is not a variable name")
    if name == "TMPDIR" or name.startswith(("DIR_", "RUN_", "RRUN_")):
        raise ValueError("is set by rrun and cannot be set here")
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError("must be a string without NUL")
    if "$" in _ENV_REFERENCE.sub("", value):
        raise ValueError("may use $ only as $HOME, ${HOME}, $USER or ${USER}")


# The one value of a site's scratch place that may use $DIR_RUN: it puts each attempt's folder inside the run directory.
RUN_SCRATCH = "$DIR_RUN/scratch/tmp"
RUN_SCRATCH_FORMS = (RUN_SCRATCH, "${DIR_RUN}/scratch/tmp")


def run_scratch(run_directory):
    """Return the folder of a run directory that holds each attempt's scratch folder or a link to it."""
    return os.path.join(run_directory, "scratch", "tmp")


def is_attempt_scratch(path, parent, attempt, run_directory):
    """Tell whether the launcher would have made `path` for this attempt under `parent`; nothing else is removed."""
    if not isinstance(path, str) or os.path.dirname(path) != parent:
        return False
    if parent == run_scratch(run_directory):
        return os.path.basename(path) == attempt
    return os.path.basename(path).startswith("rrun-")


def scratch_location(data):
    """Return the kind of scratch and the folder directly above each attempt's folder, for either launch schema."""
    if data.get("schema") == 2:
        return data["scratch"]["kind"], data["scratch"]["parent"]
    if data.get("scratch_place"):
        return "place", data["scratch_place"]
    return "node", data.get("node_scratch")


def _check_path(value, key):
    if value is None and key in _NULL_PATHS:
        return
    if not isinstance(value, str) or "\x00" in value or not os.path.isabs(value):
        raise ValueError("invalid path: " + key)


def _validate_scratch(scratch):
    if (
        not isinstance(scratch, dict)
        or set(scratch) != _SCRATCH_KEYS
        or scratch["kind"] not in ("run", "place", "node")
    ):
        raise ValueError("invalid scratch")
    for key in ("place", "parent"):
        _check_path(scratch[key], "scratch." + key)
        if ".." in scratch[key].split("/"):
            raise ValueError("invalid path: scratch." + key)
    place = os.path.normpath(scratch["place"])
    if os.path.commonpath((place, scratch["parent"])) != place:
        raise ValueError("scratch parent is outside its place")
    floor = scratch["min_free_bytes"]
    if floor is not None and (type(floor) is not int or floor < 1):
        raise ValueError("invalid scratch floor")
    command = scratch["quota_free_command"]
    if command is not None and (
        not isinstance(command, list)
        or not command
        or any(not isinstance(a, str) or "\x00" in a for a in command)
        or not command[0]
    ):
        raise ValueError("invalid quota command")
    owner = scratch["owner"]
    if owner is not None and (
        not isinstance(owner, dict)
        or set(owner) != _OWNER_TEXT | {"review_after_seconds"}
        or any(not isinstance(owner[key], str) or not owner[key] for key in _OWNER_TEXT)
        or type(owner["review_after_seconds"]) is not int
        or owner["review_after_seconds"] < 1
    ):
        raise ValueError("invalid scratch owner")


def validate(data):
    """Refuse unknown or malformed fields in a launch record of schema 1 or 2."""
    if (
        not isinstance(data, dict)
        or type(data.get("schema")) is not int
        or data["schema"] not in _KEYS
        or set(data) != _KEYS[data["schema"]]
    ):
        raise ValueError("invalid launch keys or schema")
    if not isinstance(data["run_id"], str) or not data["run_id"] or "\x00" in data["run_id"]:
        raise ValueError("invalid run ID")
    if data["driver"] not in ("slurm", "torque", "direct") or data["process_tracking"] not in ("cgroup", "none"):
        raise ValueError("invalid driver or process tracking")
    for key in _PATHS:
        _check_path(data[key], key)
    if data["schema"] == 1:
        for key in ("scratch_place", "node_scratch"):
            _check_path(data[key], key)
        if data["scratch_place"] is None and data["node_scratch"] is None:
            raise ValueError("no scratch place")
    else:
        _validate_scratch(data["scratch"])
        _check_path(data["dir_cache"], "dir_cache")
        if type(data["shared_group"]) is not bool:
            raise ValueError("invalid shared group")
        if not isinstance(data["env"], dict):
            raise ValueError("invalid env")
        for name, value in data["env"].items():
            check_env(name, value)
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


def _sync_directory(path):
    fd = os.open(str(path), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def make_node_place(path):
    """Create a node's scratch place and the folders missing above it, each private; refuse another user's place."""

    def create(folder):
        if not os.path.lexists(folder):
            create(os.path.dirname(folder))
            try:
                os.mkdir(folder, 0o700)
            except FileExistsError:
                pass

    if not os.path.isabs(path):
        raise ValueError("invalid scratch path: " + path)
    create(path)
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) and info.st_uid == 0:
        info = os.stat(path)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid()):
        raise ValueError("node scratch place is not a folder of this user or root: " + path)


def _make_parents(kind, place, parent):
    """Make the folders above an attempt's folder; a shared place must exist already."""
    if kind == "node":
        make_node_place(place)
    if parent != place:
        try:
            os.mkdir(parent, 0o700)
        except FileExistsError:
            pass
        info = os.lstat(parent)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
            raise ValueError("scratch project folder is not this user's own folder: " + parent)


def _check_floor(parent, needed, command):
    """Refuse to start when the file system, or the quota that the site's command reports, has too little free."""
    folder = parent
    while not os.path.isdir(folder) and os.path.dirname(folder) != folder:
        folder = os.path.dirname(folder)
    usage = os.statvfs(folder)
    free = usage.f_bavail * usage.f_frsize
    if command:
        try:
            result = subprocess.run(
                command + [folder],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=60,
            )
        except subprocess.TimeoutExpired:
            raise ValueError("quota command did not finish in 60 seconds: " + command[0])
        answer = result.stdout.decode("utf-8", "replace").strip()
        if result.returncode or not re.fullmatch(r"[0-9]+|unlimited", answer):
            detail = (result.stderr or result.stdout).decode("utf-8", "replace").strip()[-200:]
            raise ValueError("quota command failed with status {}: {}".format(result.returncode, detail))
        if answer != "unlimited":
            free = min(free, int(answer))
    if free < needed:
        raise ValueError("no_space: {}: {} bytes free, {} needed".format(folder, free, needed))


# How long after a job's time limit whoever looks after the storage should review scratch that is still there.
REVIEW_MARGIN = 7 * 86400


def _owner_toml(data, job_name, stem, path, walltime):
    """Return the scratch owner record that the site's own tools read."""
    owner = data["scratch"]["owner"]
    review_after = owner["review_after_seconds"] if walltime is None else int(walltime) + REVIEW_MARGIN
    today = datetime.now(timezone.utc)

    def text(value):
        return json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")

    values = (
        ("project", text(owner["project"])),
        ("unit", text("production")),
        ("unit_id", text("{}:{}.{}".format(data["run_id"], job_name, stem))),
        ("owner", text(owner["owner"])),
        ("machine", text(owner["machine"])),
        ("account", text(owner["account"])),
        ("dir", text(path)),
        ("targets", "[]"),
        ("created", today.date().isoformat()),
        ("purpose", text(owner["purpose"])),
        ("review_on", (today + timedelta(seconds=review_after)).date().isoformat()),
        ("keep", "[]"),
        ("writers", "[]"),
        ("holds", "[]"),
        ("schema", "2"),
    )
    return "".join("{} = {}\n".format(name, value) for name, value in values)


def _payload_env(data):
    """Return a payload's variables, apart from rrun's own: the account's, the job's and `[env]`, later ones winning."""
    account = pwd.getpwuid(os.getuid())
    env = {
        "HOME": account.pw_dir,
        "USER": account.pw_name,
        "LOGNAME": account.pw_name,
        "SHELL": account.pw_shell,
        "PATH": "/usr/local/bin:/usr/bin:/bin",
    }
    # A direct job has no scheduler: whatever it holds comes from the session that started it.
    if data["driver"] != "direct":
        for name, value in os.environ.items():
            # SLURM_JWT is the submitter's access token, and what a payload gets is logged, sealed and fetched.
            if name != "SLURM_JWT" and (name.startswith(_JOB_PREFIXES) or name in _JOB_DEVICES):
                env[name] = value
    known = {"HOME": account.pw_dir, "USER": account.pw_name}
    for name, value in data.get("env", {}).items():
        env[name] = _ENV_REFERENCE.sub(lambda match: known[match.group(1) or match.group(2)], value)
    return env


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


def remove_folder(parent, name, identity, keep_owner=False):
    """Remove one folder below an open parent; an attempt's owner record goes last, so what a kill leaves names it."""
    record = ".rrun-owner.json"
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if [info.st_dev, info.st_ino] != identity:
            raise ValueError("cleanup directory changed during removal")
        # A payload can leave folders without write access, as copies of the read-only snapshot are.
        if stat.S_IMODE(info.st_mode) & 0o700 != 0o700:
            os.fchmod(fd, 0o700)
        with os.scandir(fd) as entries:
            entries = list(entries)
        for entry in entries:
            if keep_owner and entry.name == record:
                continue
            info = entry.stat(follow_symlinks=False)
            if info.st_dev != identity[0]:
                raise ValueError("cleanup directory crosses a filesystem boundary")
            if stat.S_ISDIR(info.st_mode):
                remove_folder(fd, entry.name, [info.st_dev, info.st_ino])
            else:
                os.unlink(entry.name, dir_fd=fd)
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if [info.st_dev, info.st_ino] != identity:
            raise ValueError("cleanup directory moved during removal")
        left = os.listdir(fd) if keep_owner else []
        if set(left) - {record}:
            raise ValueError("scratch contents changed during removal")
        if left:
            os.unlink(record, dir_fd=fd)
    finally:
        os.close(fd)
    os.rmdir(name, dir_fd=parent)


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
                # A link is removed as a link and never followed, so only a mount could lead the removal outside.
                if os.path.ismount(Path(directory) / name):
                    raise ValueError("mount in scratch")
        info = os.fstat(scratch_fd)
        if not os.path.samestat(info, os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)):
            raise ValueError("scratch target changed")
        remove_folder(parent_fd, leaf, [info.st_dev, info.st_ino], keep_owner=True)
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
    # A retry's script gives its own resources as -X options, which a launcher that predates them ignores.
    retry = getattr(sys, "_xoptions", {})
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
    # The folder once mkdir made it, and whether its inside record is complete.
    scratch = None
    recorded = False
    failure = None
    code = 1
    logs = Path(run_dir) / "logs"
    owner_path = state / ("scratch_owner." + stem + ".json")
    owner = None
    link = os.path.join(run_scratch(run_dir), stem)
    try:
        kind, parent = scratch_location(data)
        settings = data.get("scratch") or {}
        if settings.get("min_free_bytes"):
            _check_floor(parent, settings["min_free_bytes"], settings["quota_free_command"])
        _make_parents(kind, settings.get("place", parent), parent)
        path = link if parent == run_scratch(run_dir) else os.path.join(parent, "rrun-" + secrets.token_hex(16))
        owner = {
            "schema": 1,
            "run_id": data["run_id"],
            "job": job_id,
            "attempt": stem,
            "host": socket.gethostname(),
            "scratch_path": path,
        }
        # Written whole or not at all, and before mkdir: recovery removes only a folder that this record names.
        temporary = state / (".scratch_owner." + stem)
        _write(temporary, json.dumps(owner, sort_keys=True) + "\n", durable=True)
        os.replace(str(temporary), str(owner_path))
        _sync_directory(state)
        os.mkdir(path, mode=0o700)
        scratch = path
        _json(Path(scratch) / ".rrun-owner.json", owner)
        recorded = True
        _replace_json(
            cleanup_path,
            {"schema": 1, "state": "pending", "reason": "attempt in progress", "scratch_path": scratch, "evidence": {}},
        )
        if settings.get("owner"):
            _write(
                Path(scratch) / ".scratch-owner.toml",
                _owner_toml(data, job_name, stem, scratch, retry.get("rrun_walltime")),
            )
        if link != scratch:
            os.symlink(scratch, link)
        cache = data.get("dir_cache")
        if cache:
            try:
                os.mkdir(cache)
            except FileExistsError:
                pass
            else:
                place = os.stat(os.path.dirname(cache))
                if data.get("shared_group") and place.st_mode & stat.S_IWGRP:
                    try:
                        os.chown(cache, -1, place.st_gid)
                    except PermissionError:
                        # The account is not in that group, as in a place that everybody can write.
                        pass
                    os.chmod(cache, 0o2775)
            if not os.path.isdir(cache) or not os.access(cache, os.W_OK | os.X_OK):
                raise ValueError("cache folder is not a writable folder: " + cache)
        env = _payload_env(data)
        own = {
            "DIR_RUN": run_dir,
            "DIR_SNAPSHOT": data["dir_snapshot"],
            "DIR_OUTPUT": data["dir_output"],
            # Never the link in the run folder: find, tar and mv act on the link itself, and sockets need a short path.
            "DIR_SCRATCH": scratch,
            "TMPDIR": scratch,
            "DIR_CACHE": cache or "",
            "DIR_CHECKPOINT": data["dir_checkpoint"],
            "DIR_RESUME_CHECKPOINT": data["dir_resume_checkpoint"] or "",
            "RUN_ID": data["run_id"],
            "RUN_JOB": job_name,
            "RUN_TASK_INDEX": index,
            "RUN_CPUS": str(retry.get("rrun_cpus", job["cpus"])),
        }
        env.update(own)
        if term_at[0] is not None:
            raise InterruptedError("terminated before payload start")
        # One line per variable: a JSON string keeps a newline or an undecodable byte on its own line.
        _write(
            logs / (job_name + "." + stem + ".env"),
            "".join("{}={}\n".format(name, json.dumps(env[name])) for name in sorted(env)),
        )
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
    except InterruptedError as exc:
        code = 143
        failure = str(exc)
    except (OSError, ValueError) as exc:
        failure = str(exc)
        print("launcher error: {}".format(exc), flush=True)
    finally:
        # A payload that never started wrote nothing to its log, so the reason goes there, where `rrun logs` looks.
        if failure is not None and child[0] is None:
            try:
                with open(logs / (job_name + "." + stem + ".err"), "a", encoding="utf-8") as stream:
                    stream.write("launcher error: {}\n".format(failure))
            except (OSError, ValueError):
                pass
        if recorded:
            cleanup = _cleanup(scratch, owner_path, owner, data["process_tracking"])
        else:
            # Recovery decides about a folder that has no complete inside record; no folder leaves nothing to remove.
            cleanup = {
                "schema": 1,
                "state": "pending" if scratch else "not_created",
                "reason": failure or "the attempt ended before its scratch folder was ready",
                "scratch_path": None,
                "evidence": {},
            }
        _replace_json(cleanup_path, cleanup)
        # The link and the outside owner record go only once the receipt says that the folder is gone.
        if cleanup["state"] == "removed":
            try:
                if link != scratch and os.path.islink(link) and os.readlink(link) == scratch:
                    os.unlink(link)
                os.unlink(owner_path)
            except OSError as exc:
                print("launcher error: cannot remove the scratch link or owner record: {}".format(exc), flush=True)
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
