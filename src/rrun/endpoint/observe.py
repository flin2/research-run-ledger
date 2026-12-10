# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read scheduler snapshots and execution receipts without deciding outcomes."""

from collections import defaultdict
import math
import os
from pathlib import Path
from queue import Empty, Queue
import re
from stat import S_ISDIR
import subprocess
from threading import Thread
import time
from time import monotonic

from .reconcile import SACCT_FIELDS, run_sacct


_STDERR_LIMIT = 8192
_RECEIPT_NAME = re.compile(r"(?:exit_status|attempt_started)\.([0-9]+)(?:\.([0-9]+))?\.r[0-9]+")
_RECEIPT_KEY = re.compile(r"([0-9]+)(?:\.([0-9]+))?")
_NUMERIC_JOB_ID = re.compile(r"([0-9]+)(?:_([0-9]+)|\[([0-9]+)\])?")
# Start before Slurm existed, with a full day of margin from the epoch in any local timezone.
_BARE_SLURM_START = "1970-01-02T00:00:00"


def _remaining(deadline):
    return max(0, deadline - monotonic())


def _command(argv, env, deadline, *, sacct=False):
    environment = os.environ.copy()
    environment.update(env)

    def run(command):
        timeout = _remaining(deadline)
        if not timeout:
            return subprocess.CompletedProcess(command, None, b"", b"command budget exhausted")
        return subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            env=environment,
        )

    try:
        result = run_sacct(argv, run) if sacct else run(argv)
        return {
            "status": result.returncode,
            "stdout": result.stdout.decode("utf-8", "replace"),
            "stderr": result.stderr[-_STDERR_LIMIT:].decode("utf-8", "replace"),
        }
    except subprocess.TimeoutExpired as exc:
        stderr = (exc.stderr or b"") + b"\ncommand timed out"
        return {"status": None, "stdout": "", "stderr": stderr[-_STDERR_LIMIT:].decode("utf-8", "replace").strip()}
    except OSError as exc:
        return {"status": None, "stdout": "", "stderr": str(exc)[-_STDERR_LIMIT:]}


def _receipt(job_id, path, present, content=None, error=None):
    record = {"job_id": job_id, "path": str(path), "present": present, "content": content}
    if error is not None:
        record["error"] = error
    return record


def _array_index(text):
    return (text.lstrip("0") or "0") if text is not None else None


def _read_receipt(path, deadline, contents, info=None):
    if not _remaining(deadline):
        return {"present": None, "error": "receipt read budget exhausted"}
    try:
        info = path.stat() if info is None else info
    except FileNotFoundError:
        return {"present": False}
    except OSError as exc:
        return {"present": None, "error": str(exc)}
    identity = (info.st_dev, info.st_ino)
    if identity not in contents:
        try:
            result = {"present": True, "content": path.read_text(encoding="utf-8")}
        except FileNotFoundError:
            result = {"present": False}
        except (OSError, UnicodeError) as exc:
            result = {"present": None, "error": str(exc)}
        contents[identity] = result
    return contents[identity]


def _read_receipt_directory(path, requested, deadline, contents, records):
    wanted = defaultdict(list)
    for job_id, key in requested:
        if key is None:
            records[(job_id, path)] = _receipt(
                job_id, path, None, error="receipt directory needs a numeric receipt key"
            )
        else:
            wanted[key].append(job_id)

    with os.scandir(path) as entries:
        for entry in entries:
            if not _remaining(deadline):
                return
            match = _RECEIPT_NAME.fullmatch(entry.name)
            if match is None:
                continue
            number, index = match.groups()
            jobs = wanted.get((number, None), [])
            if index is not None:
                jobs = jobs + wanted.get((number, _array_index(index)), [])
            if jobs:
                file_path = Path(entry.path)
                result = _read_receipt(file_path, deadline, contents)
                for job_id in jobs:
                    records[(job_id, file_path)] = _receipt(job_id, file_path, **result)


def _read_receipt_sources(sources, deadline):
    by_path = defaultdict(list)
    for job_id, path, key in dict.fromkeys(sources):
        by_path[path].append((job_id, key))
    records = {}
    contents = {}
    for path, requested in by_path.items():
        if not _remaining(deadline):
            break
        try:
            info = path.stat()
            if S_ISDIR(info.st_mode):
                _read_receipt_directory(path, requested, deadline, contents, records)
                continue
            result = _read_receipt(path, deadline, contents, info)
        except FileNotFoundError:
            result = {"present": False}
        except OSError as exc:
            result = {"present": None, "error": str(exc)}
        for job_id, _ in requested:
            records[(job_id, path)] = _receipt(job_id, path, **result)
    return list(records.values())


def _receipts(sources, deadline):
    if not sources:
        return []
    if _remaining(deadline):
        # Filesystem calls on a stalled mount can block independently of subprocess deadlines.
        replies = Queue(maxsize=1)

        def read():
            replies.put(_read_receipt_sources(sources, deadline))

        Thread(target=read, name="observe-receipts", daemon=True).start()
        try:
            records = replies.get(timeout=_remaining(deadline))
            if _remaining(deadline):
                return records
        except Empty:
            pass
    return [_receipt(job_id, path, None, error="receipt read budget exhausted") for job_id, path, _ in sources]


def _string(value):
    return isinstance(value, str) and "\x00" not in value


def run_commands(args, ctx):
    """Run argument vectors in order, then read optional receipt sources within the same budget."""
    timeout = args.get("timeout", 30)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0 or not math.isfinite(timeout):
        raise ValueError("timeout must be a finite nonnegative number")
    deadline = monotonic() + timeout
    if ctx is not None and ctx.deadline is not None:
        deadline = min(deadline, ctx.deadline)

    commands = args["commands"]
    if not isinstance(commands, list):
        raise ValueError("commands must be a list")
    for command in commands:
        if not isinstance(command, dict):
            raise ValueError("each command must contain an argv list")
        argv, env = command.get("argv"), command.get("env", {})
        if not isinstance(argv, list) or not argv or not all(map(_string, argv)) or not argv[0]:
            raise ValueError("argv must be a nonempty list of strings with an executable")
        if not isinstance(env, dict) or any(
            not _string(key) or not key or "=" in key or not _string(value) for key, value in env.items()
        ):
            raise ValueError("env must map environment names to strings")

    sources = []
    receipts = args.get("receipts", [])
    if not isinstance(receipts, list):
        raise ValueError("receipts must be a list")
    for source in receipts:
        if not isinstance(source, dict):
            raise ValueError("each receipt source must contain a job_id and path")
        job_id, path = source.get("job_id"), source.get("path")
        if not _string(job_id) or not job_id or not _string(path) or not Path(path).is_absolute():
            raise ValueError("receipt sources require a full job_id and an absolute path")
        receipt_key = source.get("receipt_key")
        if receipt_key is None:
            match = _NUMERIC_JOB_ID.match(job_id)
            key = (match[1], _array_index(match[2] or match[3])) if match else None
        else:
            match = _RECEIPT_KEY.fullmatch(receipt_key) if _string(receipt_key) else None
            if match is None:
                raise ValueError("receipt_key must be a job number with an optional dot and array index")
            key = (match[1], _array_index(match[2]))
        sources.append((job_id, Path(path), key))

    results = []
    for command in commands:
        argv = command["argv"][:]
        if "since" in command:
            since = command["since"]
            if type(since) is not int or "-S" not in argv:
                raise ValueError("since requires integer POSIX seconds and an -S argument")
            argv[argv.index("-S") + 1] = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(since))
        results.append(_command(argv, command.get("env", {}), deadline, sacct=command.get("sacct") is True))
    return {"commands": results, "receipts": _receipts(sources, deadline)}


def _named_commands(args, ctx, queries, environments=None):
    commands = args.get("commands", {})
    environments = environments or {}
    payload = {
        "commands": [
            {"argv": [commands.get(name, name)] + argv, "env": environments.get(name, {}), "sacct": name == "sacct"}
            for name, argv in queries.items()
        ],
        "receipts": args.get("receipts", []),
        "timeout": args.get("timeout", 30),
    }
    reply = run_commands(payload, ctx)
    reply["commands"] = dict(zip(queries, reply["commands"]))
    return reply


def scheduler(args, ctx):
    """Run one scheduler poll and return all evidence in one framed reply."""
    scheduler_name = args["scheduler"]
    environments = {}
    if scheduler_name == "slurm":
        queries = {"squeue": ["-h", "-r", "-u", args["user"], "-o", "%i|%T|%r"]}
        if args.get("accounting", True):
            job_ids = args.get("job_ids")
            if job_ids is None:
                start = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(args["since"]))
                selection = []
            else:
                if (
                    not isinstance(job_ids, list)
                    or not job_ids
                    or any(
                        not isinstance(job_id, str) or not re.fullmatch(r"[0-9]+(?:_[0-9]+)?", job_id)
                        for job_id in job_ids
                    )
                ):
                    raise ValueError("expected Slurm job or task IDs")
                start = _BARE_SLURM_START
                selection = ["-j", ",".join(job_ids)]
            queries["sacct"] = [
                "-n",
                "-P",
                "--duplicates",
                "-S",
                start,
                *selection,
                "-o",
                SACCT_FIELDS,
            ]
            environments["sacct"] = {"SLURM_TIME_FORMAT": "%s"}
    elif scheduler_name == "torque":
        queries = {"qstat": ["-x", "-t"]}
    else:
        raise ValueError("unknown scheduler: {}".format(scheduler_name))
    return _named_commands(args, ctx, queries, environments)


def capacity(args, ctx):
    """Return the unparsed capacity command results."""
    if args["scheduler"] == "slurm":
        queries = {
            "sinfo": ["-h", "-o", "%P|%t|%D"],
            "scontrol": ["show", "partition", "-o"],
            "sacctmgr": [
                "-n",
                "-P",
                "show",
                "assoc",
                "where",
                "user=" + args["user"],
                "format=Cluster,Account,User,Partition,QOS,GrpJobs,MaxJobs,MaxSubmitJobs,MaxWall",
            ],
        }
    elif args["scheduler"] == "torque":
        queries = {"pbsnodes": ["-x"], "qstat": ["-Q", "-f"]}
    else:
        raise ValueError("unknown scheduler: {}".format(args["scheduler"]))
    return _named_commands(args, ctx, queries)


OPS = {"observe_scheduler": scheduler, "observe_capacity": capacity, "run_commands": run_commands}
