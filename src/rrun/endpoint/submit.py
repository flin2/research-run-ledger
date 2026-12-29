# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""One-use submission and durable job receipts on a Python 3.8 endpoint."""

import fcntl
import json
import os
from pathlib import Path
import pwd
import re
import subprocess

from . import layout
from .server import OpError, endpoint_home

_NAME = re.compile(r"[a-z][a-z0-9_-]{0,31}\Z")
_TOKEN = re.compile(r"[0-9a-f]{32}\Z")
_SLURM_ID = re.compile(r"[0-9]+(?:;[A-Za-z0-9_.-]+)?\Z")
_TORQUE_ID = re.compile(r"[0-9]+(?:\[\])?(?:\.[A-Za-z0-9_.-]+)?\Z")
_DIRECT_ID = re.compile(r"direct-[0-9a-f]{12}\Z")
NOT_FOUND = "scheduler identifier was not found"
CLAIM = "submit-token.claimed"
# What the check of an abandoned run leaves there. No token reads like this, so ``submit_run`` refuses every client.
EXCLUDED = b"abandoned\n"


def _sync_dir(directory):
    descriptor = os.open(str(directory), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _exclusive(path, data):
    descriptor = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        _sync_dir(path.parent)


def _atomic_once(path, data):
    """Publish complete, synced contents without replacing an existing file."""
    import tempfile

    descriptor, temporary = tempfile.mkstemp(prefix=".submit-", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, str(path))
        _sync_dir(path.parent)
    finally:
        os.unlink(temporary)
        _sync_dir(path.parent)


def _run(argv, env=None, lock=None):
    try:
        result = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
            check=False,
            env={**(os.environ if env is None else env), "LC_ALL": "C", "TZ": "UTC"},
            # The command shares the lock's open file, so the lock lasts until both it and this process have ended.
            pass_fds=() if lock is None else (lock.fileno(),),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, "", str(exc)
    return result.returncode, result.stdout.decode("utf-8", "replace"), result.stderr.decode("utf-8", "replace")[-4096:]


def _qstat_fields(lines):
    """Unfold Torque's indented continuation lines without losing list entries."""
    values = {}
    current = None
    for line in lines:
        match = re.match(r"^\s+([A-Za-z_][A-Za-z0-9_.-]*)\s+=\s*(.*)$", line)
        if match:
            current = match[1]
            values[current] = match[2]
        elif current is not None and line[:1].isspace():
            values[current] += line.strip()
    return values


def _find(driver, commands, run_id, job, accounting=True):
    """Return a scheduler ID, a confirmed absence, or an explanation of uncertainty."""
    visible = run_id + ":" + job["name"]
    found = set()
    errors = []
    if driver == "slurm":
        command = commands.get("squeue", "squeue")
        status, output, error = _run([command, "-h", "-r", "-u", job["user"], "-o", "%i|%k"])
        if status != 0:
            errors.append("squeue: " + (error or "query failed"))
        else:
            for line in output.splitlines():
                fields = line.split("|")
                if len(fields) != 2:
                    errors.append("invalid squeue response")
                    continue
                if fields[1] == visible:
                    match = re.fullmatch(r"([0-9]+)(?:_[0-9]+|_\[[0-9,:%-]+\])?", fields[0])
                    if match:
                        found.add(match[1])
                    else:
                        errors.append("invalid Slurm job ID")
        if accounting:
            command = commands.get("sacct", "sacct")
            status, output, error = _run(
                [command, "-n", "-P", "--duplicates", "-S", job["since"], "-u", job["user"], "-o", "JobIDRaw,Comment"]
            )
            if status != 0:
                errors.append("sacct: " + (error or "query failed"))
            else:
                for line in output.splitlines():
                    fields = line.rstrip("|").split("|")
                    if len(fields) != 2:
                        errors.append("invalid sacct response")
                        continue
                    if fields[1] == visible:
                        match = re.fullmatch(r"([0-9]+)(?:_[0-9]+)?", fields[0])
                        if match:
                            found.add(match[1])
                        elif not re.fullmatch(r"[0-9]+(?:_[0-9]+)?\.[A-Za-z0-9_-]+", fields[0]):
                            errors.append("invalid Slurm accounting job ID")
    elif driver == "torque":
        status, output, error = _run([commands.get("qstat", "qstat"), "-f"])
        if status != 0:
            errors.append("qstat: " + (error or "query failed"))
        else:
            blocks = re.split(r"(?m)^Job Id:\s*", output)
            if blocks[0].strip():
                errors.append("invalid qstat response")
            for block in blocks[1:]:
                lines = block.splitlines()
                if not lines:
                    errors.append("missing Torque job ID")
                    continue
                job_id = lines[0].strip()
                fields = _qstat_fields(lines[1:])
                variables = fields.get("Variable_List", "")
                values = dict(item.strip().split("=", 1) for item in variables.split(",") if "=" in item)
                owner = fields.get("Job_Owner", "").split("@", 1)[0]
                if (
                    values.get("RRUN_RUN_ID") == run_id
                    and values.get("RRUN_JOB") == job["name"]
                    and owner == job["user"]
                ):
                    if _TORQUE_ID.fullmatch(job_id):
                        found.add(job_id)
                    else:
                        errors.append("invalid Torque job ID")
    else:
        job_id = job["direct_job_id"]
        status, output, error = _run(
            [
                commands.get("systemctl", "systemctl"),
                "--user",
                "show",
                "--property=LoadState",
                "--",
                "rrun-" + job_id + ".service",
            ]
        )
        load_state = re.fullmatch(r"LoadState=([a-z-]+)", output.strip())
        if status == 0 and load_state and load_state[1] != "not-found":
            found.add(job_id)
        elif status not in (0, 1) or not load_state or load_state[1] != "not-found":
            errors.append("direct unit lookup failed: " + error)
    if len(found) == 1:
        return found.pop(), None
    if len(found) > 1:
        return None, "multiple scheduler jobs match the identifier"
    return None, "; ".join(errors) or NOT_FOUND


def _intent(args):
    root = args.get("run_dir")
    token = args.get("token")
    if (
        not isinstance(root, str)
        or not os.path.isabs(root)
        or not isinstance(token, str)
        or not _TOKEN.fullmatch(token)
    ):
        raise ValueError("invalid run directory or token")
    path = Path(root) / "state"
    intent = json.loads((path / "submit-intent.json").read_text(encoding="utf-8"))
    _validate_intent(intent, token)
    return path, intent


def _validate_intent(intent, token):
    if not isinstance(intent, dict) or set(intent) != {"run_id", "token", "driver", "jobs"} or intent["token"] != token:
        raise ValueError("submit intent does not match token")
    if (
        not isinstance(intent["run_id"], str)
        or not intent["run_id"]
        or intent["driver"] not in ("slurm", "torque", "direct")
    ):
        raise ValueError("invalid run or driver")
    jobs = intent["jobs"]
    if not isinstance(jobs, list) or not jobs:
        raise ValueError("intent requires jobs")
    seen = set()
    for job in jobs:
        if not isinstance(job, dict) or set(job) != {
            "name",
            "argv",
            "after",
            "array",
            "user",
            "since",
            "direct_job_id",
            "allocation",
        }:
            raise ValueError("invalid intent job")
        name = job["name"]
        if not isinstance(name, str) or not _NAME.fullmatch(name) or name in seen:
            raise ValueError("invalid intent job name")
        if (
            not isinstance(job["argv"], list)
            or not job["argv"]
            or any(not isinstance(v, str) or not v or "\0" in v for v in job["argv"])
        ):
            raise ValueError("invalid argv")
        if not isinstance(job["after"], dict) or any(
            k not in seen or v not in ("ok", "any") for k, v in job["after"].items()
        ):
            raise ValueError("invalid dependencies")
        if (
            type(job["array"]) is not bool
            or not isinstance(job["user"], str)
            or not isinstance(job["since"], str)
            or not isinstance(job["allocation"], dict)
        ):
            raise ValueError("invalid intent job data")
        if intent["driver"] == "direct" and (
            not isinstance(job["direct_job_id"], str) or not _DIRECT_ID.fullmatch(job["direct_job_id"])
        ):
            raise ValueError("invalid direct job ID")
        seen.add(name)


def _substitute(argv, job, jobs, ids, driver):
    result = []
    for arg in argv:
        for name in job["after"]:
            value = ids[name]
            if driver == "slurm":
                value = value.split(";", 1)[0]
            if driver == "torque" and jobs[name]["array"] and "[]" not in value:
                first, sep, suffix = value.partition(".")
                value = first + "[]" + (sep + suffix if sep else "")
            arg = arg.replace("{" + name + "}", value)
        if job["direct_job_id"]:
            arg = arg.replace("{direct_job_id}", job["direct_job_id"])
        if re.search(r"\{[a-z][a-z0-9_-]*\}", arg):
            raise ValueError("unresolved submission placeholder")
        result.append(arg)
    return result


def _positive_integer(value):
    if not isinstance(value, str) or re.fullmatch(r"[1-9][0-9]*", value) is None:
        return None
    return int(value)


def _memory_mib(value, *, default_unit):
    """Normalize scheduler memory quantities to MiB without inventing a limit."""
    from decimal import Decimal, InvalidOperation

    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([kmgtp]?)(?:i?b)?", value.strip(), re.IGNORECASE)
    if not match:
        return None
    powers = {"b": 0, "k": 1, "m": 2, "g": 3, "t": 4, "p": 5}
    unit = match[2].lower() or default_unit
    try:
        amount = Decimal(match[1]) * (Decimal(1024) ** (powers[unit] - 2))
        if amount <= 0:
            return None
        return int(amount) if amount == amount.to_integral_value() else format(amount.normalize(), "f")
    except (InvalidOperation, OverflowError, KeyError):
        return None


def _wall_seconds(value):
    """Convert scheduler walltime to seconds; ignore unlimited and malformed values."""
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"(?:(\d+)-)?(\d+):(\d{2})(?::(\d{2}))?", value.strip())
    if not match:
        return None
    days = int(match[1] or 0)
    first, second = int(match[2]), int(match[3])
    if match[4] is None:
        hours, minutes, seconds = 0, first, second
    else:
        hours, minutes, seconds = first, second, int(match[4])
    if minutes >= 60 and match[4] is not None or seconds >= 60 or (days and hours >= 24):
        return None
    total = ((days * 24 + hours) * 60 + minutes) * 60 + seconds
    return total if total > 0 else None


def _systemd_usec(value):
    """Parse systemd's microsecond-valued property, formatted or raw."""
    from decimal import Decimal, InvalidOperation

    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip()
    if re.fullmatch(r"[0-9]+", value):
        number = int(value)
        return number if 0 < number < 2**63 else None
    pieces = re.findall(r"([0-9]+(?:\.[0-9]+)?)\s*(us|µs|ms|s|min|h|d|w)", value)
    if not pieces or re.sub(r"([0-9]+(?:\.[0-9]+)?)\s*(?:us|µs|ms|s|min|h|d|w)\s*", "", value):
        return None
    factors = {
        "us": 1,
        "µs": 1,
        "ms": 1000,
        "s": 1000000,
        "min": 60000000,
        "h": 3600000000,
        "d": 86400000000,
        "w": 604800000000,
    }
    try:
        total = sum(Decimal(number) * factors[unit] for number, unit in pieces)
        return int(total) if total > 0 and total == total.to_integral_value() else None
    except (InvalidOperation, OverflowError):
        return None


def _usable_text(value):
    if not isinstance(value, str) or not value or value.lower() in {"(null)", "null", "none", "n/a", "unknown"}:
        return None
    return value


def _slurm_allocation(fields):
    tasks = _positive_integer(fields.get("NumTasks"))
    nodes = _positive_integer(fields.get("NumNodes"))
    total_cpus = _positive_integer(fields.get("NumCPUs"))
    cpus = _positive_integer(fields.get("CPUs/Task"))
    if cpus is None and total_cpus is not None and tasks == 1:
        cpus = total_cpus
    memory = _memory_mib(fields.get("MinMemoryNode"), default_unit="m")
    if memory is None:
        per_cpu = _memory_mib(fields.get("MinMemoryCPU"), default_unit="m")
        if per_cpu is not None and total_cpus is not None and nodes == 1:
            from decimal import Decimal

            total = Decimal(per_cpu) * total_cpus
            memory = int(total) if total == total.to_integral_value() else format(total.normalize(), "f")
    return {
        "cpus": cpus,
        "memory": memory,
        "walltime": _wall_seconds(fields.get("TimeLimit")),
        "nodes": nodes,
        "tasks": tasks,
        "partition": _usable_text(fields.get("Partition")),
        "account": _usable_text(fields.get("Account")),
        "qos": _usable_text(fields.get("QOS")),
    }


def _torque_allocation(fields, requested):
    nodes_spec = fields.get("Resource_List.nodes", "")
    components = nodes_spec.split("+") if nodes_spec else []
    count = 0
    ppns = set()
    gpus = set()
    for component in components:
        parts = component.split(":")
        amount = _positive_integer(parts[0])
        if amount is None:
            count = 0
            break
        count += amount
        for part in parts[1:]:
            if part.startswith("ppn="):
                ppns.add(_positive_integer(part[4:]))
            if part.startswith("gpus="):
                gpus.add(_positive_integer(part[5:]))
    nodes = _positive_integer(fields.get("Resource_List.nodect")) or (count or None)
    ppn = next(iter(ppns)) if len(ppns) == 1 and None not in ppns else None
    # Torque reports processors per node, the product of CPUs per task and tasks per node.
    # When both were requested, it does not identify either factor separately.
    cpus = ppn if "tasks" not in requested else None
    tasks = None
    if "cpus" not in requested and ppn is not None and nodes is not None:
        tasks = ppn * nodes
    return {
        "cpus": cpus,
        "tasks": tasks,
        "nodes": nodes,
        "gpus": next(iter(gpus)) if len(gpus) == 1 and None not in gpus else None,
        "memory": _memory_mib(fields.get("Resource_List.mem"), default_unit="b"),
        "walltime": _wall_seconds(fields.get("Resource_List.walltime")),
        "queue": _usable_text(fields.get("queue")),
        "account": _usable_text(fields.get("Account_Name")),
    }


def _direct_allocation(fields):
    from decimal import Decimal

    def seconds(value):
        if value is None:
            return None
        ratio = Decimal(value) / 1000000
        return int(ratio) if ratio == ratio.to_integral_value() else format(ratio.normalize(), "f")

    quota = _systemd_usec(fields.get("CPUQuotaPerSecUSec"))
    runtime = _systemd_usec(fields.get("RuntimeMaxUSec"))
    memory = fields.get("MemoryMax")
    if isinstance(memory, str) and memory.isdigit() and int(memory) >= 2**63:
        memory = None
    return {
        "cpus": seconds(quota),
        "memory": _memory_mib(memory, default_unit="b"),
        "walltime": seconds(runtime),
    }


def _allocation(driver, commands, job_id, requested):
    """Read accepted values; absence, malformed fields and failed reads remain unknown."""
    if driver == "slurm":
        argv = [commands.get("scontrol", "scontrol"), "show", "job", "-o", job_id.split(";", 1)[0]]
    elif driver == "torque":
        argv = [commands.get("qstat", "qstat"), "-f", job_id]
    else:
        argv = [
            commands.get("systemctl", "systemctl"),
            "--user",
            "show",
            "--property=CPUQuotaPerSecUSec,MemoryMax,RuntimeMaxUSec",
            "--",
            "rrun-" + job_id + ".service",
        ]
    status, output, _ = _run(argv)
    result = {key: None for key in requested}
    if status != 0:
        return result
    if driver == "slurm":
        rows = [
            dict(re.findall(r"(?:^|\s)([A-Za-z][A-Za-z0-9_/]*)=(\S+)", line))
            for line in output.splitlines()
            if line.strip()
        ]
        target = job_id.split(";", 1)[0]
        if any(
            not row.get("JobId") or (row["JobId"] != target and not row["JobId"].startswith(target + "_"))
            for row in rows
        ):
            return result
        values = [_slurm_allocation(row) for row in rows]
    elif driver == "torque":
        blocks = [block.splitlines() for block in re.split(r"(?m)^Job Id:\s*", output)[1:]]
        pattern = re.compile(r"([0-9]+)(?:\[[0-9]*\])?(?:\.([A-Za-z0-9_.-]+))?\Z")
        target = pattern.fullmatch(job_id)
        if target is None:
            return result
        for block in blocks:
            match = pattern.fullmatch(block[0].strip()) if block else None
            if match is None or match[1] != target[1] or (target[2] is not None and match[2] != target[2]):
                return result
        values = [_torque_allocation(_qstat_fields(block[1:]), requested) for block in blocks]
    else:
        fields = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
        values = [_direct_allocation(fields)]
    for key in result:
        found = [value.get(key) for value in values]
        if found and found[0] is not None and all(value == found[0] for value in found):
            result[key] = found[0]
    return result


def _submit_jobs(state, prefix, intent, commands, ctx, lock, *, classify_rejection=True, accounting=True):
    """Submit or recover each job under its caller's run lock, which a scheduler command keeps if this process dies."""
    driver = intent["driver"]
    jobs = {job["name"]: job for job in intent["jobs"]}
    valid = _SLURM_ID if driver == "slurm" else _TORQUE_ID if driver == "torque" else _DIRECT_ID
    ids, allocations = {}, {}
    for name, job in jobs.items():
        stem = prefix + "." + name
        started = state / (stem + ".started")
        receipt = state / (stem + ".id")
        failure = state / (stem + ".error")
        rejection = state / (stem + ".rejected")

        def incomplete(status, reason):
            return {"status": status, "job": name, "reason": reason, "ids": ids, "allocations": allocations}

        if receipt.exists():
            if not started.exists():
                raise ValueError("job receipt has no started marker")
            value = receipt.read_text(encoding="utf-8").strip()
            if not valid.fullmatch(value):
                raise ValueError("invalid scheduler job receipt")
        elif classify_rejection and rejection.exists():
            return incomplete("rejected", rejection.read_text(encoding="utf-8"))
        else:
            if started.exists():
                status = None
            else:
                argv = _substitute(job["argv"], job, jobs, ids, driver)
                _exclusive(started, b"started\n")
                status, output, error = _run([commands.get(argv[0], argv[0])] + argv[1:], lock=lock)
                if status == 0:
                    value = job["direct_job_id"] if driver == "direct" else output.strip()
                    if not valid.fullmatch(value):
                        return incomplete("unknown", "scheduler returned an invalid job ID")
                    ctx.checkpoint("ep.scheduler_returned")
                else:
                    message = error.strip() or output.strip() or "scheduler command exited with status " + str(status)
                    if status is None or not classify_rejection:
                        return incomplete("unknown", "submission failed or reply lost: " + message)
                    _atomic_once(failure, message.encode())
            if status != 0:
                value, reason = _find(driver, commands, intent["run_id"], job, accounting)
                if value is None:
                    # Only a scheduler exit recorded as non-zero proves a rejection: a started marker alone may hide
                    # an accepted job whose reply was lost and which has since left the queue.
                    if reason != NOT_FOUND or not classify_rejection or not failure.exists():
                        return incomplete("unknown", reason)
                    message = failure.read_text(encoding="utf-8")
                    _atomic_once(rejection, message.encode())
                    return incomplete("rejected", message)
            _atomic_once(receipt, (value + "\n").encode())
        ids[name] = value
        try:
            allocations[name] = _allocation(driver, commands, value, job["allocation"])
        except Exception:
            # An allocation read cannot block the remaining submissions.
            allocations[name] = {key: None for key in job["allocation"]}
    return {"status": "submitted", "ids": ids, "allocations": allocations}


def submit_run(args, ctx):
    """Claim an intent, then submit or reconcile each job while holding a lock."""
    fields = {"run_dir", "token", "commands", "resume"}
    accounting = args.get("accounting", True)
    if (
        set(args) not in (fields, fields | {"accounting"})
        or type(args["resume"]) is not bool
        or type(accounting) is not bool
        or not isinstance(args["commands"], dict)
    ):
        raise ValueError("invalid submit request")
    if any(not isinstance(k, str) or not isinstance(v, str) or not v or "\0" in v for k, v in args["commands"].items()):
        raise ValueError("invalid command overrides")
    state, intent = _intent(args)
    with (state / "submit.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        claim = state / CLAIM
        try:
            _atomic_once(claim, (args["token"] + "\n").encode())
        except FileExistsError:
            if not args["resume"] or claim.read_text(encoding="utf-8").strip() != args["token"]:
                raise OpError("submit_token_claimed", "submission token was already claimed")
        else:
            ctx.checkpoint("ep.token_claimed")
        return _submit_jobs(state, "submit", intent, args["commands"], ctx, lock, accounting=accounting)


OPS = {"submit_run": submit_run}


def _resolve_storage(args):
    """Resolve a site's storage exactly once in the asserted account session."""
    from .launcher import RUN_SCRATCH, RUN_SCRATCH_FORMS

    if set(args) - {"cache"} != {"root", "scratch", "resolver"}:
        raise ValueError("invalid storage request")
    if args["resolver"] is not None:
        if (
            not isinstance(args["resolver"], list)
            or not args["resolver"]
            or any(not isinstance(x, str) or not x for x in args["resolver"])
        ):
            raise ValueError("invalid storage resolver")
        status, output, error = _run(args["resolver"])
        if status != 0:
            raise ValueError("storage resolver failed: " + error)
        values = json.loads(output)
        if not isinstance(values, dict) or not {"root", "scratch"} <= set(values) <= {"root", "scratch", "cache"}:
            raise ValueError("storage resolver must return root and scratch, and may return cache")
        if isinstance(values["scratch"], dict) and "node" in values["scratch"]:
            raise ValueError("storage resolver uses the reserved scratch place name node")
    else:
        values = {"root": args["root"], "scratch": args["scratch"], "cache": args.get("cache", {})}
    cache = values.get("cache", {})
    if not isinstance(values["scratch"], dict) or not isinstance(cache, dict):
        raise ValueError("invalid scratch or cache places")

    account = pwd.getpwuid(os.geteuid())
    home, user = endpoint_home(account), account.pw_name

    def expand(path):
        return layout.expand_place(path, home, user)

    if any(not isinstance(name, str) or not name for name in [*values["scratch"], *cache]):
        raise ValueError("invalid scratch or cache place name")
    # A place inside the run directory is known only when a run has one.
    scratch = {
        name: RUN_SCRATCH if path in RUN_SCRATCH_FORMS else expand(path) for name, path in values["scratch"].items()
    }
    result = {"root": expand(values["root"]), "scratch": scratch}
    if cache:
        result["cache"] = {name: expand(path) for name, path in cache.items()}
    return result


def resolve_storage(args, ctx):
    """Report resolver and path failures with an actionable endpoint code."""
    try:
        return _resolve_storage(args)
    except (OSError, TypeError, ValueError) as exc:
        raise OpError("storage_resolution_failed", str(exc)) from exc


def _share_run_folders(run, gid):
    """Let the other account read a run's results, and keep its state and scratch private."""
    open_to_group = ("", "output", "logs", "checkpoint")
    for name in (*open_to_group, "state", "scratch", "scratch/tmp"):
        path = str(run / name)
        if os.stat(path).st_gid != gid:
            os.chown(path, -1, gid)
        os.chmod(path, 0o2750 if name in open_to_group else 0o700)


def _prepare_run_locked(args, ctx):
    """Publish a complete new run directory, or recognize its immutable record."""
    import shutil
    import tempfile
    from . import stage
    from .launcher import validate

    if set(args) != {"run_dir", "record", "launch", "files", "token"}:
        raise ValueError("invalid run directory request")
    root = Path(args["run_dir"])
    if not root.is_absolute() or not isinstance(args["token"], str) or not _TOKEN.fullmatch(args["token"]):
        raise ValueError("invalid run directory or token")
    record = args["record"]
    if not isinstance(record, dict) or set(record) != {
        "run_id",
        "snapshot_directory",
        "snapshot_digest",
        "spec_digest",
        "store_id",
        "created_at",
    }:
        raise ValueError("invalid launch record")
    launch = validate(args["launch"])
    if record["run_id"] != launch["run_id"] or str(root) != launch["dir_run"]:
        raise ValueError("launch identity mismatch")
    files = args["files"]
    if not isinstance(files, dict) or not {"launcher.py", "seal.py", "manifest.py"} <= set(files):
        raise ValueError("run files are incomplete")
    if any(
        not isinstance(name, str)
        or not re.fullmatch(r"(?:launcher\.py|seal\.py|manifest\.py|run\.json|job\.[a-z][a-z0-9_-]{0,31}\.sh)", name)
        or not isinstance(value, str)
        for name, value in files.items()
    ):
        raise ValueError("invalid run file")
    if root.exists() or root.is_symlink():
        if root.is_symlink() or not root.is_dir():
            raise OpError("run_directory_exists", "run directory exists and is not owned by this run")
        try:
            saved = json.loads((root / "launch-record.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise OpError("run_directory_exists", "run directory has no valid launch record")
        if saved != record:
            raise OpError("run_directory_exists", "run directory belongs to a different launch")
        return {"status": "reused"}
    root.parent.mkdir(parents=True, exist_ok=True)
    temporary = root.parent / (".rrun-run-" + args["token"])
    if temporary.exists() or temporary.is_symlink():
        try:
            owner = (temporary / ".owner").read_text(encoding="utf-8")
        except OSError:
            raise OpError("run_directory_exists", "run staging directory has no matching owner")
        if temporary.is_symlink() or owner != args["token"]:
            raise OpError("run_directory_exists", "run staging directory belongs to another launch")
        shutil.rmtree(str(temporary))
    initial = Path(tempfile.mkdtemp(prefix=".rrun-init-", dir=str(root.parent)))
    try:
        _exclusive(initial / ".owner", args["token"].encode())
        stage._rename_no_replace(str(initial), str(temporary))
        _sync_dir(root.parent)
    finally:
        if initial.exists():
            shutil.rmtree(str(initial))
    for name in ("state", "logs", "output", "checkpoint", "scratch", "scratch/tmp"):
        (temporary / name).mkdir(mode=0o700)
    if launch.get("shared_group"):
        _share_run_folders(temporary, os.stat(str(root.parent)).st_gid)
    for name, value in files.items():
        _exclusive(temporary / name, value.encode("utf-8"))
        if name.endswith(".sh") or name == "run.json":
            # The run record is for the payload and for people to read, never to change.
            os.chmod(str(temporary / name), 0o444 if name == "run.json" else 0o700)
            descriptor = os.open(str(temporary / name), os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    _exclusive(temporary / "launch.json", (json.dumps(launch, sort_keys=True, separators=(",", ":")) + "\n").encode())
    _exclusive(
        temporary / "launch-record.json", (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode()
    )
    _sync_dir(temporary)
    try:
        stage._rename_no_replace(str(temporary), str(root))
    except OSError:
        if not root.exists():
            raise
        saved = json.loads((root / "launch-record.json").read_text(encoding="utf-8"))
        if saved != record:
            raise OpError("run_directory_exists", "run directory belongs to a different launch")
        shutil.rmtree(str(temporary))
        return {"status": "reused"}
    _sync_dir(root.parent)
    (root / ".owner").unlink()
    _sync_dir(root)
    return {"status": "created"}


def prepare_run(args, ctx):
    """Serialize creation or repair of the same run's owned staging directory."""
    if set(args) != {"run_dir", "record", "launch", "files", "token"}:
        raise ValueError("invalid run directory request")
    run_dir = args["run_dir"]
    token = args["token"]
    if (
        not isinstance(run_dir, str)
        or not os.path.isabs(run_dir)
        or not isinstance(token, str)
        or not _TOKEN.fullmatch(token)
    ):
        raise ValueError("invalid run directory or token")
    parent = Path(run_dir).parent
    if isinstance(args["launch"], dict) and args["launch"].get("shared_group"):
        # The run root is three levels up: ROOT/PROJECT/runs/RUNNAME.
        gid = os.stat(str(parent.parent.parent)).st_gid
        for folder in (parent.parent, parent):
            layout.shared_directory(str(folder), gid)
    parent.mkdir(parents=True, exist_ok=True)
    with (parent / (".rrun-run-" + token + ".lock")).open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        return _prepare_run_locked(args, ctx)


def read_launch(args, ctx):
    """Read frozen launch files without accepting a directory for another run."""
    if set(args) != {"run_dir", "run_id"}:
        raise ValueError("invalid read request")
    root = Path(args["run_dir"])
    if not root.is_absolute() or root.is_symlink():
        raise ValueError("invalid run directory")
    try:
        record = json.loads((root / "launch-record.json").read_text(encoding="utf-8"))
        launch = json.loads((root / "launch.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"exists": False}
    if record.get("run_id") != args["run_id"] or launch.get("run_id") != args["run_id"]:
        raise OpError("run_directory_exists", "launch record does not identify this run")
    try:
        intent = json.loads((root / "state" / "submit-intent.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        intent = None
    return {"exists": True, "record": record, "launch": launch, "intent": intent}


def write_intent(args, ctx):
    """Create the frozen intent once, refusing mismatched content."""
    if set(args) != {"run_dir", "intent"}:
        raise ValueError("invalid intent request")
    root = Path(args["run_dir"])
    intent = args["intent"]
    if not isinstance(intent, dict):
        raise ValueError("invalid intent")
    _validate_intent(intent, intent.get("token"))
    if not isinstance(intent.get("token"), str) or not _TOKEN.fullmatch(intent["token"]):
        raise ValueError("invalid intent token")
    state = root / "state"
    path = state / "submit-intent.json"
    data = (json.dumps(intent, sort_keys=True, separators=(",", ":")) + "\n").encode()
    try:
        _atomic_once(path, data)
    except FileExistsError:
        if path.read_bytes() != data:
            raise OpError("submit_intent_conflict", "existing submission intent differs")
    _intent({"run_dir": str(root), "token": intent.get("token")})
    return {"status": "ready"}


OPS.update(
    {
        "resolve_storage": resolve_storage,
        "prepare_run": prepare_run,
        "read_launch": read_launch,
        "write_intent": write_intent,
    }
)


def resolve_program(args, ctx):
    """Resolve the configured compute-node interpreter in the asserted session."""
    import shutil

    if set(args) != {"python"} or not isinstance(args["python"], str) or not args["python"]:
        raise ValueError("invalid interpreter")
    result = shutil.which(args["python"])
    if result is None or not os.path.isabs(result):
        raise OpError("interpreter_unavailable", "configured interpreter is not available on the site")
    return {"python": os.path.normpath(result)}


OPS["resolve_program"] = resolve_program


def submit_seal(args, ctx):
    """Submit one frozen recovery seal intent, or recover its scheduler ID."""
    required = {"run_dir", "run_id", "driver", "job", "script", "commands"}
    if set(args) != required or args["driver"] not in ("slurm", "torque", "direct"):
        raise ValueError("invalid seal submission")
    root, run_id, job = args["run_dir"], args["run_id"], args["job"]
    if not isinstance(root, str) or not os.path.isabs(root) or not isinstance(run_id, str) or not run_id:
        raise ValueError("invalid seal run")
    if not isinstance(job, dict) or set(job) != {
        "name",
        "argv",
        "after",
        "array",
        "user",
        "since",
        "direct_job_id",
        "allocation",
    }:
        raise ValueError("invalid seal job")
    name = job["name"]
    if not isinstance(name, str) or not re.fullmatch(r"rrun-seal-[1-9][0-9]{0,19}", name):
        raise ValueError("invalid seal job name")
    if job["after"] != {} or job["array"] is not False or not isinstance(job["allocation"], dict):
        raise ValueError("invalid seal job properties")
    if (
        not isinstance(job["argv"], list)
        or not job["argv"]
        or any(not isinstance(x, str) or not x or "\0" in x for x in job["argv"])
    ):
        raise ValueError("invalid seal job command")
    if any(not isinstance(job[k], str) or not job[k] for k in ("user", "since")):
        raise ValueError("invalid seal job identity")
    if args["driver"] == "direct" and (
        not isinstance(job["direct_job_id"], str) or not _DIRECT_ID.fullmatch(job["direct_job_id"])
    ):
        raise ValueError("invalid direct job identity")
    if not isinstance(args["script"], str) or not isinstance(args["commands"], dict):
        raise ValueError("invalid seal script or commands")
    if any(not isinstance(k, str) or not isinstance(v, str) or not v or "\0" in v for k, v in args["commands"].items()):
        raise ValueError("invalid command overrides")
    state = Path(root) / "state"
    intent = {key: args[key] for key in ("run_id", "driver", "job", "script")}
    content = (json.dumps(intent, sort_keys=True, separators=(",", ":")) + "\n").encode()
    stem = "reconcile." + name
    with (state / "submit.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        frozen = state / (stem + ".intent")
        try:
            _atomic_once(frozen, content)
        except FileExistsError:
            if frozen.read_bytes() != content:
                raise ValueError("seal submission intent changed")
        script_path = state / (stem + ".sh")
        try:
            _atomic_once(script_path, args["script"].encode())
        except FileExistsError:
            if script_path.read_bytes() != args["script"].encode():
                raise ValueError("seal submission script changed")
        os.chmod(script_path, 0o700)
        result = _submit_jobs(
            state,
            "reconcile",
            {"driver": args["driver"], "run_id": run_id, "jobs": [job]},
            args["commands"],
            ctx,
            lock,
            classify_rejection=False,
        )
        if result["status"] == "unknown":
            return {"status": "unknown", "job": name, "reason": result["reason"]}
        return {
            "status": "submitted",
            "job": name,
            "id": result["ids"][name],
            "allocation": result["allocations"][name],
        }


OPS["submit_seal"] = submit_seal


def submit_retry(args, ctx):
    """Freeze a retry intent and recover every submission under the run lock."""
    fields = {"run_dir", "number", "intent", "scripts", "commands"}
    accounting = args.get("accounting", True)
    if (
        set(args) not in (fields, fields | {"accounting"})
        or type(accounting) is not bool
        or type(args["number"]) is not int
        or args["number"] < 1
    ):
        raise ValueError("invalid retry submission")
    root = args["run_dir"]
    if not isinstance(root, str) or not os.path.isabs(root):
        raise ValueError("invalid run directory")
    intent, scripts, commands = args["intent"], args["scripts"], args["commands"]
    if not isinstance(intent, dict):
        raise ValueError("invalid retry intent")
    _validate_intent(intent, intent.get("token"))
    if not isinstance(intent.get("token"), str) or not _TOKEN.fullmatch(intent["token"]):
        raise ValueError("invalid retry token")
    if not isinstance(commands, dict) or any(
        not isinstance(k, str) or not isinstance(v, str) or not v or "\0" in v for k, v in commands.items()
    ):
        raise ValueError("invalid command overrides")
    jobs = {job["name"]: job for job in intent["jobs"]}
    if (
        not isinstance(scripts, dict)
        or set(scripts) != set(jobs)
        or any(not isinstance(v, str) for v in scripts.values())
    ):
        raise ValueError("invalid retry scripts")
    state = Path(root) / "state"
    prefix = "resubmit." + str(args["number"])
    frozen = {"intent": intent, "scripts": scripts}
    content = (json.dumps(frozen, sort_keys=True, separators=(",", ":")) + "\n").encode()
    with (state / "submit.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            # A client that registered the retry earlier may come only after the run was abandoned and checked.
            if (state / CLAIM).read_bytes() == EXCLUDED:
                raise OpError("resubmit_abandoned", "an abandoned run cannot be retried")
        except FileNotFoundError:
            pass
        try:
            _atomic_once(state / (prefix + ".intent"), content)
        except FileExistsError:
            saved = (state / (prefix + ".intent")).read_bytes()
            if saved != content:
                # Reuse the argv frozen before Slurm submissions set the invalid dependency option.
                old_jobs = [
                    {**job, "argv": [arg for arg in job["argv"] if arg != "--kill-on-invalid-dep=yes"]}
                    for job in intent["jobs"]
                ]
                old = {**frozen, "intent": {**intent, "jobs": old_jobs}}
                previous = (json.dumps(old, sort_keys=True, separators=(",", ":")) + "\n").encode()
                if intent["driver"] != "slurm" or saved != previous:
                    raise OpError("submit_intent_conflict", "retry intent changed")
                intent = old["intent"]
        for name, script in scripts.items():
            path = state / (prefix + "." + name + ".sh")
            try:
                _atomic_once(path, script.encode())
            except FileExistsError:
                if path.read_bytes() != script.encode():
                    raise ValueError("retry script changed")
            os.chmod(str(path), 0o700)
        return _submit_jobs(state, prefix, intent, commands, ctx, lock, accounting=accounting)


OPS["submit_retry"] = submit_retry
