# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Whether any job of an abandoned run can still start or run: to read a checkpoint, or to write in its folder."""

from contextlib import ExitStack
import fcntl
import hashlib
import os
import re
import secrets

from . import cleanup, reconcile, submit

# Payload jobs and retries. Seal jobs and scratch recovery jobs, under ``reconcile.``, read no checkpoint.
_STARTED = re.compile(r"(?:submit|resubmit\.[0-9]+)\.([a-z][a-z0-9_-]{0,31})\.started\Z")
# A seal job that reconciliation submitted.
_SEAL_STARTED = re.compile(r"reconcile\.(rrun-seal-[0-9]+)\.started\Z")
# What the check answers for a run without a folder, from which nothing was or can be submitted.
_GONE = object()
_SQUEUE_FILTERS = frozenset(
    "SQUEUE_" + name for name in ("ACCOUNT", "LICENSES", "LOCAL", "NAMES", "PARTITION", "QOS", "STATES")
)


def _exclude(state):
    """Keep every later submission of the run, a resumed one and a retry too, from reaching the scheduler."""
    try:
        if reconcile._read_file(state, submit.CLAIM, 64) == submit.EXCLUDED:
            return
    except FileNotFoundError:
        pass
    temporary = ".submit-" + secrets.token_hex(16)
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=state)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(submit.EXCLUDED)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, submit.CLAIM, src_dir_fd=state, dst_dir_fd=state)
    os.fsync(state)


def _handed(state, jobs, seal_jobs):
    """Map each job that may have reached the scheduler to the IDs that a receipt or the ledger has for it.

    Seal jobs read no checkpoint, but they write in the run's folder.
    """
    seals = set() if seal_jobs else {job["name"] for job in jobs if job["role"] == "seal"}
    handed = {
        job["name"]: {job["scheduler_job_id"]} for job in jobs if job["scheduler_job_id"] and job["name"] not in seals
    }
    for leaf in os.listdir(state):
        match = _STARTED.match(leaf) or (seal_jobs and _SEAL_STARTED.match(leaf))
        if not match or match[1] in seals:
            continue
        identifiers = handed.setdefault(match[1], set())
        try:
            receipt = reconcile._read_file(state, leaf[: -len("started")] + "id", 4096)
        except FileNotFoundError:
            continue
        identifiers.add(receipt.decode("utf-8").strip())
    return handed


def _queue(driver, commands, user, run_id):
    """Yield ``(number, job name)`` for each job of the account that the scheduler may still run.

    The name is None for a job that is not of this run. Anything that leaves the listing in doubt raises.
    """
    if driver == "slurm":
        # ``-a`` adds the hidden partitions, which squeue otherwise leaves out.
        argv = [commands.get("squeue", "squeue"), "-h", "-r", "-a", "-u", user, "-o", "%i|%k"]
    else:
        argv = [commands.get("qstat", "qstat"), "-f"]
    # Filters set in the account's profile would hide jobs. The variables that choose a cluster stay.
    environment = {name: value for name, value in os.environ.items() if name not in _SQUEUE_FILTERS}
    status, output, error = submit._run(argv, environment)
    if status != 0:
        raise ValueError("the queue cannot be listed: " + (error.strip() or "the listing command failed"))
    if driver == "slurm":
        prefix = run_id + ":"
        for line in output.splitlines():
            identifier, separator, comment = line.partition("|")
            match = re.fullmatch(r"([0-9]+)(?:[_+].*)?", identifier)
            if not separator or match is None:
                raise ValueError("the squeue listing cannot be parsed")
            yield match[1], comment[len(prefix) :] if comment.startswith(prefix) else None
        return
    blocks = re.split(r"(?m)^Job Id:\s*", output)
    if blocks[0].strip():
        raise ValueError("the qstat listing cannot be parsed")
    for block in blocks[1:]:
        lines = block.splitlines()
        match = re.fullmatch(r"([0-9]+)(\[[0-9]*\])?(?:\.[A-Za-z0-9_.-]+)?", lines[0].strip() if lines else "")
        if match is None:
            raise ValueError("the qstat listing cannot be parsed")
        fields = submit._qstat_fields(lines[1:])
        # A finished job stays listed for a while in state C. An array's entry does not say that all its tasks ended.
        if match[2] is None and fields.get("job_state") == "C":
            continue
        items = fields.get("Variable_List", "").split(",")
        variables = dict(item.strip().split("=", 1) for item in items if "=" in item)
        yield match[1], variables.get("RRUN_JOB") if variables.get("RRUN_RUN_ID") == run_id else None


def _running_unit(commands, identifier):
    """Return why a direct job's user unit may still run, or None for one that is inactive or unknown."""
    unit = "rrun-" + identifier + ".service"
    command = commands.get("systemctl", "systemctl")
    status, output, error = submit._run([command, "--user", "show", "--property=LoadState,ActiveState", "--", unit])
    fields = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
    unknown = fields.get("LoadState") == "not-found"
    if (status != 0 and not (status == 1 and unknown)) or not (unknown or "ActiveState" in fields):
        raise ValueError("systemd cannot tell the state of {}: {}".format(unit, error.strip()))
    active = fields.get("ActiveState", "inactive")
    return None if active in ("inactive", "failed") else "unit {} is {}".format(unit, active)


def _reason(args):
    with ExitStack() as stack:
        opened = stack.enter_context(cleanup._open_root(args["root"]))
        cleanup._claim(opened.fd, args)
        try:
            run = stack.enter_context(opened.directory(args["run_directory"]))
        except FileNotFoundError:
            # Nothing was handed over, and nothing can be: a client records the directory in the ledger before it
            # calls the scheduler, and the store refuses that record for an abandoned run.
            return _GONE
        launch = cleanup._read_json(run, "launch.json")
        if (launch.get("run_id"), launch.get("dir_run")) != (args["run_id"], args["run_directory"]):
            raise ValueError("its launch record differs from the ledger")
        driver = args["driver"]
        if launch.get("driver") != driver:
            raise ValueError("its jobs went to another scheduler than the site now uses")
        state = stack.enter_context(cleanup._directory("state", parent=run))
        try:
            flags = os.O_RDWR | os.O_NOFOLLOW | (0 if args["plan"] else os.O_CREAT)
            lock = os.open("submit.lock", flags, 0o600, dir_fd=state)
        except FileNotFoundError:
            # A plan creates nothing, and without the file no submission holds it.
            if not args["plan"]:
                raise
        else:
            stack.callback(os.close, lock)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return "a submission or a seal is in progress"
        # First shut out later submissions, then look at what was submitted before.
        if not args["plan"]:
            _exclude(state)
        handed = _handed(state, args["jobs"], args.get("seal_jobs", False))
        if not handed:
            return None
        if driver == "direct":
            for name, identifiers in sorted(handed.items()):
                digest = hashlib.sha256((args["run_id"] + ":" + name).encode()).hexdigest()
                for identifier in sorted(identifiers | {"direct-" + digest[:12]}):
                    reason = _running_unit(args["commands"], identifier)
                    if reason is not None:
                        return reason
            return None
        numbers = {
            name: {found[0] for found in (re.match(r"[0-9]+", value) for value in identifiers) if found}
            for name, identifiers in handed.items()
        }
        for number, listed in _queue(driver, args["commands"], args["user"], args["run_id"]):
            for name, known in numbers.items():
                if number in known or listed == name:
                    return "job {} is in the queue as {}".format(name, number)
        return None


def inspect(args, ctx):
    """Report why a job of an abandoned run may still start or run; None when none ever will again.

    Unless ``plan`` is set, the run can no longer be submitted afterwards. ``gone`` marks a run without a folder.
    """
    try:
        reason = _reason(args)
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        return {"reason": "cannot check it on the site: {}".format(exc)}
    return {"reason": None, "gone": True} if reason is _GONE else {"reason": reason}


OPS = {"reader_inspect": inspect}
