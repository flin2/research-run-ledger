# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read immutable seal receipts on a Python 3.8 site."""

import base64
from contextlib import nullcontext
import json
import os
import re
import stat
from threading import Lock

from .server import OpError

_RECEIPT = re.compile(r"seal\.([1-9][0-9]*)\.json\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_MAX_RECEIPT = 1024 * 1024
_MAX_MANIFEST = 32 * 1024 * 1024
_CGROUP_ROOT = "/sys/fs/cgroup"

SACCT_FIELDS_NO_RESTARTS = "JobIDRaw,JobID,State,ExitCode,Submit,Start,End,NodeList,NNodes,Elapsed"
SACCT_FIELDS = SACCT_FIELDS_NO_RESTARTS + ",Restarts"
SACCT_USAGE_FIELDS_NO_RESTARTS = "JobIDRaw,JobID,Elapsed,TotalCPU,MaxRSS,AllocTRES,ReqTRES,State"
SACCT_USAGE_FIELDS = SACCT_USAGE_FIELDS_NO_RESTARTS + ",Restarts"
_SACCT_FORMATS = {SACCT_FIELDS: SACCT_FIELDS_NO_RESTARTS, SACCT_USAGE_FIELDS: SACCT_USAGE_FIELDS_NO_RESTARTS}
_SACCT_HAS_RESTARTS = {}
_SACCT_LOCK = Lock()
# The states in which Slurm has ended an attempt, also one that it requeued or whose node failed.
_SLURM_ENDED = frozenset(
    (
        "COMPLETED",
        "FAILED",
        "CANCELLED",
        "TIMEOUT",
        "OUT_OF_MEMORY",
        "NODE_FAIL",
        "PREEMPTED",
        "REQUEUED",
        "DEADLINE",
        "BOOT_FAIL",
    )
)
_INVALID_RESTARTS = re.compile(rb'^sacct: error: Invalid field requested: "Restarts"\s*$', re.MULTILINE)


def run_sacct(argv, run):
    """Retry an unsupported field once per executable in this endpoint process."""
    if argv[-2:-1] != ["-o"] or argv[-1] not in _SACCT_FORMATS:
        return run(argv)
    executable = argv[0]
    with _SACCT_LOCK if executable not in _SACCT_HAS_RESTARTS else nullcontext():
        if _SACCT_HAS_RESTARTS.get(executable) is not False:
            result = run(argv)
            if not result.returncode or not _INVALID_RESTARTS.search(result.stderr):
                if result.returncode == 0:
                    _SACCT_HAS_RESTARTS.setdefault(executable, True)
                return result
            _SACCT_HAS_RESTARTS[executable] = False
    return run(argv[:-1] + [_SACCT_FORMATS[argv[-1]]])


def _read_file(directory, name, limit):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError("invalid or oversized seal file")
        data = source.read(limit + 1)
        if len(data) > limit:
            raise ValueError("seal file exceeds limit")
        return data


def receipts(args, ctx):
    """Return the newest receipt and its digest-named manifest as base64."""
    if set(args) - {"run_directory", "after"} or not isinstance(args.get("run_directory"), str):
        raise ValueError("run_directory is required")
    after = args.get("after", 0)
    if type(after) is not int or after < 0:
        raise ValueError("after must be nonnegative")
    root = os.open(args["run_directory"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        state = os.open("state", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root)
        try:
            numbers = [int(m.group(1)) for name in os.listdir(state) if (m := _RECEIPT.fullmatch(name))]
            if not numbers or max(numbers) <= after:
                return {"receipt": None}
            number = max(numbers)
            receipt = json.loads(_read_file(state, "seal.{}.json".format(number), _MAX_RECEIPT).decode("utf-8"))
            if not isinstance(receipt, dict) or receipt.get("schema") != 1:
                raise ValueError("invalid seal receipt")
            digest = receipt.get("digest")
            if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
                raise ValueError("invalid seal digest")
            filename = digest + ".jsonl.gz"
            if receipt.get("manifest_file") != filename:
                raise ValueError("invalid manifest filename")
            info = os.stat(filename, dir_fd=state, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("manifest is not a regular file")
            result = {"number": number, "receipt": receipt, "manifest_size": info.st_size}
            if info.st_size <= _MAX_MANIFEST:
                data = _read_file(state, filename, _MAX_MANIFEST)
                result["manifest_b64"] = base64.b64encode(data).decode("ascii")
            return result
        finally:
            os.close(state)
    finally:
        os.close(root)


def _guard(args, ctx):
    try:
        return receipts(args, ctx)
    except (OSError, ValueError, UnicodeError) as exc:
        raise OpError("seal_receipt_unavailable", str(exc)) from exc


OPS = {"reconcile_receipts": _guard}


def direct_seal(args, ctx):
    """Seal a small stopped tree, reusing a receipt left by a lost reply."""
    import fcntl
    from pathlib import Path
    from . import seal

    if set(args) - {"run_directory", "inline_max_files", "after"} or not isinstance(args.get("run_directory"), str):
        raise ValueError("invalid direct seal request")
    maximum = args["inline_max_files"]
    if type(maximum) is not int or maximum < 0:
        raise ValueError("invalid inline limit")
    root = Path(args["run_directory"])
    with (root / "state" / "submit.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        existing = receipts({"run_directory": str(root), "after": args.get("after", 0)}, ctx)
        if existing["receipt"] is not None:
            return {"status": "existing"}
        if list((root / "state").glob("reconcile.rrun-seal-*.started")):
            return {"status": "job_started"}
        snapshot = seal._snapshot(root)
        count = sum(1 for value in snapshot.values() if stat.S_ISREG(value[0]))
        if count > maximum:
            return {"status": "too_large", "file_count": count}

        def report(message):
            # This seal has no job log of its own; the line is written before the trees are sealed.
            with (root / "logs" / "reconcile.share.log").open("a", encoding="utf-8") as out:
                os.fchmod(out.fileno(), 0o640)
                out.write(message + "\n")

        seal.seal(root, report=report)
        return {"status": "sealed", "file_count": count}


OPS["reconcile_direct_seal"] = direct_seal


def inspect_state(args, ctx):
    """Read seal submission markers and cleanup receipts before reconciliation writes."""
    if set(args) != {"run_directory"} or not isinstance(args["run_directory"], str):
        raise ValueError("run_directory is required")
    root = os.open(args["run_directory"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        state = os.open("state", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root)
        try:
            markers, cleanup, owners = [], [], {}
            for name in sorted(os.listdir(state)):
                if re.fullmatch(r"reconcile\.rrun-seal-[1-9][0-9]*\.(?:started|id)", name):
                    markers.append({"name": name, "value": _read_file(state, name, 4096).decode("utf-8").strip()})
                owner_match = re.fullmatch(r"scratch_owner\.([A-Za-z0-9_.-]+\.r[0-9]+)\.json", name)
                if owner_match:
                    try:
                        owner = json.loads(_read_file(state, name, _MAX_RECEIPT))
                        owners[owner_match[1]] = owner.get("scratch_path") if isinstance(owner, dict) else None
                    except (OSError, ValueError, UnicodeError):
                        owners[owner_match[1]] = None
                match = re.fullmatch(r"cleanup\.([A-Za-z0-9_.-]+\.r[0-9]+)", name)
                if name.startswith("cleanup.") and not match:
                    cleanup.append({"attempt": name[len("cleanup.") :], "error": "invalid cleanup receipt name"})
                if match:
                    try:
                        value = json.loads(_read_file(state, name, _MAX_RECEIPT).decode("utf-8"))
                        if not isinstance(value, dict) or value.get("schema") != 1:
                            raise ValueError("invalid cleanup receipt")
                        cleanup.append({"attempt": match[1], "receipt": value})
                    except (OSError, ValueError, UnicodeError) as exc:
                        cleanup.append({"attempt": match[1], "error": str(exc)})
            for attempt in sorted(set(owners) - {item["attempt"] for item in cleanup}):
                cleanup.append(
                    {
                        "attempt": attempt,
                        "receipt": {"scratch_path": owners[attempt]},
                        "error": "cleanup receipt is missing",
                    }
                )
            for item in cleanup:
                if item["attempt"] in owners:
                    item["owner_path"] = owners[item["attempt"]]
            submissions = []
            for marker in markers:
                if not marker["name"].endswith(".started"):
                    continue
                name = marker["name"][len("reconcile.") : -len(".started")]
                try:
                    intent = json.loads(_read_file(state, "reconcile." + name + ".intent", _MAX_RECEIPT))
                    if not isinstance(intent, dict) or intent.get("job", {}).get("name") != name:
                        raise ValueError("seal intent differs from its started marker")
                    submissions.append({"name": name, "intent": intent})
                except (OSError, ValueError, UnicodeError, AttributeError) as exc:
                    submissions.append({"name": name, "error": str(exc)})
            from . import launcher

            try:
                launch = json.loads(_read_file(root, "launch.json", _MAX_RECEIPT))
                kind, scratch_root = launcher.scratch_location(launch)
                node_local = kind == "node" if scratch_root else None
                frozen_driver = launch.get("driver")
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                node_local = None
                scratch_root = None
                frozen_driver = None
            return {
                "seal_markers": markers,
                "seal_submissions": submissions,
                "cleanup": cleanup,
                "node_local": node_local,
                "scratch_root": scratch_root,
                "driver": frozen_driver,
            }
        finally:
            os.close(state)
    finally:
        os.close(root)


OPS["reconcile_inspect"] = inspect_state


def _command(argv):
    import subprocess

    env = dict(os.environ, LC_ALL="C", TZ="UTC", SLURM_TIME_FORMAT="%s")

    def run(command):
        return subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30, env=env)

    result = run_sacct(argv, run) if argv[-2:] == ["-o", SACCT_FIELDS] else run(argv)
    if result.returncode:
        raise ValueError("scheduler command failed: " + result.stderr.decode("utf-8", "replace")[-1024:])
    return result.stdout.decode("utf-8")


def _accounting_row(line):
    row = line.split("|")
    if len(row) == 12 and not row[-1]:
        row.pop()
    return row


def _array_contains(spec, index):
    if not isinstance(spec, str) or not spec:
        return False
    pieces = spec.split("%")
    if len(pieces) > 2 or (len(pieces) == 2 and (not pieces[1].isdigit() or int(pieces[1]) <= 0)):
        return False
    found = False
    for part in pieces[0].split(","):
        match = re.fullmatch(r"([0-9]+)(?:-([0-9]+)(?::([0-9]+))?)?", part)
        if not match:
            return False
        first = int(match[1])
        last = int(match[2] or match[1])
        step = int(match[3] or 1)
        if last < first or step <= 0:
            return False
        found = found or (first <= index <= last and (index - first) % step == 0)
    return found


def _slurm_evidence(args, state, attempt, owner):
    """Recheck accounting, queue, cgroup tracking and every allocated node."""
    match = re.fullmatch(r"([0-9]+)(?:\.([0-9]+))?\.r([0-9]+)", attempt)
    if not match:
        raise ValueError("unsupported attempt identity")
    base, index, restart = match.groups()
    scheduler_id = base + ("_" + index if index is not None else "")
    matches = []
    for job in args["job_ids"]:
        if not isinstance(job, dict) or set(job) != {"id", "array_spec"} or not isinstance(job["id"], str):
            raise ValueError("invalid registered job identity")
        known_id = job["id"].split(";", 1)[0]
        if index is None:
            matched = known_id == base and job["array_spec"] is None
        else:
            matched = known_id == scheduler_id or (known_id == base and _array_contains(job["array_spec"], int(index)))
        if matched:
            matches.append(job)
    # An abandoned run may never have learned a job's ID; the attempt's own record in the run's folder names it then.
    if len(matches) != 1 and (matches or not args.get("abandoned")):
        raise ValueError("attempt does not uniquely match a registered payload job or array task")
    started = int(_read_file(state, "attempt_started." + attempt, 64).strip())
    commands = args["commands"]

    def command(name):
        return commands.get(name, name)

    config = _command([command("scontrol"), "show", "config"])
    if not re.search(r"(?m)^\s*ProctrackType\s*=\s*proctrack/cgroup\s*$", config):
        raise ValueError("Slurm cgroup process tracking is unconfirmed")
    queue = _command([command("squeue"), "-h", "-r", "-u", args["user"], "-o", "%i|%T|%r"])
    for line in queue.splitlines():
        fields = line.split("|")
        if len(fields) != 3:
            raise ValueError("invalid queue response")
        if fields[0].split("_", 1)[0] == base:
            raise ValueError("Slurm job is still in the queue")
    accounting = _command(
        [command("sacct"), "-n", "-P", "--duplicates", "-S", args["since"], "-u", args["user"], "-o", SACCT_FIELDS]
    )
    matches = []
    for line in accounting.splitlines():
        row = _accounting_row(line)
        if len(row) not in (10, 11):
            raise ValueError("invalid Slurm accounting response")
        if row[1] != scheduler_id:
            continue
        if row[5].isdigit() and row[6].isdigit() and int(row[5]) <= started <= int(row[6]):
            if len(row) == 11 and row[10].isdigit() and int(row[10]) != int(restart):
                continue
            matches.append(row)
    if len(matches) != 1:
        raise ValueError("terminal accounting for this attempt is not uniquely confirmed")
    row = matches[0]
    if row[2].split()[0].rstrip("+").upper() not in _SLURM_ENDED:
        raise ValueError("accounting state does not certify stopped writers")
    for name in os.listdir(state):
        other = re.fullmatch(
            r"attempt_started\." + re.escape(base + ("." + index if index else "")) + r"\.r([0-9]+)", name
        )
        if other and int(other[1]) != int(restart):
            stamp = int(_read_file(state, name, 64).strip())
            if not (stamp < int(row[5]) if int(other[1]) < int(restart) else stamp > int(row[6])):
                raise ValueError("another attempt overlaps the accounting record")
    nodes, count = row[7], row[8]
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.\[\],-]*", nodes) or not count.isdigit() or int(count) < 1:
        raise ValueError("allocation nodes are missing")
    status = _command([command("scontrol"), "-o", "show", "node", nodes])
    seen = set()
    for line in status.splitlines():
        node = re.search(r"(?:^|\s)NodeName=(\S+)", line)
        state_match = re.search(r"(?:^|\s)State=(\S+)", line)
        if not node or not state_match or node[1] in seen:
            raise ValueError("incomplete Slurm node status")
        seen.add(node[1])
        base_state, *flags = state_match[1].upper().split("+")
        reason = re.search(r"(?:^|\s)Reason=(.*)", line)
        if (
            base_state not in {"IDLE", "ALLOCATED", "MIXED"}
            or set(flags) - {"DRAIN"}
            or ("DRAIN" in flags and (not reason or re.search(r"kill.*fail|fail.*kill", reason[1], re.I)))
        ):
            raise ValueError("Slurm node cannot confirm termination")
    host = None if owner is None else str(owner.get("host", "")).split(".", 1)[0]
    if len(seen) != int(count) or (host is not None and host not in {node.split(".", 1)[0] for node in seen}):
        raise ValueError("incomplete node status or owner host mismatch")
    return {
        "job_id": scheduler_id,
        "started": int(row[5]),
        "ended": int(row[6]),
        "nodes": nodes,
        "node_count": int(count),
    }


def _direct_evidence(args, attempt, owner):
    """Confirm the registered user unit and all descendants have stopped."""
    import socket
    import subprocess
    from . import launcher

    match = re.fullmatch(r"(direct-[0-9a-f]{12})\.r[0-9]+", attempt)
    registered = args["job_ids"].count({"id": match[1], "array_spec": None}) if match else 0
    if not match or (registered != 1 and (registered or not args.get("abandoned"))):
        raise ValueError("attempt does not uniquely match a registered direct job")
    if owner is None:
        # Another host finds no such unit, whether the job is over or only starting.
        from .server import identity

        if args.get("host") != identity()["host"]:
            raise ValueError("only the host that the run recorded can confirm its direct job: " + str(args.get("host")))
    elif owner.get("host") != socket.gethostname():
        raise ValueError("direct scratch owner is on another host")
    unit = "rrun-" + match[1] + ".service"
    properties = {"LoadState", "ActiveState", "KillMode", "ControlGroup"}
    command = args["commands"].get("systemctl", "systemctl")
    try:
        result = subprocess.run(
            [command, "--user", "show", "--all", "--property=" + ",".join(sorted(properties)), "--", unit],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except subprocess.SubprocessError as exc:
        raise ValueError("cannot query direct unit " + unit) from exc
    fields = {}
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if not sep or key not in properties or key in fields:
            raise ValueError("invalid systemd status for " + unit)
        fields[key] = value
    if (
        fields.keys() != properties
        or (result.returncode != 0 and (result.returncode != 1 or fields["LoadState"] != "not-found"))
        or fields["LoadState"] not in ("loaded", "not-found")
        or fields["ActiveState"] not in ("inactive", "failed")
        or fields["KillMode"] != "control-group"
    ):
        raise ValueError("systemd has not confirmed that " + unit + " stopped")
    group = fields["ControlGroup"]
    if group:
        if not group.startswith("/") or os.path.normpath(group) != group or os.path.basename(group) != unit:
            raise ValueError("invalid systemd control group for " + unit)
        parent, name = launcher._open_scratch_parent(_CGROUP_ROOT + group)
        try:
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            try:
                # The cgroup v2 populated flag counts processes in descendant groups too.
                events = _read_file(fd, "cgroup.events", 4096)
                if re.findall(rb"(?m)^populated (\d+)$", events) != [b"0"]:
                    raise ValueError("systemd control group is not confirmed empty for " + unit)
            finally:
                os.close(fd)
        finally:
            os.close(parent)
    return {"unit": unit, **fields}


def _check_scratch(path, tree):
    from . import launcher

    if launcher._mounts_inside(path):
        raise ValueError("scratch contains a mount point")
    for directory, dirs, files in os.walk(tree, followlinks=False, onerror=lambda error: (_ for _ in ()).throw(error)):
        for name in dirs + files:
            # A link is removed as a link and never followed, so only a mount could lead the removal outside.
            if os.path.ismount(os.path.join(directory, name)):
                raise ValueError("scratch contains a mount point")
            if (name == ".rrun-owner.json" and directory != tree) or name == ".xfer-owner":
                raise ValueError("scratch contains an open child or transfer")


def _check_inside(fd, owner):
    """Accept a folder as this attempt's by its owner record, or as one whose creation or removal was cut short."""
    try:
        data = _read_file(fd, ".rrun-owner.json", _MAX_RECEIPT)
    except FileNotFoundError:
        data = b""
    try:
        if json.loads(data) == owner:
            return
    except ValueError:
        pass
    if not (
        os.fstat(fd).st_uid == os.geteuid()
        and set(os.listdir(fd)) <= {".rrun-owner.json"}
        and (json.dumps(owner, sort_keys=True) + "\n").encode().startswith(data)
    ):
        raise ValueError("scratch is not empty and its inside owner record is missing or differs from the outside one")


def check_above(folder):
    """Refuse to take an attempt's folder as gone when the folder above it is missing too."""
    if not os.path.isdir(folder):
        raise ValueError("scratch cannot be checked, its file system may not be mounted; missing folder: " + folder)


GONE = "the attempt is over and its scratch folder was already gone"


def _removed(state_path, attempt, path, reason, evidence):
    from . import launcher

    value = {"schema": 1, "state": "removed", "reason": reason, "scratch_path": path, "evidence": evidence}
    launcher._replace_json(state_path / ("cleanup." + attempt), value)
    return {"attempt": attempt, "state": "removed", "path": path, "reason": reason}


def _not_created(state_path, attempt, evidence):
    from . import launcher

    reason = "the attempt is over and its scratch folder was never created"
    value = {"schema": 1, "state": "not_created", "reason": reason, "scratch_path": None, "evidence": evidence}
    launcher._replace_json(state_path / ("cleanup." + attempt), value)
    return {"attempt": attempt, "state": "not_created", "reason": reason}


def _atomic_marker(path, data):
    """Publish a fully written marker before removing its target."""
    import tempfile

    fd, temporary = tempfile.mkstemp(prefix=".cleanup-marker-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, str(path))
        directory = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        os.unlink(temporary)


def recover_shared(args, ctx):
    """Recover one shared scratch only when all positive evidence is present."""
    import fcntl
    from pathlib import Path
    from . import launcher

    if set(args) - {
        "run_directory",
        "run_id",
        "attempt",
        "expected_root",
        "job_ids",
        "user",
        "since",
        "commands",
        "on_node",
        "host",
        "abandoned",
    } or not {
        "run_directory",
        "run_id",
        "attempt",
        "expected_root",
        "job_ids",
        "user",
        "since",
        "commands",
    } <= set(args):
        raise ValueError("invalid recovery request")
    root = Path(args["run_directory"])
    attempt = args["attempt"]
    if not isinstance(attempt, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+\.r[0-9]+", attempt):
        raise ValueError("invalid attempt")
    state_path = root / "state"
    with (state_path / "submit.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        state = os.open(str(state_path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        parent_fd = None
        fd = None
        try:
            root_fd = os.open(str(root), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                launch = json.loads(_read_file(root_fd, "launch.json", _MAX_RECEIPT))
            finally:
                os.close(root_fd)
            driver = launch.get("driver")
            if (
                launch.get("run_id") != args["run_id"]
                or launch.get("dir_run") != str(root)
                or driver not in ("slurm", "direct")
            ):
                raise ValueError("launch identity or scheduler differs")
            on_node = args.get("on_node", False)
            if type(on_node) is not bool:
                raise ValueError("invalid recovery mode")
            kind, scratch_root = launcher.scratch_location(launch)
            receipt = json.loads(_read_file(state, "cleanup." + attempt, _MAX_RECEIPT))
            if receipt.get("state") == "removed":
                return {
                    "attempt": attempt,
                    "state": "removed",
                    "path": receipt.get("scratch_path"),
                    "reason": receipt.get("reason"),
                }
            if receipt.get("state") == "not_created":
                return {"attempt": attempt, "state": "not_created", "reason": receipt.get("reason")}
            if receipt.get("state") != "pending":
                raise ValueError("cleanup receipt is invalid")
            # A job that ended while it created the folder left no path in the receipt; the owner record has it.
            interrupted = "scratch_path" in receipt and receipt["scratch_path"] is None

            def confirm(owner):
                if driver == "direct":
                    return _direct_evidence(args, attempt, owner)
                return _slurm_evidence(args, state, attempt, owner)

            owner_name = "scratch_owner." + attempt + ".json"
            try:
                owner = json.loads(_read_file(state, owner_name, _MAX_RECEIPT))
            except FileNotFoundError:
                if interrupted:
                    # The owner record precedes mkdir, so there is no folder anywhere to look for.
                    evidence = confirm(None)
                    if os.path.lexists(str(state_path / owner_name)):
                        raise ValueError("the attempt was still creating its scratch folder")
                    return _not_created(state_path, attempt, evidence)
                # Launchers up to 0.2.0 removed the record after the folder and before they wrote the receipt.
                owner = None
            if (kind == "node" and bool(scratch_root)) != on_node:
                raise ValueError("scratch recovery is running on the wrong host")
            target = owner.get("scratch_path") if interrupted else receipt["scratch_path"]
            if scratch_root != args["expected_root"]:
                raise ValueError("frozen scratch root changed during recovery")
            if (
                not isinstance(scratch_root, str)
                or not os.path.isabs(scratch_root)
                or ".." in Path(scratch_root).parts
                or not launcher.is_attempt_scratch(target, scratch_root, attempt, str(root))
            ):
                raise ValueError("scratch path is outside its frozen place")
            if owner is not None and (
                owner.get("schema") != 1
                or owner.get("run_id") != args["run_id"]
                or owner.get("attempt") != attempt
                or owner.get("scratch_path") != target
                or owner.get("job") != attempt.split(".", 1)[0]
            ):
                raise ValueError("outside owner record differs from the attempt")
            evidence = confirm(owner)
            if on_node and driver == "slurm":
                if owner is None:
                    # No record names the node to look on, and the record went only after the folder.
                    return _removed(state_path, attempt, target, GONE, evidence)
                import socket

                if (
                    not os.environ.get("SLURM_JOB_ID")
                    or socket.gethostname().split(".", 1)[0] != owner["host"].split(".", 1)[0]
                ):
                    raise ValueError("node recovery job is not on the owner node")
            physical = os.path.join(os.path.realpath(scratch_root), os.path.basename(target))
            marker_name = "reconcile.cleanup." + attempt + ".json"
            if not on_node:
                check_above(scratch_root)
            try:
                parent_fd, leaf = launcher._open_scratch_parent(physical)
            except FileNotFoundError:
                # A node may clear its disk after each job, or give each job its own; elsewhere this is no answer.
                if not on_node:
                    raise
            else:
                if not os.path.samestat(os.fstat(parent_fd), os.stat(scratch_root)):
                    raise ValueError("scratch root changed: " + scratch_root)
                try:
                    fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
                except FileNotFoundError:
                    pass
            if fd is None:
                try:
                    saved = json.loads(_read_file(state, marker_name, _MAX_RECEIPT))
                except FileNotFoundError:
                    if interrupted:
                        return _not_created(state_path, attempt, evidence)
                    return _removed(state_path, attempt, target, GONE, evidence)
                if (owner is not None and saved.get("owner") != owner) or saved.get("path") != target:
                    raise ValueError("removal marker does not match the scratch owner")
                reason = "target absent after a verified removal attempt"
                return _removed(state_path, attempt, target, reason, saved["evidence"])
            if owner is None:
                raise ValueError("scratch exists but its outside owner record is missing")
            _check_inside(fd, owner)
            _check_scratch(physical, "/proc/self/fd/" + str(fd))
            current = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
            if not os.path.samestat(current, os.fstat(fd)):
                raise ValueError("scratch target changed")
            if json.loads(_read_file(state, owner_name, _MAX_RECEIPT)) != owner:
                raise ValueError("outside owner changed during preflight")
            if not os.path.isdir("/proc/self/fd"):
                raise ValueError("safe directory removal unavailable")
            marker = {
                "owner": owner,
                "path": target,
                "device": current.st_dev,
                "inode": current.st_ino,
                "evidence": evidence,
            }
            marker_bytes = (json.dumps(marker, sort_keys=True, separators=(",", ":")) + "\n").encode()
            try:
                _atomic_marker(state_path / marker_name, marker_bytes)
            except FileExistsError:
                saved = json.loads(_read_file(state, marker_name, _MAX_RECEIPT))
                # Another login node can give a network file system another device number.
                if any(saved.get(key) != marker[key] for key in ("owner", "path", "inode")):
                    raise ValueError("removal marker differs from the current scratch target")
            launcher.remove_folder(parent_fd, leaf, [current.st_dev, current.st_ino], keep_owner=True)
            reason = (
                "stopped systemd unit and matching owner records"
                if driver == "direct"
                else "terminal Slurm accounting, healthy nodes, and matching owner records"
            )
            return _removed(state_path, attempt, target, reason, evidence)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            return {"attempt": attempt, "state": "pending", "reason": str(exc)}
        finally:
            os.close(state)
            for opened in (fd, parent_fd):
                if opened is not None:
                    os.close(opened)


OPS["reconcile_recover_shared"] = recover_shared


def node_job_name(attempt):
    import hashlib

    return "rrun-clean-" + hashlib.sha256(attempt.encode()).hexdigest()[:12]


def submit_node_recovery(args, ctx):
    """Submit one pinned recovery job; an ambiguous started job is never repeated."""
    import fcntl
    from pathlib import Path
    import shlex
    from . import submit

    fields = {
        "run_directory",
        "run_id",
        "attempt",
        "expected_root",
        "job_ids",
        "user",
        "since",
        "commands",
        "program",
        "launcher",
        "python",
    }
    if set(args) - {"abandoned"} != fields or any(
        not isinstance(args[key], str) for key in ("program", "launcher", "python")
    ):
        raise ValueError("invalid node recovery request")
    root = Path(args["run_directory"])
    attempt = args["attempt"]
    if not isinstance(attempt, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?\.r[0-9]+", attempt):
        raise ValueError("invalid node recovery attempt")
    state_path = root / "state"
    name = node_job_name(attempt)
    stem = "reconcile." + name
    state = os.open(str(state_path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        owner = json.loads(_read_file(state, "scratch_owner." + attempt + ".json", _MAX_RECEIPT))
        if owner.get("run_id") != args["run_id"] or owner.get("attempt") != attempt:
            raise ValueError("node owner does not match the run and attempt")
        _slurm_evidence(args, state, attempt, owner)
        node = owner.get("host", "").split(".", 1)[0]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", node):
            raise ValueError("invalid owner node")
    finally:
        os.close(state)
    node_args = {
        key: args[key]
        for key in ("run_directory", "run_id", "attempt", "expected_root", "job_ids", "user", "since", "commands")
    }
    node_args["on_node"] = True
    if args.get("abandoned"):
        node_args["abandoned"] = True
    source = base64.b64encode(args["program"].encode()).decode("ascii")
    # The run's own launcher may be an older one without what this recovery calls, so the job carries the current one.
    support = base64.b64encode(args["launcher"].encode()).decode("ascii")
    payload = base64.b64encode(json.dumps(node_args, sort_keys=True).encode()).decode("ascii")
    bootstrap = """import base64, json, sys, types
pkg = types.ModuleType("rrun"); pkg.__path__ = []; sys.modules["rrun"] = pkg
ep = types.ModuleType("rrun.endpoint"); ep.__path__ = []; sys.modules["rrun.endpoint"] = ep
server = types.ModuleType("rrun.endpoint.server"); server.OpError = Exception; sys.modules[server.__name__] = server
def load(name, source):
    module = types.ModuleType("rrun.endpoint." + name); module.__package__ = "rrun.endpoint"
    sys.modules[module.__name__] = module
    exec(compile(base64.b64decode(source), "<" + name + ">", "exec"), module.__dict__)
    return module
load("launcher", sys.argv[2])
result = load("reconcile", sys.argv[1]).recover_shared(json.loads(base64.b64decode(sys.argv[3])), None)
print(json.dumps(result, sort_keys=True))
sys.exit(0 if result["state"] in ("removed", "not_created") else 1)
"""
    command = (args["python"], "-c", bootstrap, source, support, payload)
    script = "#!/bin/sh\nexec " + " ".join(shlex.quote(v) for v in command) + "\n"
    job = {"name": name, "user": args["user"], "since": args["since"], "direct_job_id": None}
    intent = json.dumps({"node": node, "script": script, "run_id": args["run_id"]}, sort_keys=True).encode()
    with (state_path / "submit.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        frozen = state_path / (stem + ".intent")
        try:
            submit._atomic_once(frozen, intent)
        except FileExistsError:
            if frozen.read_bytes() != intent:
                raise ValueError("node recovery intent changed")
        script_path = state_path / (stem + ".sh")
        try:
            submit._atomic_once(script_path, script.encode())
        except FileExistsError:
            if script_path.read_text() != script:
                raise ValueError("node recovery script changed")
        os.chmod(script_path, 0o700)
        marker, receipt = state_path / (stem + ".started"), state_path / (stem + ".id")
        previously_recorded = receipt.exists()
        if previously_recorded:
            if not marker.exists():
                raise ValueError("node recovery ID has no started marker")
            job_id = receipt.read_text().strip()
            if not submit._SLURM_ID.fullmatch(job_id):
                raise ValueError("invalid node recovery job ID")
        elif marker.exists():
            job_id, reason = submit._find("slurm", args["commands"], args["run_id"], job)
            if job_id is None:
                return {"state": "pending", "reason": "node recovery job unknown: " + reason}
            submit._atomic_once(receipt, (job_id + "\n").encode())
        else:
            submit._exclusive(marker, b"started\n")
            command = args["commands"].get("sbatch", "sbatch")
            argv = [
                command,
                "--parsable",
                "--nodes=1",
                "--ntasks=1",
                "--nodelist=" + node,
                "--comment=" + args["run_id"] + ":" + name,
                "--output=" + str(state_path / (stem + ".out")),
                str(script_path),
            ]
            status, output, error = submit._run(argv)
            if status != 0 or not submit._SLURM_ID.fullmatch(output.strip()):
                return {"state": "pending", "reason": "node recovery submission unknown: " + error}
            job_id = output.strip()
            ctx.checkpoint("ep.scheduler_returned")
            submit._atomic_once(receipt, (job_id + "\n").encode())
    reason = _node_job_status(args, job_id) if previously_recorded else "node recovery job submitted"
    return {"state": "pending", "reason": reason, "id": job_id}


def _node_job_status(args, job_id):
    """Explain a previously submitted recovery job without resubmitting it."""
    import subprocess

    commands = args["commands"]
    try:
        queue = _command([commands.get("squeue", "squeue"), "-h", "-r", "-u", args["user"], "-o", "%i|%T|%r"])
        target = job_id.split(";", 1)[0]
        for line in queue.splitlines():
            fields = line.split("|")
            if len(fields) != 3:
                raise ValueError("invalid recovery queue response")
            if fields[0] == target:
                return "node recovery job is queued or running"
        accounting = _command(
            [
                commands.get("sacct", "sacct"),
                "-n",
                "-P",
                "--duplicates",
                "-S",
                args["since"],
                "-u",
                args["user"],
                "-o",
                SACCT_FIELDS,
            ]
        )
        matches = [
            row
            for line in accounting.splitlines()
            if len(row := _accounting_row(line)) in (10, 11) and row[1] == target
        ]
        if len(matches) == 1 and matches[0][6].isdigit():
            return "node recovery job ended {} without a cleanup receipt".format(matches[0][2])
    except (OSError, ValueError, UnicodeError, subprocess.SubprocessError):
        pass
    return "node recovery job status is unconfirmed"


OPS["reconcile_node_recovery"] = submit_node_recovery


def manifest_chunk(args, ctx):
    """Read one bounded chunk from the digest-named regular manifest."""
    if set(args) != {"run_directory", "digest", "offset"} or not isinstance(args["run_directory"], str):
        raise ValueError("invalid manifest request")
    digest, offset = args["digest"], args["offset"]
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest) or type(offset) is not int or offset < 0:
        raise ValueError("invalid digest or offset")
    root = os.open(args["run_directory"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        state = os.open("state", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root)
        try:
            fd = os.open(digest + ".jsonl.gz", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=state)
            with os.fdopen(fd, "rb") as source:
                before = os.fstat(source.fileno())
                if not stat.S_ISREG(before.st_mode) or offset > before.st_size:
                    raise ValueError("invalid manifest file or offset")
                source.seek(offset)
                data = source.read(1024 * 1024)
                after = os.fstat(source.fileno())
                if (before.st_size, before.st_mtime_ns, before.st_ino) != (
                    after.st_size,
                    after.st_mtime_ns,
                    after.st_ino,
                ):
                    raise ValueError("manifest changed while reading")
                return {
                    "data": base64.b64encode(data).decode("ascii"),
                    "offset": offset + len(data),
                    "size": before.st_size,
                }
        finally:
            os.close(state)
    finally:
        os.close(root)


OPS["reconcile_manifest_chunk"] = manifest_chunk


def find_seal_job(args, ctx):
    """Inspect a started seal intent without submitting or writing an ID receipt."""
    from . import submit

    if set(args) != {"run_directory", "run_id", "driver", "name", "commands"}:
        raise ValueError("invalid seal inspection request")
    name = args["name"]
    if not isinstance(name, str) or not re.fullmatch(r"rrun-seal-[1-9][0-9]{0,19}", name):
        raise ValueError("invalid seal job name")
    root = os.open(args["run_directory"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        state = os.open("state", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root)
        try:
            stem = "reconcile." + name
            _read_file(state, stem + ".started", 4096)
            intent = json.loads(_read_file(state, stem + ".intent", _MAX_RECEIPT))
            if (
                intent.get("run_id") != args["run_id"]
                or intent.get("driver") != args["driver"]
                or intent.get("job", {}).get("name") != name
            ):
                raise ValueError("seal intent differs from the run")
            try:
                value = _read_file(state, stem + ".id", 4096).decode("utf-8").strip()
            except FileNotFoundError:
                value, reason = submit._find(args["driver"], args["commands"], args["run_id"], intent["job"])
                if value is None:
                    return {"status": "unknown", "reason": reason}
            valid = (
                submit._SLURM_ID
                if args["driver"] == "slurm"
                else submit._TORQUE_ID
                if args["driver"] == "torque"
                else submit._DIRECT_ID
            )
            if not valid.fullmatch(value):
                raise ValueError("invalid recovered seal job ID")
            return {"status": "submitted", "id": value}
        finally:
            os.close(state)
    finally:
        os.close(root)


OPS["reconcile_find_seal"] = find_seal_job
