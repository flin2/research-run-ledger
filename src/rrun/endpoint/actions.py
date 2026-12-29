# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Endpoint operations for run actions."""

import json
import os
from pathlib import Path

import re
import selectors
import shlex
import shutil
import stat
import struct
import subprocess
import time

from .server import OpError

EXEC_MAX_BYTES = 1024 * 1024
EXEC_CHUNK = 16 * 1024
EXEC_HEADER = struct.Struct("!BI")


def _send_output(connection, stream, data):
    connection.sendall(EXEC_HEADER.pack(stream, len(data)) + data)


def _stream_process(connection, process):
    sizes = [0, 0]
    truncated = [False, False]
    with selectors.DefaultSelector() as selector:
        selector.register(connection, selectors.EVENT_READ, None)
        selector.register(process.stdout, selectors.EVENT_READ, 0)
        selector.register(process.stderr, selectors.EVENT_READ, 1)
        while len(selector.get_map()) > 1:
            exited = process.poll() is not None
            ready = selector.select(0 if exited else 0.2)
            if exited and not ready:
                break
            for key, _ in ready:
                stream = key.data
                if stream is None:
                    raise BrokenPipeError("exec output channel closed")
                data = os.read(key.fd, EXEC_CHUNK)
                if not data:
                    selector.unregister(key.fileobj)
                    continue
                limit = EXEC_MAX_BYTES - sizes[stream]
                if limit:
                    chunk = data[:limit]
                    _send_output(connection, stream, chunk)
                    sizes[stream] += len(chunk)
                if len(data) > limit:
                    truncated[stream] = True
                    if exited:
                        selector.unregister(key.fileobj)

        while process.poll() is None:
            if selector.select(0.2):
                raise BrokenPipeError("exec output channel closed")
    return truncated


def _allocation(argv, options):
    query = options.get("query")
    identifier = options["id"]
    if query is not None:
        try:
            result = subprocess.run(
                query,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=20,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise OpError("scheduler_down", f"cannot resolve Slurm array allocation: {exc}") from exc
        if result.returncode != 0:
            raise OpError("scheduler_down", "squeue failed while resolving the Slurm array allocation")
        identifier = result.stdout.strip().decode("ascii", "replace")
        if not re.fullmatch(r"[0-9]+", identifier):
            raise OpError("exec_job_unavailable", "Slurm did not report one running allocation for the array task")
    return [options["srun"], "--jobid=" + identifier, "--overlap", "--ntasks=1", "--", *argv]


def exec_argv(args, ctx):
    """Run a vector in the run directory and send bounded stdout and stderr frames."""
    with ctx.channel(args["channel_token"]) as connection:
        directory, argv = args["run_directory"], args["argv"]
        if not os.path.isabs(directory) or not os.path.isdir(directory) or os.path.islink(directory):
            raise OpError("run_directory_missing", "the recorded run directory is unavailable")
        if (
            not isinstance(argv, list)
            or not argv
            or not argv[0]
            or not all(isinstance(arg, str) and "\0" not in arg for arg in argv)
        ):
            raise ValueError("argv must be a nonempty executable and a list of strings")
        if "slurm" in args:
            argv = _allocation(argv, args["slurm"])
        try:
            process = subprocess.Popen(
                argv, cwd=directory, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE
            )
        except OSError as exc:
            if not os.path.isdir(directory):
                raise OpError("run_directory_missing", "the recorded run directory is unavailable") from exc
            _send_output(connection, 1, (str(exc) + "\n").encode("utf-8", "replace")[:EXEC_CHUNK])
            status = 127 if isinstance(exc, FileNotFoundError) else 126
            truncated = [False, False]
        else:
            with process:
                try:
                    truncated = _stream_process(connection, process)
                    status = process.wait()
                finally:
                    if process.poll() is None:
                        process.kill()
    return {
        "exit_status": status if status >= 0 else 128 - status,
        "stdout_truncated": truncated[0],
        "stderr_truncated": truncated[1],
    }


_COMPUTE_CHECK = """\
import json
import os
from pathlib import Path
import pwd
import sys
import tempfile

directory = Path(__file__).parent
result = directory / "result.json"
if sys.version_info < (3, 8):
    sys.exit(1)

checks = [{"name": "compute.interpreter", "ok": True, "value": {
    "version": sys.version.split()[0], "path": sys.executable}, "fix": None}]
places = json.loads((directory / "places.json").read_text(encoding="utf-8"))
os.environ.setdefault("USER", pwd.getpwuid(os.geteuid()).pw_name)
for name, path in places.items():
    path = os.path.expanduser(os.path.expandvars(path))
    fix = None
    error = None
    try:
        if name == "compute.node_scratch":
            import launcher

            if "$" in path:
                raise ValueError("node scratch may use only $HOME and $USER")
            launcher.make_node_place(os.path.normpath(path))
        with tempfile.TemporaryFile(dir=path):
            pass
    except (OSError, ValueError) as exc:
        error = str(exc)
        fix = "check the scratch path and write access from compute nodes"
    checks.append({"name": name, "ok": error is None, "value": {"path": path, "error": error}, "fix": fix})
pending = directory / "result.tmp"
pending.write_text(json.dumps(checks), encoding="utf-8")
pending.replace(result)
"""


def _check_result(name, value, fix):
    return [{"name": name, "ok": False, "value": value, "fix": fix}]


def _write_probe(directory, args, python):
    script = directory / "probe.sh"
    result = directory / "result.json"
    interpreter_error = _check_result(
        "compute.interpreter",
        {"path": python},
        "make [ssh] python 3.8 or newer available at the same path on compute nodes",
    )
    (directory / "state").mkdir()
    (directory / "probe.py").write_text(_COMPUTE_CHECK, encoding="utf-8")
    (directory / "launcher.py").write_text(args["launcher"], encoding="utf-8")
    (directory / "places.json").write_text(json.dumps(args["places"]), encoding="utf-8")
    directives = args["directives"]
    if any("\n" in line or "\r" in line for line in directives):
        raise ValueError("invalid scheduler directive")
    fallback = shlex.quote(json.dumps(interpreter_error))
    status_path = shlex.quote(str(result))
    pending = shlex.quote(str(directory / "result.tmp"))
    script.write_text(
        "#!/usr/bin/env bash\n"
        + "\n".join(directives)
        + "\n"
        + f"{shlex.quote(python)} {shlex.quote(str(directory / 'probe.py'))}\n"
        + f"if [ ! -f {status_path} ]; then\n"
        + f"  printf '%s\\n' {fallback} > {pending} && mv -- {pending} {status_path}\n"
        + "fi\n",
        encoding="utf-8",
    )
    script.chmod(0o700)
    return result


def _stop_probe(scheduler, submitted, direct_id):
    slurm_id, sep, cluster = submitted.partition(";")
    slurm = ["scancel"]
    if sep:
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", cluster):
            return
        slurm.append("--clusters=" + cluster)
    commands = {
        "slurm": [*slurm, slurm_id],
        "torque": ["qdel", submitted],
        "direct": ["systemctl", "--user", "stop", f"rrun-{direct_id}.service"],
    }
    ids = {
        "slurm": r"[0-9]+",
        "torque": r"[0-9]+(?:\.[A-Za-z0-9][A-Za-z0-9_.-]*)?",
        "direct": r"direct-[0-9a-f]{12}",
    }
    identifiers = {"slurm": slurm_id, "torque": submitted, "direct": direct_id}
    if re.fullmatch(ids[scheduler], identifiers[scheduler]):
        try:
            subprocess.run(commands[scheduler], stdin=subprocess.DEVNULL, capture_output=True, timeout=5, check=False)
        except (OSError, subprocess.TimeoutExpired):
            pass


def _probe_job(directory, args, deadline):
    python = shutil.which(args["python"])
    if python is None:
        return _check_result(
            "compute.interpreter",
            {"path": args["python"]},
            "set [ssh] python to a Python 3.8 or newer available on login and compute nodes",
        )
    result = _write_probe(directory, args, os.path.abspath(python))
    try:
        submission = subprocess.run(
            args["argv"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=max(0.01, min(20, deadline - time.monotonic())),
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return _check_result("compute.job", str(exc), "check scheduler submission on this site")
    if submission.returncode:
        return _check_result(
            "compute.job",
            submission.stderr[-4096:].decode("utf-8", "replace"),
            "check scheduler submission and the site's [submit.defaults]",
        )
    while time.monotonic() < deadline:
        if result.is_file():
            with result.open(encoding="utf-8") as stream:
                return json.loads(stream.read(1024 * 1024))
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))
    _stop_probe(args["scheduler"], submission.stdout.decode("utf-8", "replace").strip(), args["direct_id"])
    return _check_result(
        "compute.job",
        "timed out waiting for a result",
        "check scheduler queue and compute-node access to [storage] root",
    )


def check_job(args, ctx):
    """Submit a one-minute probe in a reserved directory and read its compute-node result."""
    check_id = args["check_id"]
    root = Path(args["root"])
    if not re.fullmatch(r"[0-9a-f]{32}", check_id) or not root.is_absolute():
        raise ValueError("invalid site check ID or storage root")
    folder = args.get("folder", ".rrun-check")
    if re.fullmatch(r"\.rrun-check(\.[A-Za-z0-9_.-]+)?", folder) is None:
        raise ValueError("invalid site check folder")
    parent = root / folder
    directory = parent / check_id
    deadline = time.monotonic() + 120
    if ctx.deadline is not None:
        deadline = min(deadline, ctx.deadline - 8)
    try:
        parent.mkdir(mode=0o700, exist_ok=True)
        info = parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
            raise OSError(
                "the reserved site check directory must be owned by this account and not group/world writable"
            )
        directory.mkdir(mode=0o700)
    except OSError as exc:
        return _check_result("compute.job", str(exc), "check [storage] root and its .rrun-check directory")
    try:
        return _probe_job(directory, args, deadline)
    except (OSError, ValueError) as exc:
        return _check_result("compute.job", str(exc), "check access to the site check directory from compute nodes")
    finally:
        shutil.rmtree(directory)


OPS = {"exec_argv": exec_argv, "check_job": check_job}
