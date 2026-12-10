# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Actions on saved runs."""

import codecs
from concurrent.futures import ThreadPoolExecutor
import sys
import uuid

from rrun.codes import LedgerError
from rrun.commands import inspect, observe
from rrun.common.output import ToolError, render_result, stamp_observed, write_event
from rrun.endpoint.actions import EXEC_CHUNK, EXEC_HEADER
from rrun.commands.admin import _result, build_client
from rrun.sites.project import expand_run_handle


def action(args):
    client = build_client(args)
    run = _result(client.query("run.resolve", {"handle": expand_run_handle(args.run), "project_id": None}))["run"]
    op = args.action
    values = {"run_id": run["run_id"]}
    if op == "note":
        values["text"] = args.text
    if op in ("pin", "abandon", "not_needed"):
        values["reason"] = args.reason
    if op == "abandon" and args.takeover is not None:
        values["takeover"] = args.takeover
    return _result(client.write("run." + op, values))


def add_commands(subparsers, options):
    """Register run annotations and disposition commands."""
    for name, example in (
        ("note", "rrun note ./hello 'Compared with the baseline'"),
        ("pin", "rrun pin ./hello --reason 'Keep for replication'"),
        ("unpin", "rrun unpin ./hello"),
        ("abandon", "rrun abandon ./hello --reason 'Allocation ended without recoverable output'"),
    ):
        parser = subparsers.add_parser(name, epilog=example)
        options(parser)
        parser.add_argument("run")
        if name == "note":
            parser.add_argument("text")
        if name in ("pin", "abandon"):
            parser.add_argument("--reason", required=True)
        if name == "abandon":
            parser.add_argument("--takeover")
        parser.set_defaults(handler=action, action=name, renderer=render_result)
    _add_scheduler_commands(subparsers, options)

    parser = subparsers.add_parser(
        "exec",
        usage="%(prog)s RUN [--in-job] [--task IDX] [--takeover REASON] -- CMD ...",
        epilog="rrun exec ./hello -- pwd",
    )
    options(parser)
    parser.add_argument("run")
    parser.add_argument("--takeover")
    parser.add_argument("--in-job", action="store_true")
    parser.add_argument("--task", type=int)
    parser.set_defaults(handler=execute, renderer=render_result)


def _check_identity(run, session, *, driver=None):
    for field, key in (("account", "user"), ("host_seen", "host")):
        if run[field] and run[field] != session.hello.get(key):
            raise LedgerError("action_site_mismatch", f"site {key} differs from the recorded run identity")
    if driver and "submit" in driver.endpoint_modules and run["intent_token_id"] and run["run_directory"]:
        recorded = session.request(
            "read_launch", {"run_id": run["run_id"], "run_dir": run["run_directory"]}, timeout=inspect.TIMEOUT
        )
        if recorded["exists"] and recorded["launch"]["driver"] != driver.name:
            raise LedgerError("action_site_mismatch", "scheduler driver differs from the recorded launch")


def _takeover(args):
    return {} if args.takeover is None else {"takeover": args.takeover}


@inspect._observed
def cancel(args):
    config, client = inspect._context(args)
    resolved = inspect._run(client, args.run)
    run = resolved["run"]
    run_id = run["run_id"]
    selected = _result(client.register("run.cancel", {"run_id": run_id, "reason": args.reason, **_takeover(args)}))
    jobs = selected["jobs"]
    result = {"run_id": run_id, "cancelled": [], "observed_at": None}
    if not jobs:
        return result

    site, driver = inspect._site(config, run["site_key"])
    inspect._require(driver, "cancel")
    inspect._require(driver, "observe")
    holder = str(uuid.uuid4())
    lock = {"site": site.key, "holder": holder}
    _result(client.lease("observe.lock", {**lock, "lease_seconds": 120}))
    try:
        with inspect._session(site, config) as session:
            _check_identity(run, session, driver=driver)
            error = None
            try:
                driver.cancel(session, jobs=jobs)
            except LedgerError as exc:
                if exc.code != "cancel_failed":
                    raise
                error = exc
            observation = inspect._poll(driver, site, session, resolved)
        snapshot = observe._snapshot(observation, [{**job, "run_id": run_id} for job in jobs])
        _result(client.write("observe.apply", {**lock, "observation": snapshot}))
        observed = {job["job_name"]: job for job in inspect._run(client, run_id)["jobs"]}
        result = {
            "run_id": run_id,
            "cancelled": [
                {
                    "job_name": job["job_name"],
                    "scheduler_job_id": job["scheduler_job_id"],
                    "outcome": observed[job["job_name"]]["outcome"],
                }
                for job in jobs
            ],
            "observed_at": snapshot["observed_at"],
        }
        if error is not None:
            error.details["result"] = result
            raise error
        return result
    finally:
        _result(client.lease("observe.lock", {**lock, "action": "release"}))


@inspect._observed
def alter(args):
    config, client = inspect._context(args)
    resolved = inspect._run(client, args.run)
    run = resolved["run"]
    site, driver = inspect._site(config, run["site_key"])
    changes = {
        "throttle": args.throttle,
        "hold": args.hold,
        "release": args.release,
        "after": args.after,
        "no-after": args.no_after,
    }
    change = next(name for name, value in changes.items() if value is not None)
    value = changes[change]
    if "alter" not in driver.capabilities or (driver.name == "torque" and change == "no-after"):
        raise LedgerError("alter_unsupported", f"driver {driver.name} cannot apply --{change}")
    if change == "throttle" and value < 1:
        raise ToolError("usage", "--throttle needs a positive integer", exit_class="usage")
    if change == "after":
        value = inspect._run(client, value)["run"]["run_id"]
    elif change != "throttle":
        value = None
    selected = _result(
        client.register(
            "run.alter",
            {"run_id": run["run_id"], "change": change, "value": value, **_takeover(args)},
        )
    )
    jobs = selected["jobs"]
    result = {"run_id": run["run_id"], "change": change, "value": value, "jobs": jobs, "observed_at": None}
    if jobs:
        with inspect._session(site, config) as session:
            _check_identity(run, session, driver=driver)
            driver.alter(session, jobs=jobs, changes=selected["changes"])
        result = stamp_observed(result)
    return result


def _add_scheduler_commands(subparsers, options):
    parser = subparsers.add_parser("cancel", epilog="rrun cancel ./hello --reason 'Submitted the wrong input'")
    options(parser)
    parser.add_argument("run")
    parser.add_argument("--reason", required=True)
    parser.add_argument("--takeover")
    parser.set_defaults(handler=cancel, renderer=render_result)

    parser = subparsers.add_parser("alter", epilog="rrun alter ./hello --hold")
    options(parser)
    parser.add_argument("run")
    parser.add_argument("--takeover")
    changes = parser.add_mutually_exclusive_group(required=True)
    changes.add_argument("--throttle", type=int)
    changes.add_argument("--hold", action="store_const", const=True)
    changes.add_argument("--release", action="store_const", const=True)
    changes.add_argument("--after")
    changes.add_argument("--no-after", action="store_const", const=True)
    parser.set_defaults(handler=alter, renderer=render_result)


def _exec_allocation(driver, site, session, resolved, task):
    snapshot = inspect._snap(inspect._poll(driver, site, session, resolved))
    rows = inspect._latest(snapshot["executions"])
    candidates = []
    for job in resolved["jobs"]:
        identifier = job["scheduler_job_id"]
        if not identifier or job["role"] == "seal":
            continue
        for row in rows:
            if row["state"] == "running" and row["index"] == task and inspect._belongs(driver.name, identifier, row):
                candidates.append({**job, "task_index": row["index"]})
    if len(candidates) != 1:
        raise LedgerError("exec_job_unavailable", "expected exactly one matching running payload allocation")
    return candidates[0]


def _read_exact(channel, size):
    data = bytearray()
    while len(data) < size:
        part = channel.read(size - len(data))
        if not part:
            if not data:
                return b""
            raise ToolError("unreachable", "exec output stream ended inside a frame", exit_class="unreachable")
        data.extend(part)
    return bytes(data)


def _read_exec_output(channel, json_output):
    streams = (("stdout", sys.stdout), ("stderr", sys.stderr))
    decoders = [codecs.getincrementaldecoder("utf-8")("replace") for _ in streams]

    def emit(index, text):
        if text:
            name, stream = streams[index]
            if json_output:
                write_event(sys.stdout, "exec.output", output=name, text=text)
            else:
                stream.write(text)
                stream.flush()

    try:
        while header := _read_exact(channel, EXEC_HEADER.size):
            index, size = EXEC_HEADER.unpack(header)
            if index >= len(streams) or not 0 < size <= EXEC_CHUNK:
                raise ToolError("internal", "invalid exec output frame", exit_class="internal")
            data = _read_exact(channel, size)
            if not data:
                raise ToolError("unreachable", "exec output stream ended inside a frame", exit_class="unreachable")
            emit(index, decoders[index].decode(data))
        for index, decoder in enumerate(decoders):
            emit(index, decoder.decode(b"", final=True))
    finally:
        channel.close_write()


@inspect._observed
def execute(args):
    if not args.argv or not args.argv[0] or args.task is not None and (not args.in_job or args.task < 0):
        raise ToolError(
            "usage", "exec needs a command and --task needs --in-job and a nonnegative index", exit_class="usage"
        )
    config, client = inspect._context(args)
    resolved = inspect._run(client, args.run)
    run = resolved["run"]
    root = inspect._root(resolved)
    site, driver = inspect._site(config, run["site_key"])
    if args.in_job and "exec_in_job" not in driver.capabilities:
        raise LedgerError("exec_in_job_unsupported", f"driver {driver.name} cannot run a command in an allocation")
    owner = {"run_id": run["run_id"]}
    if args.takeover is not None:
        owner["reason"] = args.takeover
    _result(client.register("run.require_owner", owner))
    with inspect._session(site, config, actions=True) as session:
        _check_identity(run, session, driver=driver if args.in_job else None)
        job = _exec_allocation(driver, site, session, resolved, args.task) if args.in_job else {}
        channel = session.open_channel()
        with ThreadPoolExecutor(max_workers=1) as pool:
            reader = pool.submit(_read_exec_output, channel, args.json)
            try:
                request = {"run_directory": root, "channel_token": channel.token}
                if args.in_job:
                    status = driver.exec_in_job(session, job={**job, **request}, argv=args.argv)
                else:
                    status = session.request("exec_argv", {**request, "argv": args.argv})
                reader.result()
            finally:
                channel.close()
    result = stamp_observed({"run_id": run["run_id"], **status})
    if status["exit_status"]:
        raise LedgerError("exec_failed", f"remote command exited with status {status['exit_status']}", result=result)
    return result
