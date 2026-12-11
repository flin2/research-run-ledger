# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Wait for observations and manage workstation-local waiters."""

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
import uuid

from rrun.client._files import atomic_json, ensure_directory, read_json_object
from rrun.codes import LedgerError, to_tool_error
from rrun.commands.admin import _result, build_client
from rrun.commands.observe import observe_sites
from rrun.commands.reconcile import reconcile_sites
from rrun.common.config import state_dir
from rrun.common.output import ToolError, exit_code, list_result, most_urgent, render_result
from rrun.model.facts import OutputsFact, RetrievalFact, RunFacts
from rrun.model.outcome import job_wait_verdict, summarize_outcomes, wait_verdict
from rrun.sites.config import expanded_store_path, load_ledger_config
from rrun.sites.project import expand_run_handle


def _now():
    return time.time()


def _stamp():
    return datetime.now(timezone.utc).isoformat()


def _root():
    root = state_dir() / "watches"
    ensure_directory(root)
    return root


@contextmanager
def _locked():
    root = _root()
    with (root / ".lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            yield root
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def _path(root, watch_id):
    if re.fullmatch(r"[0-9a-f]{32}", watch_id) is None:
        raise ToolError("watch_not_found", "No such watch", exit_class="usage")
    return root / (watch_id + ".json")


def _read(root, watch_id):
    try:
        return read_json_object(_path(root, watch_id))
    except FileNotFoundError as exc:
        raise ToolError("watch_not_found", "No such watch: " + watch_id, exit_class="usage") from exc


def _proc_token(pid):
    try:
        # The start tick protects against PID reuse; zombies are no longer waiters.
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return None if stat[0] == "Z" else stat[19]
    except (OSError, IndexError):
        if Path("/proc").exists():
            return None
        try:
            info = (
                subprocess.run(
                    ["ps", "-o", "stat=,lstart=", "-p", str(pid)], capture_output=True, text=True, timeout=2, check=True
                )
                .stdout.strip()
                .split(maxsplit=1)
            )
            return info[1] if len(info) == 2 and not info[0].startswith("Z") else None
        except (OSError, subprocess.SubprocessError):
            return None


# A live waiter whose heartbeat is older than this many seconds, or three polls if longer, is treated as hung. The floor
# keeps a short --poll from declaring a waiter that is still starting, or briefly starved, stale and killing it.
_STALE_FLOOR_SECONDS = 30.0


def _alive(record):
    if record.get("verdict") is not None:
        return False
    pid = record.get("pid")
    if (
        not isinstance(pid, int)
        or pid <= 0
        or _now() - record["heartbeat_time"] > max(3 * record["poll"], _STALE_FLOOR_SECONDS)
    ):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    token = record.get("process_token")
    return token is None or _proc_token(pid) == token


def _records(root):
    records = []
    for path in sorted(root.glob("*.json")):
        try:
            record = read_json_object(path)
            record["alive"] = _alive(record)
            records.append(record)
        except (ValueError, OSError, KeyError):
            continue
    return records


def _duration(value):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(s|m|h|d)?", value)
    if not match:
        raise ValueError("duration must be a number followed by s, m, h, or d")
    return float(match[1]) * {None: 1, "s": 1, "m": 60, "h": 3600, "d": 86400}[match[2]]


def _resolve(client, handle, project):
    return _result(client.query("run.resolve", {"handle": expand_run_handle(handle), "project_id": project}))["run"]


def _facts(row):
    digest = row["current_seal_digest"]
    return RunFacts(
        launch=row["launch_state"],
        jobs=row["jobs_state"],
        outputs=OutputsFact(row["outputs_state"], digest, row["expectations_state"]),
        retrieval=RetrievalFact(row["retrieval_state"], row["retrieval_seal_digest"]),
        site_data=row["site_data_state"],
    )


def _bare_state(rows):
    # Choose the most recent execution of each task, never an earlier success.
    latest = {}
    for row in rows:
        key = row["index"]
        if key not in latest or row["restart"] >= latest[key]["restart"]:
            latest[key] = row
    # Array parent summaries must not hide a failed child.
    children = [v["state"] for k, v in latest.items() if k is not None]
    return summarize_outcomes(children or [v["state"] for v in latest.values()])


def _poll(client, config, request, timeout, expired=False):
    runs = {item: _resolve(client, item, None) for item in request["items"] if ":" not in item}
    bare = [item for item in request["items"] if ":" in item]
    if runs:
        reconciliation = reconcile_sites(
            client,
            config,
            run_ids=[r["run_id"] for r in runs.values()],
            bare_jobs=bare,
            recover_scratch=False,
            timeout=timeout,
        )
        reconciled = reconciliation["sites"]
        notifications = reconciliation.get("notifications", [])
        observations = reconciled
    else:
        reconciled = {}
        notifications = []
        observations = (
            observe_sites(client, config, bare, now=datetime.now(timezone.utc), timeout=timeout) if bare else {}
        )
    result = []
    for item in request["items"]:
        site, sep, job = item.partition(":")
        if sep:
            site_result = observations[site]
            if runs:
                reachable = site_result["checked"] or site_result.get("status") == "busy"
                observed = site_result["checked"]
            else:
                reachable = site_result["status"] != "failed"
                # A busy site was not observed this poll: no evidence, not lost evidence.
                observed = site_result["status"] not in {"failed", "busy"}
            state = _bare_state(site_result.get("bare", {}).get(job, [])) if observed else None
            verdict, _ = job_wait_verdict(state) if observed else (None, None)
            basis = "scheduler alone"
        else:
            row = _resolve(client, item, None)
            site_result = reconciled.get(row["site_key"], {"checked": False})
            reachable = site_result["checked"] or site_result.get("status") == "busy"
            state = row["jobs_state"]
            verdict, _ = wait_verdict(_facts(row))
            basis = "run facts"
        if verdict is None and expired:
            verdict = "deadline" if reachable else "unreachable"
        result.append({"id": item, "state": state, "verdict": verdict, "basis": basis, "reachable": reachable})
        if notifications:
            result[-1]["notifications"] = notifications
    return result


# A waiter whose owner stopped without a verdict: its loop raised (the record keeps the error), or it was a stale
# waiter inside a long-lived process, such as the MCP server, that must not be killed. Followers rerun the wait and
# so report the outcome themselves.
_ENDED = "ended"


def _error_fields(exc):
    if isinstance(exc, LedgerError):
        exc = to_tool_error(exc)
    if isinstance(exc, ToolError):
        return {"code": exc.code, "message": exc.message, "exit_class": exc.exit_class}
    if isinstance(exc, KeyboardInterrupt):
        return {"code": "interrupted", "message": "Interrupted", "exit_class": "interrupted"}
    return {"code": "internal", "message": "Command failed internally", "exit_class": "internal"}


def _end(watch_id, **fields):
    with _locked() as root:
        record = _read(root, watch_id)
        if record["verdict"] is None:
            record.update(verdict=_ENDED, heartbeat_time=_now(), **fields)
            atomic_json(_path(root, watch_id), record)


def _update(watch_id, **fields):
    with _locked() as root:
        record = _read(root, watch_id)
        if record["verdict"] in {"stopped", _ENDED}:
            return False
        record.update(fields)
        atomic_json(_path(root, watch_id), record)
        return True


def _heartbeat(watch_id, interval, stop):
    while not stop.wait(max(0.01, interval)):
        if not _update(watch_id, heartbeat_time=_now()):
            break


def _owner(record, args, config, client):
    watch_id = record["id"]
    stop = threading.Event()
    thread = threading.Thread(target=_heartbeat, args=(watch_id, record["poll"], stop), daemon=True)
    thread.start()
    try:
        end = record["deadline_time"]
        last = []
        observed_at = None
        while True:
            remaining = end - _now()
            if remaining <= 0:
                if not last:
                    last = [
                        {"id": item, "state": None, "verdict": "deadline", "basis": None}
                        for item in record["request"]["items"]
                    ]
                else:
                    for item in last:
                        if item["verdict"] is None:
                            item["verdict"] = "unreachable" if item.get("unreachable") else "deadline"
                break
            before = {item["id"]: item.get("unreachable") for item in last}
            last = _poll(client, config, record["request"], min(remaining, 120))
            observed_at = _stamp()
            # Preserve reachability until the deadline without treating temporary loss as a verdict.
            # A poll that ran out of time at the deadline says nothing about the site: keep the previous answer.
            cut = _now() >= end
            for item in last:
                item["unreachable"] = not item["reachable"]
                if item["unreachable"] and cut and before.get(item["id"]) is False:
                    item["unreachable"] = False
            if not _update(watch_id, heartbeat_time=_now(), last_observation={"time": observed_at, "items": last}):
                return _read(_root(), watch_id)
            if all(item["verdict"] is not None for item in last):
                break
            stop.wait(min(record["poll"], max(0, end - _now())))
        verdict = most_urgent(item["verdict"] for item in last)
        result = {
            "watch_id": watch_id,
            "items": last,
            "verdict": verdict,
            "exit_code": exit_code(verdict),
            "observed_at": observed_at,
        }
        _update(
            watch_id,
            heartbeat_time=_now(),
            last_observation={"time": result["observed_at"], "items": last},
            verdict=verdict,
            exit_code=result["exit_code"],
            result=result,
        )
        return _read(_root(), watch_id)
    except BaseException as exc:
        _end(watch_id, error=_error_fields(exc))
        raise
    finally:
        stop.set()
        thread.join()


def _return(record):
    result = record.get("result") or {"watch_id": record["id"], "verdict": record.get("verdict")}
    verdict = record.get("verdict")
    if verdict in {"stopped", _ENDED}:
        raise ToolError("wait_stopped", "The waiter was stopped", exit_class="failed", result=result)
    if verdict in {"failed", "unreachable", "unknown", "deadline"}:
        raise ToolError("wait_" + verdict, "Wait ended: " + verdict, exit_class=verdict, result=result)
    return result


def wait(args, _deadline=None):
    config = load_ledger_config()
    client = build_client(args, config)
    if args._watch:
        with _locked() as root:
            record = _read(root, args._watch)
        if record["pid"] != os.getpid() or record.get("process_token") != _proc_token(os.getpid()):
            raise ToolError("watch_busy", "Only the recorded waiter may own this watch", exit_class="refused")
        return _return(_owner(record, args, config, client))
    if not args.items:
        raise ToolError("usage", "wait requires at least one run or SITE:JOBID", exit_class="usage")
    try:
        duration = _duration(args.deadline)
    except ValueError as exc:
        raise ToolError("usage", str(exc), exit_class="usage") from exc
    if not math.isfinite(args.poll) or args.poll <= 0 or not math.isfinite(duration) or duration <= 0:
        raise ToolError("usage", "poll and deadline must be positive", exit_class="usage")
    items = sorted(
        {
            item if ":" in item and "/" not in item.split(":", 1)[0] else _resolve(client, item, None)["run_id"]
            for item in args.items
        }
    )
    home = config.values["store"]["home"]
    store = {"home": home, "path": str(expanded_store_path(config))}
    request = {"store": store, "items": items}
    deadline = _now() + duration if _deadline is None else _deadline
    with _locked() as root:
        matches = [r for r in _records(root) if r["request"] == request and r["verdict"] is None]
        existing = next((r for r in matches if r["alive"]), None)
        if not existing:
            for stale in matches:
                token = stale.get("process_token")
                if token is None:
                    try:
                        os.kill(stale["pid"], 0)
                    except ProcessLookupError:
                        continue
                    raise ToolError(
                        "watch_busy", "Cannot verify the stale waiter's process identity", exit_class="refused"
                    )
                if _proc_token(stale["pid"]) == token:
                    if stale.get("embedded"):
                        # The owner shares a long-lived process with other work; end its record instead of killing it.
                        stale.pop("alive", None)
                        stale.update(verdict=_ENDED, heartbeat_time=_now(), reason="stale")
                        atomic_json(_path(root, stale["id"]), stale)
                        continue
                    try:
                        os.kill(stale["pid"], signal.SIGKILL)
                    except ProcessLookupError:
                        continue
                    until = time.monotonic() + 2
                    while _proc_token(stale["pid"]) == token:
                        if time.monotonic() >= until:
                            raise ToolError("watch_busy", "The stale waiter did not stop", exit_class="refused")
                        time.sleep(0.01)
        if existing:
            record = existing
        else:
            watch_id = uuid.uuid4().hex
            record = {
                "schema": 1,
                "id": watch_id,
                "request": request,
                "pid": os.getpid(),
                "process_token": _proc_token(os.getpid()),
                "started_at": _stamp(),
                "heartbeat_time": _now(),
                "poll": args.poll,
                "deadline_time": deadline,
                "last_observation": None,
                "verdict": None,
                "exit_code": None,
                "result": None,
            }
            if getattr(args, "_embedded", False) and not args.detach:
                record["embedded"] = True
            if args.detach:
                log = (root / (watch_id + ".log")).open("ab")
                command = [sys.executable, "-m", "rrun", "wait", "--_watch", watch_id]
                if args.actor:
                    command.extend(["--actor", args.actor])
                process = subprocess.Popen(
                    command, stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True, close_fds=True
                )
                log.close()
                record["pid"] = process.pid
                record["process_token"] = _proc_token(process.pid)
            atomic_json(_path(root, watch_id), record)
    if args.detach:
        return {"watch_id": record["id"]}
    if existing:
        while True:
            with _locked() as root:
                record = _read(root, record["id"])
            if record["verdict"] is not None:
                if record["verdict"] == _ENDED or (
                    record["verdict"] in {"deadline", "unreachable", "stopped"} and _now() < deadline
                ):
                    return wait(args, deadline)
                return _return(record)
            if not _alive(record):
                return wait(args, deadline)
            if _now() >= deadline:
                items = [
                    {**item, "verdict": item["verdict"] or ("deadline" if item.get("reachable") else "unreachable")}
                    for item in (record.get("last_observation") or {}).get("items", [])
                ]
                verdict = most_urgent(item["verdict"] for item in items) if items else "deadline"
                raise ToolError(
                    "wait_" + verdict,
                    "Wait ended: " + verdict,
                    exit_class=verdict,
                    result={"watch_id": record["id"], "verdict": verdict, "items": items},
                )
            time.sleep(min(0.1, max(0, deadline - _now())))
    record = _owner(record, args, config, client)
    if record["verdict"] == _ENDED:
        return wait(args, deadline)
    return _return(record)


def watch_ls(args):
    with _locked() as root:
        return list_result(_records(root), None)


def watch_show(args):
    with _locked() as root:
        record = _read(root, args.id)
        record["alive"] = _alive(record)
        return record


def watch_stop(args):
    with _locked() as root:
        record = _read(root, args.id)
        token = record.get("process_token")
        if record.get("embedded"):
            if record.get("verdict") is None:
                record.update(verdict="stopped", exit_code=143, heartbeat_time=_now())
                atomic_json(_path(root, args.id), record)
            record["alive"] = False
            return record
        owns_process = record.get("verdict") is None and token is not None and _proc_token(record["pid"]) == token
        if owns_process:
            try:
                os.kill(record["pid"], signal.SIGTERM)
            except ProcessLookupError:
                return {**record, "alive": False}
            record.update(verdict="stopped", exit_code=143, heartbeat_time=_now())
            atomic_json(_path(root, args.id), record)
        record["alive"] = False
        return record


def add_commands(subparsers, options):
    """Register wait and watch commands."""
    parser = subparsers.add_parser("wait", epilog="rrun wait ./hello --deadline 30m\nrrun wait ./hello --detach")
    options(parser)
    parser.add_argument(
        "items",
        nargs="*",
        metavar="RUN|SITE:JOBID",
        help="@last, full ID, RUNNAME, label, 4+ fragment; KEY/ or ./",
    )
    parser.add_argument("--deadline", default="72h")
    parser.add_argument("--poll", type=float, default=60)
    parser.add_argument("--detach", action="store_true")
    parser.add_argument("--_watch", help=__import__("argparse").SUPPRESS)
    parser.set_defaults(handler=wait, renderer=render_result)
    parent = subparsers.add_parser("watch", epilog="rrun watch ls")
    options(parent)
    children = parent.add_subparsers(dest="watch_command")
    for name, handler, example in (
        ("ls", watch_ls, "rrun watch ls"),
        ("show", watch_show, "rrun watch show 0123456789abcdef0123456789abcdef"),
        ("stop", watch_stop, "rrun watch stop 0123456789abcdef0123456789abcdef"),
    ):
        child = children.add_parser(name, epilog=example)
        options(child)
        if name != "ls":
            child.add_argument("id")
        child.set_defaults(handler=handler, renderer=render_result)
