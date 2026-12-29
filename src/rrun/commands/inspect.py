# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read-only observations of sites and their jobs."""

import base64
import codecs
from collections import Counter
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from functools import wraps
import re
import shlex
import sys
import time
from pathlib import PurePosixPath
from typing import Any, Callable
import xml.etree.ElementTree as ET

import rrun.endpoint as endpoint
from rrun.codes import LedgerError
from rrun.commands import observe
from rrun.commands.admin import _result, build_client
from rrun.commands.reads import action_run
from rrun.common.output import ToolError, list_result, render_result, stamp_observed, write_event
from rrun.common.session import endpoint_modules, open_site_session
from rrun.common.sites import ABSENT
from rrun.drivers.base import load_driver
from rrun.endpoint.launcher import RUN_SCRATCH_FORMS
from rrun.endpoint.reconcile import SACCT_USAGE_FIELDS
from rrun.model.outcome import PatternError, match_pattern, validate_pattern
from rrun.sites.config import load_ledger_config
from rrun.sites.tables import list_site_files, load_site_file, parse_resolver_output
from rrun.store.queries import observation_job_key
from rrun.store.schema import format_time

TIMEOUT = 30
MAX_BYTES = 1024 * 1024
MAX_LISTED = 10000
ERROR_CLASSES = {
    "path_outside_run": "refused",
    "file_too_large": "refused",
    "file_unavailable": "refused",
    "file_not_found": "refused",
}


def _observed(handler):
    @wraps(handler)
    def invoke(args):
        try:
            return handler(args)
        except ToolError as exc:
            if exc.result is None:
                exc.result = stamp_observed({})
            elif isinstance(exc.result, dict) and "observed_at" not in exc.result:
                exc.result = stamp_observed(exc.result)
            raise
        except LedgerError as exc:
            if not isinstance(exc.details.get("result"), dict):
                exc.details["result"] = stamp_observed({})
            elif "observed_at" not in exc.details["result"]:
                exc.details["result"] = stamp_observed(exc.details["result"])
            raise

    return invoke


def _context(args):
    config = load_ledger_config()
    return config, build_client(args, config)


def _run(client, handle):
    return action_run(client, handle)


def _root(run):
    root = run["run"]["run_directory"]
    if not root:
        raise LedgerError("run_directory_missing", "run has no recorded run directory")
    return root


def _site(config, name, account=None):
    """Load a site as the given account sees it, the site's own by default, and its driver; refuse an unknown one."""
    site = load_site_file(name, config=config, account=account)
    driver = load_driver(site.tables["scheduler"]["driver"])(name, capabilities=site.tables["capabilities"])
    return site, driver


def _session(site, config, *, actions=False, stage=False):
    driver = load_driver(site.tables["scheduler"]["driver"])
    modules = list(dict.fromkeys((*driver.endpoint_modules, "observe", "listing", *(("stage",) if stage else ()))))
    error_classes = ERROR_CLASSES
    if actions:
        if "actions" not in modules:
            modules.append("actions")
        error_classes = {
            **error_classes,
            "run_directory_missing": "refused",
            "exec_job_unavailable": "refused",
            "run_directory_exists": "refused",
            "scheduler_down": "unreachable",
        }
    return open_site_session(
        site,
        config,
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=modules,
        error_classes=error_classes,
    )


def _require(driver, part):
    if part not in driver.capabilities:
        raise LedgerError("driver_capability_missing", f"driver {driver.name!r} does not supply {part!r}")


def _poll(driver, site, session, run):
    _require(driver, "observe")
    jobs = [j for j in run["jobs"] if j["scheduler_job_id"]]
    submitted = [j["submitted_at"] for j in jobs if j["submitted_at"]]
    directory = run["run"]["run_directory"]
    receipts = [
        {"job_id": j["scheduler_job_id"], "path": str(PurePosixPath(directory) / "state")} for j in jobs if directory
    ]
    observation = driver.observe(
        session,
        user=site.site["user"],
        since=observe._since(submitted),
        receipts=receipts,
        timeout=TIMEOUT,
    )
    if not observation.complete:
        raise ToolError(
            "scheduler_down",
            observation.error or "scheduler observation failed",
            exit_class="unreachable",
            retry=True,
            fix="check the scheduler and site connection",
        )
    return observation


def _bare(client, config, identifier, account=None):
    site, separator, jobid = identifier.partition(":")
    if not separator or not site or not jobid:
        raise ToolError("usage", "expected SITE:JOBID", exit_class="usage")
    _, driver = _site(config, site, account)
    try:
        observation_job_key(driver.name, jobid)
    except ValueError as exc:
        raise ToolError("usage", f"invalid scheduler job ID: {jobid}", exit_class="usage") from exc
    now = datetime.now(timezone.utc)
    result = observe.observe_sites(client, config, [identifier], now=now, timeout=TIMEOUT, account=account)[site]
    if result["status"] == "failed":
        raise ToolError("unreachable", result.get("reason", "observation failed"), exit_class="unreachable", retry=True)
    return result["observation"], result["bare"][jobid]


def _json(value):
    if isinstance(value, datetime):
        return format_time(value)
    if is_dataclass(value):
        return _json(asdict(value))
    if isinstance(value, dict):
        return {str(key): _json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json(item) for item in value]
    return value


def _snap(observation):
    return observe._snapshot(observation, [])


def _belongs(scheduler, scheduler_id, row):
    parent, index = observation_job_key(scheduler, scheduler_id)
    return row["job_id"] == parent and (index is None or row["index"] == index)


def _latest(rows):
    latest = {}
    for row in rows:
        key = (row["job_id"], row["index"])
        if key not in latest or latest[key]["restart"] < row["restart"]:
            latest[key] = row
    return list(latest.values())


def _run_executions(scheduler, job, snapshot):
    """Overlay the observation on saved attempts using the store's merge rules."""
    from rrun.model.evidence import merge
    from rrun.store.handlers.observe import _evidence_from_row, _execution

    identifier = job["scheduler_job_id"]
    if not identifier:
        return []
    parent, single_index = observation_job_key(scheduler, identifier)
    stored = {}
    rows = [row for row in snapshot["executions"] if _belongs(scheduler, identifier, row)]
    array_rows = any(row["index"] is not None for row in rows)
    candidates = job["tasks"] if job["tasks"] else ([] if array_rows and single_index is None else [job])
    for record in candidates:
        if record["outcome"] is None:
            continue
        index = record.get("task_index", single_index)
        evidence = _evidence_from_row(record)
        stored[index] = {
            "job_id": parent,
            "index": index,
            "restart": evidence.restart or 0,
            "state": record["outcome"],
            "evidence": _json(evidence),
            "reason": None,
            "node_list": None,
            "source": "store",
        }
    present = {row["index"] for row in rows}
    for index, old in list(stored.items()):
        if index in present:
            continue
        from rrun.model.evidence import JobEvidence
        from rrun.store.schema import parse_time

        old_record = next(record for record in candidates if record.get("task_index", single_index) == index)
        prior = _evidence_from_row(old_record)
        absent = JobEvidence(observed_at=parse_time(snapshot["observed_at"]))
        merged = merge(scheduler, prior, absent, old_state=old["state"], new_state="unknown")
        if merged.evidence != prior:
            stored[index] = {**old, "state": "unknown", "evidence": _json(merged.evidence), "source": "observation"}
    for row in _latest(rows):
        old = stored.get(row["index"])
        if old is None:
            stored[row["index"]] = {**row, "source": "observation"}
            continue
        old_record = next(record for record in candidates if record.get("task_index", single_index) == row["index"])
        prior = _evidence_from_row(old_record)
        new = _execution(row, snapshot["observed_at"])
        merged = merge(scheduler, prior, new, old_state=old["state"], new_state=row["state"])
        if merged.evidence != prior:
            stored[row["index"]] = {**row, "evidence": _json(merged.evidence), "source": "observation"}
    latest = {row["index"]: row["restart"] for row in _latest(rows)}
    history = []
    for row in rows:
        if row["restart"] == latest[row["index"]]:
            continue
        prior = next((record for record in candidates if record.get("task_index", single_index) == row["index"]), None)
        if prior is not None and prior["restart_number"] is not None and row["restart"] < prior["restart_number"]:
            continue
        history.append({**row, "source": "observation"})
    return list(stored.values()) + history


def _tracked(client, config, site):
    return _result(
        client.query(
            "observe.jobs",
            {"site": site, "now": format_time(), "unknown_poll_days": config.values["observe"]["unknown_poll_days"]},
        )
    )["jobs"]


def queue(args):
    config, client = _context(args)
    sites = args.sites
    if not sites:
        sites = []
        for entry in list_site_files(config=config):
            if any(
                j["outcome"] in (None, "pending", "running", "unknown") and not j["stuck"]
                for j in _tracked(client, config, entry.key)
            ):
                sites.append(entry.key)
        if not sites:
            raise ToolError(
                "usage", "no tracked active jobs; specify queue SITE", exit_class="usage", fix="rrun queue SITE"
            )
    items, times = [], []
    for key in dict.fromkeys(sites):
        site, driver = _site(config, key, args.account)
        dummy = "direct-000000000000" if driver.name == "direct" else "0"
        snap, _ = _bare(client, config, key + ":" + dummy, args.account)
        times.append(snap["observed_at"])
        owned = _tracked(client, config, key)
        for row in _latest(snap["executions"]):
            if row["state"] not in ("pending", "running"):
                continue
            owners = [j for j in owned if _belongs(snap["scheduler"], j["scheduler_job_id"], row)]
            items.append(
                {
                    "site": key,
                    **row,
                    "unowned": not owners,
                    "runs": [{"run_id": j["run_id"], "job_name": j["job_name"]} for j in owners],
                }
            )
    return {**list_result(items, None), "observed_at": min(times)}


def _commands(session, commands):
    return session.request(
        "run_commands", {"commands": [{"argv": cmd} for cmd in commands], "timeout": TIMEOUT}, timeout=TIMEOUT
    )["commands"]


def _scheduler_details(session, driver, ids, since, user=None):
    """Read optional scheduler records, preserving missing fields as null."""
    if driver.name == "slurm":
        commands = [["scontrol", "show", "job", job] for job in ids]
        replies = _commands(session, commands) if commands else []
        records = {}
        for job, reply in zip(ids, replies):
            if reply["status"] == 0:
                records[job] = dict(re.findall(r"(?:^|\s)([A-Za-z][A-Za-z0-9_]*)=(\S*)", reply["stdout"]))
        return records
    if driver.name == "torque":
        reply = _commands(session, [["qstat", "-x", "-t"]])[0]
        if reply["status"] != 0:
            return {}
        try:
            root = ET.fromstring(reply["stdout"])
            return {
                node.findtext("Job_Id"): {child.tag: child.text for child in node if len(child) == 0}
                | {child.tag: {x.tag: x.text for x in child} for child in node if len(child)}
                for node in root
                if node.findtext("Job_Id")
                and (
                    user is None
                    or (node.findtext("Job_Owner") or node.findtext("euser") or "").split("@", 1)[0] == user
                )
            }
        except ET.ParseError:
            return {}
    return {}


def _log_path(session, directory, *, scheduler=False, task=None):
    subdir = "state" if scheduler else "logs"
    try:
        entries = _list_dir(session, directory, subdir)
    except ToolError as exc:
        if exc.code == "file_not_found":
            return None
        raise
    candidates = [
        x for x in entries if not x["directory"] and not x["symlink"] and x["name"].endswith((".log", ".out", ".err"))
    ]
    if task is not None:
        token = re.compile(r"(?:^|[._-])" + str(task) + r"(?:[._-]|$)")
        candidates = [x for x in candidates if token.search(x["name"])]
    if scheduler:
        candidates = [x for x in candidates if "sched" in x["name"] or x["name"].endswith((".out", ".err"))]
    if not candidates:
        return None
    candidates.sort(key=lambda x: (not x["name"].startswith("payload" if not scheduler else "scheduler"), x["name"]))
    return subdir + "/" + candidates[0]["name"]


def _accounting_rows(driver, observation, identifier, rows):
    """Attach only matching accounting evidence to each execution."""
    records = []
    for raw in observation.accounting.jobs:
        row = _json(raw)
        if not isinstance(row, dict):
            continue
        jid = row.get("job_id")
        if isinstance(jid, dict):
            parent = jid["base"] + ("+" + jid["het"] if jid.get("het") else "")
            index = jid.get("index")
        elif isinstance(jid, str):
            parent, index = observation_job_key(driver.name, jid)
            index = row.get("index", index)
        else:
            continue
        if _belongs(driver.name, identifier, {"job_id": parent, "index": index}):
            records.append((parent, index, row))
    enriched = []
    for execution in rows:
        candidates = [
            record
            for parent, index, record in records
            if parent == execution["job_id"]
            and index == execution["index"]
            and (record.get("restart") is None or record["restart"] == execution["restart"])
            and (record.get("start_count") is None or max(0, record["start_count"] - 1) == execution["restart"])
            and (
                not record.get("ended_at")
                or not execution["evidence"].get("started_at")
                or record["ended_at"] >= execution["evidence"]["started_at"]
            )
        ]
        record = candidates[-1] if candidates else None
        evidence = execution["evidence"]
        enriched.append(
            {
                **execution,
                "elapsed": record.get("elapsed") if record else None,
                "exit_evidence": {
                    "scheduler_state": evidence["scheduler_state"] is not None,
                    "accounting_row": record is not None,
                    "exit_receipt": evidence["exit_receipt"] is not None,
                },
            }
        )
    return enriched


def job(args):
    config, client = _context(args)
    if ":" in args.target and "/" not in args.target.split(":", 1)[0]:
        snap, rows = _bare(client, config, args.target, args.account)
        key, _, jobid = args.target.partition(":")
        site, driver = _site(config, key, args.account)
        if not rows:
            from rrun.model.evidence import JobEvidence

            parent, index = observation_job_key(driver.name, jobid)
            rows = [
                {
                    "job_id": parent,
                    "index": index,
                    "restart": 0,
                    "state": "unknown",
                    "evidence": _json(JobEvidence()),
                    "reason": None,
                    "node_list": None,
                }
            ]
        with _session(site, config) as session:
            details = _scheduler_details(session, driver, [jobid], 0, site.site["user"])
            accounting_observation = driver.observe(
                session, user=site.site["user"], since=0, receipts=[], timeout=TIMEOUT
            )
            rows = _accounting_rows(driver, accounting_observation, jobid, rows)
            used = (details.get(jobid) or {}).get("resources_used") or {}
            for row in rows:
                row["elapsed"] = row["elapsed"] or used.get("walltime")
        return {
            "site": key,
            "jobs": [
                {
                    "job_id": jobid,
                    "executions": rows,
                    "scheduler_record": details.get(jobid),
                    "resources": {"requested": None, "accepted": details.get(jobid)},
                    "log_missing": None,
                }
            ],
            "observed_at": snap["observed_at"],
        }
    if getattr(args, "account", None) is not None:
        raise ToolError("usage", "--account goes with SITE:JOBID; a run has its own account", exit_class="usage")
    run = _run(client, args.target)
    site, driver = _site(config, run["run"]["site_key"], run["run"]["account"])
    with _session(site, config) as session:
        observation = _poll(driver, site, session, run)
        snap = _snap(observation)
        details = _scheduler_details(
            session,
            driver,
            [j["scheduler_job_id"] for j in run["jobs"] if j["scheduler_job_id"]],
            0,
            site.site["user"],
        )
        directory = run["run"]["run_directory"]
        path = _log_path(session, directory) if directory else None
        result = []
        for item in run["jobs"]:
            identifier = item["scheduler_job_id"]
            rows = _run_executions(snap["scheduler"], item, snap)
            rows = _accounting_rows(driver, observation, identifier, rows) if identifier else rows
            used = (details.get(identifier) or {}).get("resources_used") or {}
            for row in rows:
                row["elapsed"] = row["elapsed"] or used.get("walltime")
            result.append(
                {
                    "job_name": item["job_name"],
                    "job_id": identifier,
                    "executions": rows,
                    "resources": item["resources"],
                    "scheduler_record": details.get(identifier),
                    "log_missing": path is None,
                    "log_path": path,
                }
            )
    return {"run_id": run["run"]["run_id"], "jobs": result, "observed_at": snap["observed_at"]}


def _rich_usage(session, driver, observation, run, user):
    ids = [j["scheduler_job_id"] for j in run["jobs"] if j["scheduler_job_id"]]
    if driver.name == "torque":
        details = _scheduler_details(session, driver, ids, 0, user)
        return [
            {
                "job_id": key,
                "elapsed": (v.get("resources_used") or {}).get("walltime"),
                "cpu_time": (v.get("resources_used") or {}).get("cput"),
                "peak_memory": (v.get("resources_used") or {}).get("mem"),
                "raw": v,
            }
            for key, v in details.items()
            if any(
                _belongs(
                    "torque",
                    jid,
                    {"job_id": observation_job_key("torque", key)[0], "index": observation_job_key("torque", key)[1]},
                )
                for jid in ids
            )
        ]
    if driver.name != "slurm":
        return []
    since = observe._since([j["submitted_at"] for j in run["jobs"] if j["submitted_at"]])
    reply = session.request(
        "run_commands",
        {
            "commands": [
                {
                    "argv": [
                        driver.commands.get("sacct", "sacct"),
                        "-n",
                        "-P",
                        "--duplicates",
                        "-S",
                        "",
                        "-o",
                        SACCT_USAGE_FIELDS,
                    ],
                    "since": since,
                    "sacct": True,
                }
            ],
            "timeout": TIMEOUT,
        },
        timeout=TIMEOUT,
    )["commands"][0]
    if reply["status"] != 0:
        return []
    from rrun.model.parsers.slurm import split_job_id

    records = []
    fields = SACCT_USAGE_FIELDS.split(",")
    for line in reply["stdout"].splitlines():
        values = line.split("|")
        if len(values) == len(fields) + 1 and values[-1] == "":
            values.pop()
        if len(values) not in (len(fields) - 1, len(fields)):
            continue
        row = dict(zip(fields, values))
        try:
            parsed = split_job_id(row["JobID"])
        except ValueError:
            continue
        if any(_belongs("slurm", jid, {"job_id": parsed.parent, "index": parsed.index}) for jid in ids):
            records.append(
                {
                    "job_id": row["JobID"],
                    "step": parsed.step,
                    "elapsed": row["Elapsed"] or None,
                    "cpu_time": row["TotalCPU"] or None,
                    "peak_memory": row["MaxRSS"] or None,
                    "raw": row,
                }
            )
    return records


def _live_usage(session, driver, observation, run):
    if driver.name != "slurm":
        return []
    executions = _latest(_snap(observation)["executions"])
    identifiers = []
    for row in executions:
        if row["state"] != "running" or not any(
            job["scheduler_job_id"] and _belongs("slurm", job["scheduler_job_id"], row) for job in run["jobs"]
        ):
            continue
        jobid = row["job_id"] + ("_" + str(row["index"]) if row["index"] is not None else "")
        identifiers.append(jobid + ".batch")
    requests = [["sstat", "-n", "-P", "-j", jobid, "-o", "JobID,AveCPU,MaxRSS"] for jobid in identifiers]
    rows = []
    for reply in _commands(session, requests) if requests else []:
        if reply["status"] != 0:
            continue
        for line in reply["stdout"].splitlines():
            values = line.split("|")
            if len(values) == 4 and not values[-1]:
                values.pop()
            if len(values) == 3:
                rows.append(
                    {"job_id": values[0], "average_cpu_time": values[1] or None, "peak_memory": values[2] or None}
                )
    return rows


def usage(args):
    config, client = _context(args)
    run = _run(client, args.run)
    site, driver = _site(config, run["run"]["site_key"], run["run"]["account"])
    _require(driver, "accounting")
    if not driver.site_capabilities.get("accounting", True):
        raise LedgerError("driver_capability_missing", f"accounting is disabled for site {site.key!r}")
    with _session(site, config) as session:
        observation = _poll(driver, site, session, run)
        accounting = driver.accounting(observation)
        if accounting.status == "not_supported":
            raise LedgerError("driver_capability_missing", f"driver {driver.name!r} does not supply accounting")
        if accounting.status != "available":
            raise ToolError(
                "scheduler_down", accounting.message or "accounting unavailable", exit_class="unreachable", retry=True
            )
        rows = _rich_usage(session, driver, observation, run, site.site["user"])
        live = _live_usage(session, driver, observation, run)
        if not rows:
            source = accounting.steps if args.by == "step" else accounting.jobs
            for item in source:
                row = _json(item)
                identifier = row.get("job_id")
                if isinstance(identifier, dict):
                    jid, index = (
                        identifier["parent"] if "parent" in identifier else identifier["base"],
                        identifier["index"],
                    )
                    full, step = identifier["full"], identifier["step"]
                else:
                    jid, index = observation_job_key(driver.name, identifier)
                    full, step = identifier, None
                if any(
                    j["scheduler_job_id"]
                    and _belongs(driver.name, j["scheduler_job_id"], {"job_id": jid, "index": index})
                    for j in run["jobs"]
                ):
                    rows.append(
                        {
                            "job_id": full,
                            "step": step,
                            "elapsed": row.get("elapsed"),
                            "cpu_time": None,
                            "peak_memory": None,
                            "raw": row,
                        }
                    )
        elif driver.name == "slurm":
            rows = [row for row in rows if bool(row.get("step")) == (args.by == "step")]
    return {
        "run_id": run["run"]["run_id"],
        "by": args.by,
        "items": rows,
        "live": live,
        "requests": [{"job_name": j["job_name"], "resources": j["resources"]} for j in run["jobs"]],
        "observed_at": format_time(observation.observed_at),
    }


def tasks(args):
    config, client = _context(args)
    run = _run(client, args.run)
    site, driver = _site(config, run["run"]["site_key"], run["run"]["account"])
    with _session(site, config) as session:
        observation = _poll(driver, site, session, run)
    snap = _snap(observation)
    items = []
    for j in run["jobs"]:
        relevant = [row for row in _run_executions(driver.name, j, snap) if row["index"] is not None]
        for row in _latest(relevant):
            items.append(
                {
                    "job_name": j["job_name"],
                    "index": row["index"],
                    "restart": row["restart"],
                    "state": row["state"],
                    "source": row["source"],
                }
            )
    failed = [row for row in items if row["state"] == "failed"]
    return {
        "run_id": run["run"]["run_id"],
        "counts": dict(Counter(row["state"] for row in items)),
        "failed": failed,
        "indices": [row["index"] for row in failed] if args.failed else None,
        "observed_at": snap["observed_at"],
    }


def _list_dir(session, root, path):
    entries, start = [], 0
    while True:
        page = session.request("listing_list", {"root": root, "path": path, "start": start}, timeout=TIMEOUT)
        entries.extend(page["items"])
        if len(entries) > MAX_LISTED:
            raise LedgerError("listing_too_large", f"directory listing exceeds {MAX_LISTED} entries")
        start = page["next"]
        if start is None:
            return entries


def files(args):
    config, client = _context(args)
    run = _run(client, args.run)
    root = _root(run)
    site, _ = _site(config, run["run"]["site_key"], run["run"]["account"])
    try:
        pattern = validate_pattern(args.glob or "*")
    except PatternError as exc:
        raise ToolError("usage", str(exc), exit_class="usage") from exc
    base = "state" if args.markers else "."
    recursive = "/" in pattern or "**" in pattern
    todo, items, visited = [base], [], 0
    with _session(site, config) as session:
        while todo:
            parent = todo.pop()
            for entry in _list_dir(session, root, parent):
                visited += 1
                if visited > MAX_LISTED:
                    raise LedgerError("listing_too_large", f"listing exceeds {MAX_LISTED} entries")
                relative = entry["name"] if parent == "." else parent + "/" + entry["name"]
                matched = relative[len("state/") :] if args.markers else relative
                receipt = (
                    entry["name"].startswith(("exit_status.", "attempt_started.")) or "receipt" in entry["name"].lower()
                )
                if match_pattern(pattern, matched) and (not args.markers or receipt):
                    items.append({**entry, "path": relative})
                if recursive and entry["directory"] and not entry["symlink"]:
                    todo.append(relative)
    items.sort(key=lambda x: x["path"])
    return stamp_observed({"run_id": run["run"]["run_id"], **list_result(items, None)})


def cat(args):
    config, client = _context(args)
    run = _run(client, args.run)
    site, _ = _site(config, run["run"]["site_key"], run["run"]["account"])
    with _session(site, config) as session:
        value = session.request("listing_cat", {"root": _root(run), "path": args.path}, timeout=TIMEOUT)
    return stamp_observed({"run_id": run["run"]["run_id"], "path": args.path, **value})


def _grep(value):
    presets = {
        "errors": r"(?i)error|exception|traceback|fatal",
        "oom": r"(?i)out.of.memory|oom|memoryerror",
        "progress": r"(?i)progress|iteration|percent|%",
    }
    value = presets.get(value, value)
    if value:
        try:
            re.compile(value)
        except re.error as exc:
            raise ToolError("usage", f"invalid regular expression: {exc}", exit_class="usage") from exc
    return value


def _emit(text, json_output, pattern=None):
    for line in text.splitlines(keepends=True):
        if pattern and not re.search(pattern, line):
            continue
        if json_output:
            write_event(sys.stdout, "log.line", text=line.rstrip("\r\n"))
        else:
            sys.stdout.write(line)
            if not line.endswith("\n"):
                sys.stdout.write("\n")
            sys.stdout.flush()


def logs(args):
    if not 0 <= args.lines <= MAX_BYTES or not 1 <= args.bytes <= MAX_BYTES or args.task is not None and args.task < 0:
        raise ToolError(
            "usage",
            f"lines must be nonnegative, bytes must be 1..{MAX_BYTES}, and task nonnegative",
            exit_class="usage",
        )
    pattern = _grep(args.grep)
    config, client = _context(args)
    run = _run(client, args.run)
    site, driver = _site(config, run["run"]["site_key"], run["run"]["account"])
    root = _root(run)
    with _session(site, config) as session:
        path = _log_path(session, root, scheduler=args.scheduler, task=args.task)
        if path is None:
            raise LedgerError("log_missing", "no matching recorded log is present")
        tail = session.request(
            "listing_tail",
            {"root": root, "path": path, "lines": args.lines, "bytes": args.bytes, "grep": pattern},
            timeout=TIMEOUT,
        )
        result = {
            "run_id": run["run"]["run_id"],
            "path": path,
            "text": tail["text"],
            "truncated": tail["truncated"],
            "offset": tail["offset"],
        }
        if args.follow:
            _emit(result.pop("text"), getattr(args, "json", False))
            offset = tail["offset"]
            pending = ""
            decoder = codecs.getincrementaldecoder("utf-8")("replace")
            while True:
                observation = _poll(driver, site, session, run)
                snap = _snap(observation)
                relevant = [
                    r
                    for r in snap["executions"]
                    if any(
                        j["scheduler_job_id"] and _belongs(driver.name, j["scheduler_job_id"], r) for j in run["jobs"]
                    )
                ]
                latest = _latest(relevant)
                done = bool(run["jobs"]) and all(
                    job["scheduler_job_id"]
                    and (matching := [row for row in latest if _belongs(driver.name, job["scheduler_job_id"], row)])
                    and all(row["state"] in ("succeeded", "failed", "cancelled") for row in matching)
                    for job in run["jobs"]
                )
                chunk = session.request(
                    "listing_read", {"root": root, "path": path, "offset": offset, "bytes": args.bytes}, timeout=TIMEOUT
                )
                offset = chunk["offset"]
                if chunk["reset"]:
                    pending += decoder.decode(b"", final=True)
                    decoder = codecs.getincrementaldecoder("utf-8")("replace")
                pending += decoder.decode(base64.b64decode(chunk["data"]))
                complete, separator, partial = pending.rpartition("\n")
                if separator:
                    _emit(complete + separator, getattr(args, "json", False), pattern)
                    pending = partial
                if len(pending) > MAX_BYTES:
                    _emit(pending, getattr(args, "json", False), pattern)
                    pending = ""
                if done and offset >= chunk["size"]:
                    pending += decoder.decode(b"", final=True)
                    _emit(pending, getattr(args, "json", False), pattern)
                    result["offset"] = offset
                    break
                if offset >= chunk["size"]:
                    time.sleep(1)
    return stamp_observed(result)


def capacity(args):
    config = load_ledger_config()
    site, driver = _site(config, args.site, args.account)
    _require(driver, "capacity")
    with _session(site, config) as session:
        result = driver.capacity(session, user=site.site["user"], timeout=TIMEOUT)
    if not result.complete:
        partial = {
            "site": result.site,
            "scheduler": result.scheduler,
            "summaries": _json(dict(result.summaries)),
            "observed_at": format_time(result.observed_at),
        }
        raise ToolError(
            "capacity_incomplete",
            result.error or "capacity unavailable",
            exit_class="incomplete",
            retry=True,
            fix="check the scheduler and site connection",
            result=partial,
        )
    return {
        "site": result.site,
        "scheduler": result.scheduler,
        "summaries": _json(dict(result.summaries)),
        "observed_at": format_time(result.observed_at),
    }


def _check_compute_job(session, site, driver, root, places):
    import importlib
    import uuid

    name = driver.name
    if name not in {"slurm", "torque", "direct"}:
        return [
            {
                "name": "compute.job",
                "ok": False,
                "value": f"driver {name} has no compute check",
                "fix": "use a driver that supports the site job check",
            }
        ]
    if not PurePosixPath(root).is_absolute():
        return [
            {
                "name": "compute.job",
                "ok": False,
                "value": root,
                "fix": "use an absolute [storage] root",
            }
        ]

    check_id = uuid.uuid4().hex
    direct_id = "direct-" + check_id[:12]
    # In a root of several accounts each has its own folder, since the probe's folder must be its account's alone.
    folder = ".rrun-check"
    if site.accounts:
        folder += "." + re.sub(r"[^A-Za-z0-9_.-]", "_", site.site["user"])
    directory = str(PurePosixPath(root) / folder / check_id)
    defaults = site.tables["submit"]["defaults"]
    routing = {"slurm": ("partition", "account", "qos"), "torque": ("queue", "account"), "direct": ()}
    resources = {key: defaults[key] for key in routing[name] if defaults[key] is not ABSENT}
    resources["walltime"] = 60
    renderer = importlib.import_module(f"rrun.drivers.{name}").render_submit
    rendered = renderer(
        {"name": "probe", "after": {}, "resources": resources},
        run_id=f"check/{datetime.now(timezone.utc):%Y%m%dT%H%MZ}-{check_id[:6]}",
        run_dir=directory,
        script=directory + "/probe.sh",
    )
    return session.request(
        "check_job",
        {
            "root": root,
            "places": places,
            # The probe creates a missing node place by the launcher's own rule, so it carries the launcher.
            "launcher": endpoint_modules(endpoint)["launcher"],
            "python": site.ssh["python"],
            "check_id": check_id,
            **({"folder": folder} if site.accounts else {}),
            "direct_id": direct_id,
            "scheduler": name,
            "directives": rendered["directives"],
            "argv": [arg.replace("{direct_job_id}", direct_id) for arg in rendered["argv"]],
        },
        timeout=150,
    )


def _shared_findings(session, site, root, checks):
    """Fail the storage checks of a root or scratch places that cannot serve every account of a site."""
    from rrun.commands.submit import _shared_places

    problems = _shared_places(site, session, root, [*site.tables["storage"]["scratch"], "node"])
    found = {("scratch.root" if name == "root" else name): text for name, text in problems["scratch"].items()}
    found["root"] = problems["root"]
    for name, problem in found.items():
        if problem is None:
            continue
        check = next((item for item in checks if item["name"] == "storage." + name), None)
        if check is None:
            check = {"name": "storage." + name, "value": None}
            checks.append(check)
        check.update(ok=False, fix=problem)


def _check_account(site, config, driver, checks, *, job_check, shared):
    """Run the checks of one account in its own session; `shared` also checks what all accounts need."""
    with _session(site, config, actions=job_check, stage=shared) as session:
        checks.extend(
            [
                {"name": "login", "ok": True, "value": session.alias, "fix": None},
                {
                    "name": "identity",
                    "ok": True,
                    "value": {"user": session.hello.get("user"), "host": session.hello.get("host")},
                    "fix": None,
                },
            ]
        )
        storage = site.tables["storage"]
        if storage["resolver"] is not ABSENT:
            response = _commands(session, [storage["resolver"]])[0]
            if response["status"] != 0:
                raise ToolError(
                    "site_check_failed",
                    "storage resolver failed",
                    exit_class="incomplete",
                    fix="check storage.resolver in the site file",
                )
            storage = parse_resolver_output(response["stdout"], source="storage resolver")
        # Scratch inside the run directory is part of the root, which is probed; a cache is probed like scratch.
        scratch = {
            ("scratch.root" if name == "root" else name): path
            for name, path in storage["scratch"].items()
            if path not in RUN_SCRATCH_FORMS
        }
        scratch.update({"cache." + name: path for name, path in storage.get("cache", {}).items()})
        places = {"root": storage["root"], **scratch}
        probe = session.request("listing_probe", {"places": places}, timeout=TIMEOUT)
        checks.append(
            {
                "name": "interpreter",
                "ok": True,
                "value": {"version": probe["python"], "path": probe["executable"]},
                "fix": None,
            }
        )
        for place in probe["places"]:
            check = {
                "name": "storage." + place["name"],
                "ok": place["ok"],
                "value": place,
                "fix": None if place["ok"] else "check [storage] paths in the site file",
            }
            if site.accounts and place["name"] == "root" and place.get("group") != place.get("folder_group"):
                check["warning"] = "a new file in the shared root does not get the root's group; chmod 2775 the root"
            checks.append(check)
        if shared:
            _shared_findings(session, site, probe["places"][0]["path"], checks)
        name = driver.name
        versions = {
            "slurm": ["squeue", "--version"],
            "torque": ["qstat", "--version"],
            "direct": ["systemctl", "--version"],
        }
        health = {
            "slurm": ["squeue", "-h", "-r", "-u", site.site["user"], "-o", "%i|%T|%r"],
            "torque": ["qstat", "-x", "-t"],
            "direct": ["systemctl", "--user", "show-environment"],
        }
        commands = [versions[name], health[name]] if name in versions else []
        quota = site.tables["capabilities"]["quota_command"]
        if quota is not ABSENT:
            try:
                quota_argv = shlex.split(quota)
                if not quota_argv:
                    raise ValueError("command is empty")
                commands.append(quota_argv)
            except ValueError as exc:
                raise ToolError("usage", f"invalid quota_command: {exc}", exit_class="usage") from exc
        replies = _commands(session, commands) if commands else []
        if name in versions:
            version, healthy = replies[:2]
            checks.append(
                {
                    "name": "scheduler_version",
                    "ok": version["status"] == 0,
                    "value": version["stdout"].strip() or version["stderr"].strip(),
                    "fix": None if version["status"] == 0 else "check the scheduler version command",
                }
            )
            checks.append(
                {
                    "name": "scheduler",
                    "ok": healthy["status"] == 0,
                    "value": name,
                    "code": None if healthy["status"] == 0 else "scheduler_down",
                    "fix": None if healthy["status"] == 0 else "check the scheduler and site connection",
                }
            )
        else:
            checks.append({"name": "scheduler", "ok": True, "value": name, "fix": None})
        if quota is not ABSENT:
            quota_result = replies[-1]
            checks.append(
                {
                    "name": "quota",
                    "ok": quota_result["status"] == 0,
                    "value": quota_result["stdout"].strip() or quota_result["stderr"].strip(),
                    "fix": None if quota_result["status"] == 0 else "check [capabilities] quota_command",
                }
            )
        else:
            checks.append({"name": "quota", "ok": True, "value": None, "fix": None})
        if job_check and all(check["ok"] for check in checks if check["name"] != "quota"):
            compute_places = {f"compute.storage.{name}": path for name, path in scratch.items()}
            node_scratch = site.tables["capabilities"]["node_scratch"]
            if node_scratch is not ABSENT:
                compute_places["compute.node_scratch"] = node_scratch
            root = probe["places"][0]["path"]
            checks.extend(_check_compute_job(session, site, driver, root, compute_places))


@_observed
def site_check(args):
    job_check = getattr(args, "job", False)
    chosen = getattr(args, "account", None)
    config = load_ledger_config()
    try:
        site, driver = _site(config, args.site, chosen)
    except ToolError as exc:
        result = stamp_observed(
            {
                "site": args.site,
                "checks": [{"name": "site_file", "ok": False, "value": exc.message, "code": exc.code, "fix": exc.fix}],
            }
        )
        raise ToolError(
            exc.code, exc.message, exit_class=exc.exit_class, retry=exc.retry, fix=exc.fix, result=result
        ) from exc
    checks = [{"name": "site_file", "ok": True, "value": str(site.path), "fix": None}]
    result = stamp_observed({"site": site.key, "checks": checks})
    unreached = None
    names = [chosen] if chosen else list(site.accounts) or [None]
    for index, name in enumerate(names):
        found = []
        try:
            view = _site(config, args.site, name)[0] if site.accounts else site
            _check_account(view, config, driver, found, job_check=job_check, shared=bool(site.accounts) and not index)
        except ToolError as exc:
            found.append({"name": "session", "ok": False, "code": exc.code, "value": exc.message, "fix": exc.fix})
            unreached = unreached or exc
        if site.accounts:
            found = [{**check, "account": name or site.site["user"]} for check in found]
        checks.extend(found)
    if job_check:
        result = stamp_observed(result)
    if unreached is not None:
        raise ToolError(
            unreached.code,
            unreached.message,
            exit_class=unreached.exit_class,
            retry=unreached.retry,
            fix=unreached.fix,
            result=result,
        ) from unreached
    failed = [check for check in checks if not check["ok"]]
    if failed:
        down = next((item for item in failed if item.get("code") == "scheduler_down"), None)
        raise ToolError(
            "scheduler_down" if down else "site_check_failed",
            "one or more site checks failed",
            exit_class="unreachable" if down else "incomplete",
            retry=bool(down),
            fix=(down or failed[0])["fix"],
            result=result,
        )
    return result


def add_commands(subparsers: Any, options: Callable[[Any], None]) -> None:
    """Register the observation commands."""
    handlers = {
        "queue": (queue, "rrun queue example-cluster"),
        "job": (job, "rrun job ./hello\nrrun job example-cluster:12345"),
        "usage": (usage, "rrun usage ./hello --by step"),
        "tasks": (tasks, "rrun tasks ./hello --failed"),
        "logs": (logs, "rrun logs ./hello -n 40 --grep errors"),
        "files": (files, "rrun files ./hello 'output/*'"),
        "cat": (cat, "rrun cat ./hello output/hello.txt"),
        "capacity": (capacity, "rrun capacity example-cluster"),
    }
    parsers = {}
    for name, (handler, example) in handlers.items():
        parser = subparsers.add_parser(name, epilog=example)
        options(parser)
        parser.set_defaults(handler=_observed(handler), renderer=render_result)
        parsers[name] = parser
    parsers["queue"].add_argument("sites", nargs="*")
    parsers["job"].add_argument(
        "target",
        help="@last, full ID, RUNNAME, label, 4+ fragment; KEY/ or ./",
    )
    for name in ("usage", "tasks", "logs", "files", "cat"):
        parsers[name].add_argument("run", help="@last, full ID, RUNNAME, label, 4+ fragment; KEY/ or ./")
    parsers["usage"].add_argument("--by", choices=("step",), default=None)
    parsers["tasks"].add_argument("--failed", action="store_true")
    parsers["logs"].add_argument("-n", "--lines", type=int, default=20)
    parsers["logs"].add_argument("--bytes", type=int, default=65536)
    parsers["logs"].add_argument("--task", type=int)
    parsers["logs"].add_argument("--scheduler", action="store_true")
    parsers["logs"].add_argument("--grep")
    parsers["logs"].add_argument("--follow", action="store_true")
    parsers["files"].add_argument("glob", nargs="?")
    parsers["files"].add_argument("--markers", action="store_true")
    parsers["cat"].add_argument("path")
    parsers["capacity"].add_argument("site")
    for name in ("queue", "job", "capacity"):
        parsers[name].add_argument("--account", help="one of the site's accounts; without it, the site's own")
