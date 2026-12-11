# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Reconcile endpoint evidence with the store."""

import base64

from rrun.commands.observe import _result
from rrun.store.handover import HANDOVER_ERRORS


def record_latest_seal(client, session, run_id, run_directory, timeout, holder):
    """Upload and atomically record the highest available seal receipt."""
    after = _result(client.query("reconcile.receipt_status", {"run_id": run_id}))["receipt_number"]
    value = session.request("reconcile_receipts", {"run_directory": run_directory, "after": after}, timeout=timeout)
    receipt = value["receipt"]
    if receipt is None:
        return None
    if "manifest_b64" in value:
        data = base64.b64decode(value["manifest_b64"], validate=True)
    else:
        parts = []
        offset = 0
        while offset < value["manifest_size"]:
            chunk = session.request(
                "reconcile_manifest_chunk",
                {"run_directory": run_directory, "digest": receipt["digest"], "offset": offset},
                timeout=timeout,
            )
            piece = base64.b64decode(chunk["data"], validate=True)
            if chunk["size"] != value["manifest_size"] or not piece or chunk["offset"] != offset + len(piece):
                raise ValueError("seal manifest changed during transfer")
            parts.append(piece)
            offset += len(piece)
        data = b"".join(parts)
    _result(client.upload_manifest(data, role="seal"))
    args = {
        name: receipt[name]
        for name in ("digest", "file_count", "byte_total", "expectations", "unmet_patterns", "seal_job")
    }
    args.update(run_id=run_id, receipt_number=value["number"], sealed_at=receipt["finished_at"], holder=holder)
    return _result(client.write("reconcile.seal", args))


def supply_missing_seal(client, session, resolved, site, driver, holder, timeout):
    """Supply a seal for stopped payloads, or leave uncertain work pending."""
    import hashlib
    import importlib
    import os

    from rrun.common.sites import ABSENT
    from rrun.launcher.headers import seal_header
    from rrun.model.outcome import freeze_allowed
    from rrun.model.spec import resources

    run = resolved["run"]
    jobs = resolved["jobs"]
    if run["outputs_state"] != "open":
        return {"status": "already_sealed"}
    payload = {j["job_name"]: j["outcome"] for j in jobs if j["role"] != "seal"}
    if not freeze_allowed(payload) or any(
        value not in ("succeeded", "failed", "cancelled") for value in payload.values()
    ):
        return {"status": "payload_active"}
    if any(j["role"] == "seal" and j["outcome"] not in ("succeeded", "failed", "cancelled") for j in jobs):
        return {"status": "seal_pending"}
    after = _result(client.query("reconcile.receipt_status", {"run_id": run["run_id"]}))["receipt_number"]
    direct = session.request(
        "reconcile_direct_seal",
        {
            "run_directory": run["run_directory"],
            "inline_max_files": site.tables["seal"]["inline_max_files"],
            "after": after,
        },
        timeout=timeout,
    )
    if direct["status"] in ("sealed", "existing"):
        recorded = record_latest_seal(client, session, run["run_id"], run["run_directory"], timeout, holder)
        return {"status": direct["status"], "seal": recorded}
    if direct["status"] not in ("too_large", "job_started"):
        raise ValueError("unexpected direct seal outcome")
    used = {j["job_name"] for j in jobs}
    number = 1
    while "rrun-seal-" + str(number) in used:
        number += 1
    name = "rrun-seal-" + str(number)
    directory = run["run_directory"]
    script_path = os.path.join(directory, "state", "reconcile." + name + ".sh")
    raw = {k: v for k, v in site.tables["seal"]["job"].items() if v is not ABSENT}
    requested = resources(raw, "seal.job")
    planned = {"name": name, "role": "seal", "after": {}, "resources": requested}
    renderer = getattr(importlib.import_module(driver.__class__.__module__), "render_submit")
    rendered = renderer(planned, run_id=run["run_id"], run_dir=directory, script=script_path)
    python = session.request("resolve_program", {"python": site.ssh["python"]}, timeout=timeout)["python"]
    script = seal_header(
        driver.name, python=python, run_dir=directory, job_name=name, directives=rendered["directives"]
    )
    direct_id = (
        "direct-" + hashlib.sha256((run["run_id"] + ":" + name).encode()).hexdigest()[:12]
        if driver.name == "direct"
        else None
    )
    job = {
        "name": name,
        "argv": rendered["argv"],
        "after": {},
        "array": False,
        "user": site.site["user"],
        "since": run["registered_at"][:19],
        "direct_job_id": direct_id,
        "allocation": requested,
    }
    result = session.request(
        "submit_seal",
        {
            "run_dir": directory,
            "run_id": run["run_id"],
            "driver": driver.name,
            "job": job,
            "script": script,
            "commands": driver.commands,
        },
        timeout=timeout,
    )
    if result["status"] == "unknown":
        return {"status": "seal_unknown", "name": name, "reason": result["reason"]}
    visible = "rrun-" + direct_id + ".service" if driver.name == "direct" else run["run_id"] + ":" + name
    registered = _result(
        client.write(
            "reconcile.seal_job",
            {
                "run_id": run["run_id"],
                "holder": holder,
                "name": name,
                "id": result["id"],
                "visible_id": visible,
                "resources": requested,
                "allocation": result["allocation"],
            },
        )
    )
    return {"status": "submitted", **registered}


def reconcile_sites(client, config, *, site=None, run_ids=None, bare_jobs=(), recover_scratch=True, timeout=120):
    """Flush once, then reconcile sites concurrently under their store leases."""
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timezone
    import fnmatch
    import uuid

    import rrun.endpoint as endpoint
    from rrun.commands.observe import _run_site, open_site_session
    from rrun.common.output import stamp_observed
    from rrun.common.session import endpoint_modules
    from rrun.drivers.base import load_driver
    from rrun.sites.tables import load_site_file

    flush = client.flush()
    if flush.stopped_code in HANDOVER_ERRORS:
        _result({"ok": False, "error": flush.stopped_error})
    flushed = sum(1 for disposition, _ in flush.results.values() if disposition == "applied")
    rows = _result(client.query("reconcile.runs", {"site": site}))["runs"]
    if run_ids is not None:
        allowed = set(run_ids)
        rows = [row for row in rows if row["run_id"] in allowed]
    groups = {}
    for row in rows:
        groups.setdefault(row["site_key"], {"runs": [], "bare": []})["runs"].append(row["run_id"])
    for bare in bare_jobs:
        site_key, separator, job = bare.partition(":")
        if not separator or not site_key or not job:
            raise ValueError("bare job must be SITE:JOBID")
        groups.setdefault(site_key, {"runs": [], "bare": []})["bare"].append(job)
    if site is not None:
        groups.setdefault(site, {"runs": [], "bare": []})

    def run_site(site_key, group):
        ids, bare = group["runs"], group["bare"]
        result = {"checked": False, "reason": None, "runs": []}
        holder = str(uuid.uuid4())
        locked = False
        try:
            site_file = load_site_file(site_key, config=config)
            driver = load_driver(site_file.tables["scheduler"]["driver"])(
                site_key, capabilities=site_file.tables["capabilities"]
            )
            _result(client.lease("observe.lock", {"site": site_key, "holder": holder, "lease_seconds": 600}))
            locked = True
            with open_site_session(
                site_file,
                config,
                package=endpoint.__name__,
                modules=endpoint_modules(endpoint),
                ops=sorted(set(driver.endpoint_modules) | {"reconcile", "submit"}),
            ) as session:
                # Inspect all outstanding receipts before any observation or recovery write.
                inspected = {}
                for run_id in ids:
                    resolved = _result(client.query("run.submission", {"handle": run_id, "project_id": None}))
                    run = resolved["run"]
                    if run["account"] is not None and session.hello["user"] != run["account"]:
                        raise ValueError("site account differs from the frozen run account")
                    patterns = resolved["submission"]["hostnames"]
                    if patterns and not any(
                        fnmatch.fnmatchcase(session.hello["host"], pattern) for pattern in patterns
                    ):
                        raise ValueError("site hostname differs from the frozen run hostnames")
                    inspected[run_id] = session.request(
                        "reconcile_inspect", {"run_directory": resolved["run"]["run_directory"]}, timeout=timeout
                    )
                    if inspected[run_id]["driver"] and inspected[run_id]["driver"] != driver.name:
                        raise ValueError("site driver differs from the frozen run driver")
                    known = {job["job_name"] for job in resolved["jobs"]}
                    for submission in inspected[run_id]["seal_submissions"]:
                        if submission["name"] in known or "error" in submission:
                            continue
                        try:
                            submission["lookup"] = session.request(
                                "reconcile_find_seal",
                                {
                                    "run_directory": run["run_directory"],
                                    "run_id": run_id,
                                    "driver": driver.name,
                                    "name": submission["name"],
                                    "commands": driver.commands,
                                },
                                timeout=timeout,
                            )
                        except Exception as exc:
                            submission["lookup"] = {"status": "unknown", "reason": str(exc)}
                observation = _run_site(
                    client,
                    config,
                    site_key,
                    bool(ids),
                    bare,
                    datetime.now(timezone.utc),
                    timeout,
                    holder=holder,
                    session=session,
                )
                if observation["status"] in ("failed", "busy"):
                    raise RuntimeError(observation.get("reason", "site observation failed"))
                if bare:
                    result["bare"] = observation.get("bare", {})
                for run_id in ids:
                    _result(
                        client.lease(
                            "observe.lock",
                            {"site": site_key, "holder": holder, "action": "renew", "lease_seconds": 600},
                        )
                    )
                    resolved = _result(client.query("run.resolve", {"handle": run_id, "project_id": None}))
                    row = {
                        "run_id": run_id,
                        "seals_recorded": [],
                        "seal_jobs_submitted": [],
                        "direct_seals": [],
                        "scratch": [],
                    }
                    result["runs"].append(row)
                    orphan = _recover_seal_submissions(
                        client, session, resolved, inspected[run_id], driver, holder, timeout
                    )
                    if orphan:
                        row["seal_pending"] = orphan
                    elif inspected[run_id]["seal_submissions"]:
                        resolved = _result(client.query("run.resolve", {"handle": run_id, "project_id": None}))
                    if resolved["run"]["outputs_state"] == "open" and not orphan:
                        seal = record_latest_seal(
                            client, session, run_id, resolved["run"]["run_directory"], timeout, holder
                        )
                        if seal is not None:
                            if seal["recorded"]:
                                row["seals_recorded"].append(seal)
                        else:
                            supply = supply_missing_seal(client, session, resolved, site_file, driver, holder, timeout)
                            if supply["status"] in ("sealed", "existing"):
                                if supply["status"] == "sealed":
                                    row["direct_seals"].append(
                                        {
                                            "seal_number": supply["seal"]["seal_number"],
                                            "digest": supply["seal"]["digest"],
                                        }
                                    )
                                if supply["seal"] and supply["seal"]["recorded"]:
                                    row["seals_recorded"].append(supply["seal"])
                            elif supply["status"] == "submitted" and supply["created"]:
                                row["seal_jobs_submitted"].append({"name": supply["name"], "id": supply["id"]})
                            elif supply["status"] == "seal_unknown":
                                row["seal_pending"] = supply
                    if recover_scratch:
                        _recover_targets(
                            client, session, resolved, inspected[run_id], site_file, driver, holder, timeout, row
                        )
            result["checked"] = True
        except Exception as exc:
            if getattr(exc, "code", None) in HANDOVER_ERRORS:
                raise
            result["reason"] = str(exc) or type(exc).__name__
            if getattr(exc, "code", None) == "reconcile_busy":
                result["status"] = "busy"
        finally:
            if locked:
                try:
                    _result(client.lease("observe.lock", {"site": site_key, "holder": holder, "action": "release"}))
                except Exception as exc:
                    if getattr(exc, "code", None) in HANDOVER_ERRORS:
                        raise
                    result["checked"] = False
                    result["reason"] = "lease release failed: " + str(exc)
        return result

    with ThreadPoolExecutor(max_workers=max(1, len(groups))) as pool:
        futures = {name: pool.submit(run_site, name, group) for name, group in groups.items()}
        sites = {name: future.result() for name, future in futures.items()}
    from rrun.notify import deliver

    notifications = deliver(client, config)
    return stamp_observed(
        {"sites": sites, "spool_flushed": flushed, "spool_remaining": flush.remaining, "notifications": notifications}
    )


def reconcile(args):
    from rrun.commands.home_ops import run_on_ledgers
    from rrun.sites.config import load_ledger_config

    config = load_ledger_config()
    if getattr(args, "all_ledgers", False):
        return run_on_ledgers(args, config, lambda ledger: _reconcile(args, config, ledger))
    return _reconcile(args, config)


def _reconcile(args, config, ledger=None):
    from rrun.codes import LedgerError
    from rrun.commands.admin import build_client

    client = build_client(args, config) if ledger is None else build_client(args, config, ledger)
    result = reconcile_sites(client, config, site=args.site)
    result["scheduled_cleanup"] = _scheduled_cleanup(client, config, args.site)
    if result["spool_remaining"] or any(not value["checked"] for value in result["sites"].values()):
        raise LedgerError("reconcile_incomplete", "one or more sites could not be checked", result=result)
    return result


def _scheduled_cleanup(client, config, site):
    """Clean old configured runs locally through the ordinary clean operation."""
    from argparse import Namespace
    from datetime import timedelta

    from rrun.codes import LedgerError
    from rrun.commands import clean
    from rrun.common.output import ToolError
    from rrun.sites.config import resolve_ledger
    from rrun.store.schema import format_time, parse_time

    # Without a loaded configuration no kind enables scheduled cleanup.
    if config is None:
        return []
    ledger = getattr(client, "ledger", None) or resolve_ledger(config)
    if ledger.home != "local":
        return []
    policies = ledger.store_config.kinds
    if not any(policy.auto_clean_after_days and policy.auto_clean_sites for policy in policies.values()):
        return []
    now = parse_time(format_time())
    cursor = None
    rows = []
    while True:
        page = _result(client.query("runs.list", {"all": True, "site": site, "limit": 1000, "cursor": cursor}))
        for candidate in page["items"]:
            policy = policies.get(candidate["kind"])
            if (
                policy is None
                or policy.auto_clean_after_days is None
                or candidate["site"] not in policy.auto_clean_sites
                or now - parse_time(candidate["registered_at"]) < timedelta(days=policy.auto_clean_after_days)
            ):
                continue
            resolved = _result(client.query("run.resolve", {"handle": candidate["run_id"], "project_id": None}))
            if resolved["run"]["site_data_state"] == "cleaned":
                continue
            row = {
                "run_id": candidate["run_id"],
                "targets": [],
                "blockers": [],
                "cleaned": False,
                "observed_at": None,
                "age_days": None,
                "suggest_clean_after_days": None,
            }
            # The timer runs as the system actor; the configured policy is the owner's consent, recorded as a takeover.
            reason = "scheduled cleanup: {} runs on {} after {} days".format(
                candidate["kind"], candidate["site"], policy.auto_clean_after_days
            )
            clean_args = Namespace(plan=False, takeover=reason, attest_stopped=None, discard_unsealed=None)
            try:
                if resolved["run"]["site_data_state"] == "cleaning":
                    site_file, _ = clean.inspect._site(config, candidate["site"])
                    if site_file.tables["capabilities"]["attest_writers_stopped"]:
                        row["blockers"].append(
                            clean._blocker(
                                LedgerError(
                                    "clean_writers_active", "site requires a person to attest that writers stopped"
                                )
                            )
                        )
                        rows.append(row)
                        continue
                clean._run(client, config, clean_args, candidate["run_id"], row, scheduled=True)
            except (LedgerError, ToolError) as exc:
                row["blockers"].append(clean._blocker(exc))
            rows.append(row)
        cursor = page["cursor"]
        if cursor is None:
            break
    return rows


def add_commands(commands, options):
    """Register the reconcile command."""
    from rrun.common.output import render_result

    parser = commands.add_parser(
        "reconcile", epilog="rrun reconcile --site example-cluster\nrrun reconcile --all-ledgers"
    )
    options(parser)
    parser.add_argument("--site")
    parser.add_argument("--all-ledgers", action="store_true")
    parser.set_defaults(handler=reconcile, renderer=render_result)


def _recover_targets(client, session, resolved, inspected, site, driver, holder, timeout, row):
    import rrun.endpoint as endpoint
    from rrun.common.session import endpoint_modules
    from rrun.common.sites import ABSENT

    run = resolved["run"]
    for item in inspected["cleanup"]:
        receipt = item.get("receipt", {})
        path = receipt.get("scratch_path")
        if "error" in item:
            outcome = {"attempt": item["attempt"], "state": "pending", "reason": item["error"]}
        elif receipt.get("state") == "removed":
            outcome = {
                "attempt": item["attempt"],
                "state": "removed",
                "reason": receipt.get("reason", "cleanup receipt confirms removal"),
            }
        elif receipt.get("state") != "pending" or not isinstance(path, str):
            outcome = {
                "attempt": item["attempt"],
                "state": "pending",
                "reason": "cleanup receipt or scratch path is incomplete",
            }
        elif inspected["node_local"] is None:
            outcome = {
                "attempt": item["attempt"],
                "state": "pending",
                "reason": "frozen scratch location is unavailable",
            }
        elif not run["account"]:
            outcome = {"attempt": item["attempt"], "state": "pending", "reason": "frozen run account is unavailable"}
        elif not inspected["node_local"] and inspected["scratch_root"] != next(
            (place["absolute_path"] for place in resolved["storage_places"] if place["name"] == run["scratch_place"]),
            None,
        ):
            outcome = {
                "attempt": item["attempt"],
                "state": "pending",
                "reason": "scratch place differs from the frozen store record",
            }
        elif driver.name not in ("slurm", "direct"):
            outcome = {
                "attempt": item["attempt"],
                "state": "pending",
                "reason": "scratch recovery is unavailable for this driver",
            }
        else:
            _result(
                client.lease(
                    "observe.lock", {"site": run["site_key"], "holder": holder, "action": "renew", "lease_seconds": 600}
                )
            )
            args = {
                "run_directory": run["run_directory"],
                "run_id": run["run_id"],
                "attempt": item["attempt"],
                "expected_root": inspected["scratch_root"],
                "job_ids": [
                    {"id": job["scheduler_job_id"], "array_spec": job["array_spec"]}
                    for job in resolved["jobs"]
                    if job["role"] != "seal" and job["scheduler_job_id"]
                ],
                "user": site.site["user"],
                "since": run["registered_at"][:19],
                "commands": driver.commands,
            }
            if inspected["node_local"] and driver.name == "slurm":
                if site.tables["capabilities"].get("node_scratch", ABSENT) is ABSENT:
                    outcome = {
                        "attempt": item["attempt"],
                        "state": "pending",
                        "reason": "site does not allow node-local recovery",
                    }
                else:
                    args["program"] = endpoint_modules(endpoint)["reconcile"]
                    args["python"] = session.request(
                        "resolve_program", {"python": site.ssh["python"]}, timeout=timeout
                    )["python"]
                    try:
                        outcome = session.request("reconcile_node_recovery", args, timeout=timeout)
                    except Exception as exc:
                        outcome = {"state": "pending", "reason": str(exc)}
                    outcome["attempt"] = item["attempt"]
            else:
                if inspected["node_local"]:
                    args["on_node"] = True
                outcome = session.request("reconcile_recover_shared", args, timeout=timeout)
        outcome["path"] = path
        row["scratch"].append(outcome)
        if isinstance(path, str) and path.startswith("/"):
            _result(
                client.write(
                    "reconcile.cleanup",
                    {
                        "run_id": run["run_id"],
                        "holder": holder,
                        "path": path,
                        "kind": "node_local_scratch" if inspected["node_local"] else "scratch_place",
                        "state": outcome["state"],
                        "reason": outcome["reason"],
                    },
                )
            )


def _recover_seal_submissions(client, session, resolved, inspected, driver, holder, timeout):
    """Recover accepted seal jobs before recording their receipts."""
    run = resolved["run"]
    known = {job["job_name"] for job in resolved["jobs"]}
    for submission in inspected["seal_submissions"]:
        name = submission["name"]
        if name in known:
            continue
        if "error" in submission:
            return {"status": "seal_unknown", "name": name, "reason": submission["error"]}
        lookup = submission.get("lookup", {"status": "unknown", "reason": "seal job was not inspected"})
        if lookup["status"] != "submitted":
            return {
                "status": "seal_unknown",
                "name": name,
                "reason": lookup.get("reason", "scheduler acceptance is unconfirmed"),
            }
        intent = submission["intent"]
        if intent.get("run_id") != run["run_id"] or intent.get("driver") != driver.name:
            return {"status": "seal_unknown", "name": name, "reason": "frozen seal intent does not match this run"}
        payloads = [job for job in resolved["jobs"] if job["role"] != "seal"]
        if not payloads or any(job["outcome"] not in ("succeeded", "failed", "cancelled") for job in payloads):
            return {"status": "seal_unknown", "name": name, "reason": "payload termination is not confirmed"}
        job = intent["job"]
        reply = session.request(
            "submit_seal",
            {
                "run_dir": run["run_directory"],
                "run_id": run["run_id"],
                "driver": driver.name,
                "job": job,
                "script": intent["script"],
                "commands": driver.commands,
            },
            timeout=timeout,
        )
        if reply["status"] != "submitted":
            return {
                "status": "seal_unknown",
                "name": name,
                "reason": reply.get("reason", "scheduler acceptance is unconfirmed"),
            }
        visible = "rrun-" + job["direct_job_id"] + ".service" if driver.name == "direct" else run["run_id"] + ":" + name
        _result(
            client.write(
                "reconcile.seal_job",
                {
                    "run_id": run["run_id"],
                    "holder": holder,
                    "name": name,
                    "id": reply["id"],
                    "visible_id": visible,
                    "resources": job["allocation"],
                    "allocation": reply["allocation"],
                },
            )
        )
    return None
