# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Reconcile endpoint evidence with the store."""

import base64
from contextlib import ExitStack, contextmanager

from rrun.commands.observe import _result
from rrun.common.session import host_matches
from rrun.store.handover import HANDOVER_ERRORS


def _inspect_run(session, resolved, run_id, driver, timeout):
    """Read one run's receipts in the session of its account, and look up the seal jobs that the store lacks."""
    run = resolved["run"]
    if run["account"] is not None and session.hello["user"] != run["account"]:
        raise ValueError("site account differs from the frozen run account")
    patterns = resolved["submission"]["hostnames"]
    if patterns and not host_matches(session.hello["host"], patterns):
        raise ValueError("site hostname differs from the frozen run hostnames")
    inspected = session.request("reconcile_inspect", {"run_directory": run["run_directory"]}, timeout=timeout)
    if inspected["driver"] and inspected["driver"] != driver.name:
        raise ValueError("site driver differs from the frozen run driver")
    known = {job["job_name"] for job in resolved["jobs"]}
    for submission in inspected["seal_submissions"]:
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
    return inspected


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


def supply_missing_seal(client, session, resolved, site, driver, holder, timeout, *, stopped=False):
    """Supply a seal for stopped payloads, or leave uncertain work pending.

    ``stopped`` says that the site's check of an abandoned run found that no job of it can run, whatever the ledger has.
    """
    import hashlib
    import importlib
    import os

    from rrun.common.sites import ABSENT
    from rrun.launcher.headers import seal_header
    from rrun.model.spec import resources

    run = resolved["run"]
    jobs = resolved["jobs"]
    if run["outputs_state"] != "open":
        return {"status": "already_sealed"}
    active = [j for j in jobs if j["outcome"] not in ("succeeded", "failed", "cancelled")]
    if active and not stopped:
        return {"status": "seal_pending" if all(j["role"] == "seal" for j in active) else "payload_active"}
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


def _supply_into_row(client, session, resolved, site, driver, holder, timeout, row, *, stopped=False):
    """Supply a missing seal and say in the run's row what that did."""
    supply = supply_missing_seal(client, session, resolved, site, driver, holder, timeout, stopped=stopped)
    if supply["status"] in ("sealed", "existing"):
        if supply["status"] == "sealed":
            row["direct_seals"].append(
                {"seal_number": supply["seal"]["seal_number"], "digest": supply["seal"]["digest"]}
            )
        if supply["seal"] and supply["seal"]["recorded"]:
            row["seals_recorded"].append(supply["seal"])
    elif supply["status"] == "submitted" and supply["created"]:
        row["seal_jobs_submitted"].append({"name": supply["name"], "id": supply["id"]})
    elif supply["status"] == "seal_unknown":
        row["seal_pending"] = supply


def _settle_run(client, session, inspected, site, driver, holder, recover_scratch, timeout, row):
    """Recover a run's seal jobs, record or supply its seal, and recover its scratch."""
    run_id = row["run_id"]
    resolved = _result(client.query("run.resolve", {"handle": run_id, "project_id": None}))
    orphan = _recover_seal_submissions(client, session, resolved, inspected, driver, holder, timeout)
    if orphan:
        row["seal_pending"] = orphan
    elif inspected["seal_submissions"]:
        resolved = _result(client.query("run.resolve", {"handle": run_id, "project_id": None}))
    if resolved["run"]["outputs_state"] == "open" and not orphan:
        seal = record_latest_seal(client, session, run_id, resolved["run"]["run_directory"], timeout, holder)
        if seal is None:
            _supply_into_row(client, session, resolved, site, driver, holder, timeout, row)
        elif seal["recorded"]:
            row["seals_recorded"].append(seal)
    if recover_scratch:
        _recover_targets(client, session, resolved, inspected, site, driver, holder, timeout, row)


def _settle_abandoned(client, config, site_key, run_ids, recover_scratch, timeout):
    """Record the seals and recover the scratch of the abandoned runs of which no job can start or run.

    No payload job is submitted for them, and a seal is supplied only to a run whose retry reopened sealed outputs.

    A failure is reported in the run's row: a run that was given up must not leave every later reconcile incomplete.
    """
    import uuid

    import rrun.endpoint as endpoint
    from rrun.commands.clean import _check_abandoned
    from rrun.commands.observe import open_site_session
    from rrun.common.session import endpoint_modules
    from rrun.drivers.base import load_driver
    from rrun.sites.tables import load_site_file

    holder, rows, sessions, shut = str(uuid.uuid4()), [], {}, {}

    def lease(action):
        request = {"site": site_key, "holder": holder, "action": action, "lease_seconds": 600}
        _result(client.lease("observe.lock", request))

    def release():
        try:
            lease("release")
        except Exception as exc:
            if getattr(exc, "code", None) in HANDOVER_ERRORS:
                raise

    with ExitStack() as stack:
        stack.callback(release)
        for run_id in run_ids:
            row = {"run_id": run_id, "seals_recorded": [], "seal_jobs_submitted": [], "direct_seals": [], "scratch": []}
            try:
                context = _result(client.query("clean.context", {"run_id": run_id}))
                described = context["own"]
                site_file = load_site_file(site_key, config=config)
                several, own = bool(getattr(site_file, "accounts", ())), site_file.site["user"]
                account = described["account"] or own
                # No session may be asked about a run of an account that left the site file, and nothing waits for it.
                if account not in (site_file.accounts if several else (own,)):
                    continue
                driver = load_driver(site_file.tables["scheduler"]["driver"])(
                    site_key, capabilities=site_file.tables["capabilities"]
                )
                if account in shut:
                    raise RuntimeError(shut[account])
                if account not in sessions:
                    try:
                        view = load_site_file(site_key, config=config, account=account) if several else site_file
                        opened = open_site_session(
                            view,
                            config,
                            package=endpoint.__name__,
                            modules=endpoint_modules(endpoint),
                            ops=sorted(set(driver.endpoint_modules) | {"cleanup", "readers", "reconcile", "submit"}),
                        )
                        sessions[account] = view, stack.enter_context(opened)
                    except Exception as exc:
                        shut[account] = str(exc) or type(exc).__name__
                        raise
                view, session = sessions[account]
                lease("acquire")
                found = _check_abandoned(
                    view, session, driver, described, context["store_id"], plan=False, seal_jobs=True
                )
                if found.get("gone"):
                    continue
                if found["reason"] is not None:
                    row["waiting"] = found["reason"]
                else:
                    resolved = _result(client.query("run.resolve", {"handle": run_id, "project_id": None}))
                    directory = described["run_directory"]
                    if resolved["run"]["outputs_state"] == "open":
                        seal = record_latest_seal(client, session, run_id, directory, timeout, holder)
                        if seal is not None:
                            if seal["recorded"]:
                                row["seals_recorded"].append(seal)
                        elif _result(client.query("reconcile.receipt_status", {"run_id": run_id}))["receipt_number"]:
                            # Its seal history rules out --discard-unsealed, so only a new seal lets it be cleaned.
                            _supply_into_row(
                                client, session, resolved, view, driver, holder, timeout, row, stopped=True
                            )
                            if "seal_pending" in row:
                                row["waiting"] = "seal job {name}: {reason}".format(**row["seal_pending"])
                    if recover_scratch:
                        inspected = session.request("reconcile_inspect", {"run_directory": directory}, timeout=timeout)
                        _recover_targets(client, session, resolved, inspected, view, driver, holder, timeout, row)
            except Exception as exc:
                if getattr(exc, "code", None) in HANDOVER_ERRORS:
                    raise
                row["waiting"] = str(exc) or type(exc).__name__
            rows.append(row)
    return rows


def reconcile_sites(client, config, *, site=None, run_ids=None, bare_jobs=(), recover_scratch=True, timeout=120):
    """Flush once, then reconcile sites concurrently under their store leases."""
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timezone
    import uuid

    import rrun.endpoint as endpoint
    from rrun.commands.observe import _run_site, open_site_session
    from rrun.common.output import SESSION_ERRORS, ToolError, stamp_observed
    from rrun.common.session import endpoint_modules
    from rrun.drivers.base import load_driver
    from rrun.sites.tables import load_site_file

    flush = client.flush()
    if flush.stopped_code in HANDOVER_ERRORS:
        _result({"ok": False, "error": flush.stopped_error})
    flushed = sum(1 for disposition, _ in flush.results.values() if disposition == "applied")
    listed = _result(client.query("reconcile.runs", {"site": site}))
    rows = listed["runs"]
    # A caller that names runs is done with an abandoned one. A store one version older lists none.
    abandoned = {}
    for row in listed.get("abandoned", []) if run_ids is None else []:
        abandoned.setdefault(row["site_key"], []).append(row["run_id"])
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
        several, names, failed, refused, gone = False, [], {}, {}, set()
        ends_site = (*HANDOVER_ERRORS, "reconcile_busy", "reconcile_lock_lost")

        @contextmanager
        def of_account(name):
            """With several accounts, one that fails is recorded and the others go on."""
            try:
                yield
            except Exception as exc:
                if not several or getattr(exc, "code", None) in ends_site:
                    raise
                failed.setdefault(name, str(exc) or type(exc).__name__)

        def add_row(run_id):
            row = {"run_id": run_id, "seals_recorded": [], "seal_jobs_submitted": [], "direct_seals": [], "scratch": []}
            result["runs"].append(row)
            return row

        def refuse(name, row, exc):
            """Record what kept one run of an account from being settled, while its other runs go on."""
            row["error"] = str(exc) or type(exc).__name__
            refused.setdefault(name, []).append("run {}: {}".format(row["run_id"], row["error"]))

        def reasons():
            return "; ".join("account {}: {}".format(*item) for item in sorted(failed.items()))

        try:
            site_file = load_site_file(site_key, config=config)
            several, own = bool(getattr(site_file, "accounts", ())), site_file.site["user"]
            driver = load_driver(site_file.tables["scheduler"]["driver"])(
                site_key, capabilities=site_file.tables["capabilities"]
            )
            _result(client.lease("observe.lock", {"site": site_key, "holder": holder, "lease_seconds": 600}))
            locked = True
            records = {}
            for run_id in ids:
                records[run_id] = _result(client.query("run.submission", {"handle": run_id, "project_id": None}))
            account_of = {run_id: records[run_id]["run"]["account"] or own for run_id in ids}
            known = site_file.accounts if several else (own,)
            # No session may be asked about a run of an account that left the site file. Once sealed, such a run leaves
            # nothing unfinished, so it counts only for a caller that asks about it by name.
            gone = {
                account_of[run_id]
                for run_id in ids
                if account_of[run_id] not in known
                and (run_ids is not None or records[run_id]["run"]["outputs_state"] == "open")
            }
            failed.update(dict.fromkeys(gone, "the frozen run account is no longer in the site file"))
            ids = [run_id for run_id in ids if account_of[run_id] in known]
            names = sorted({account_of[run_id] for run_id in ids} | ({own} if bare or not (ids or gone) else set()))
            with ExitStack() as stack:
                views, sessions, inspected = {}, {}, {}
                # Inspect every run before any observation or recovery write; leave out one whose files cannot be read.
                for name in names:
                    with of_account(name):
                        views[name] = load_site_file(site_key, config=config, account=name) if several else site_file
                        session = stack.enter_context(
                            open_site_session(
                                views[name],
                                config,
                                package=endpoint.__name__,
                                modules=endpoint_modules(endpoint),
                                ops=sorted(set(driver.endpoint_modules) | {"reconcile", "submit"}),
                            )
                        )
                        for run_id in ids:
                            if account_of[run_id] != name:
                                continue
                            try:
                                inspected[run_id] = _inspect_run(session, records[run_id], run_id, driver, timeout)
                            except ToolError as exc:
                                # These codes are about the session; any other is the endpoint's answer about this run.
                                if exc.code in SESSION_ERRORS:
                                    raise
                                refuse(name, add_row(run_id), exc)
                        sessions[name] = session
                if not sessions:
                    raise RuntimeError(reasons())
                observation = _run_site(
                    client,
                    config,
                    site_key,
                    bool(ids),
                    bare,
                    datetime.now(timezone.utc),
                    timeout,
                    holder=holder,
                    **({"sessions": sessions} if several else {"session": sessions[own]}),
                )
                asked = observation.get("accounts", {})
                for name, reason in asked.items():
                    if reason is not None:
                        failed.setdefault(name, reason)
                # Where every account that was asked failed, one that had nothing to ask still goes on.
                go_on = asked and None not in asked.values() and set(names) - set(failed)
                if observation["status"] == "busy" or (observation["status"] == "failed" and not go_on):
                    raise RuntimeError(observation.get("reason", "site observation failed"))
                if bare:
                    result["bare"] = observation.get("bare", {})
                for run_id in ids:
                    name = account_of[run_id]
                    if name in failed or run_id not in inspected:
                        continue
                    session, view = sessions[name], views[name]
                    with of_account(name):
                        _result(
                            client.lease(
                                "observe.lock",
                                {"site": site_key, "holder": holder, "action": "renew", "lease_seconds": 600},
                            )
                        )
                        row = add_row(run_id)
                        try:
                            _settle_run(
                                client, session, inspected[run_id], view, driver, holder, recover_scratch, timeout, row
                            )
                        except Exception as exc:
                            if getattr(exc, "code", None) in ends_site:
                                raise
                            refuse(name, row, exc)
            for name, errors in refused.items():
                failed[name] = "; ".join([*errors, failed[name]] if name in failed else errors)
            result["checked"] = not failed
            if failed:
                result["reason"] = reasons() if several or gone else failed[own]
        except Exception as exc:
            if getattr(exc, "code", None) in HANDOVER_ERRORS:
                raise
            result["reason"] = str(exc) or type(exc).__name__
            for name in names:
                failed.setdefault(name, result["reason"])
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
        if several or gone:
            result["accounts"] = {
                name: {"checked": name not in failed, "reason": failed.get(name)} for name in sorted(gone.union(names))
            }
        return result

    def visit(site_key):
        # A site with nothing but abandoned runs is not checked as a whole, as nothing on it can be left incomplete.
        if site_key in groups:
            result = run_site(site_key, groups[site_key])
        else:
            result = {"checked": True, "reason": None, "runs": []}
        if site_key in abandoned:
            given_up = abandoned[site_key]
            result["runs"] += _settle_abandoned(client, config, site_key, given_up, recover_scratch, timeout)
        return result

    keys = [*groups, *(key for key in abandoned if key not in groups)]
    with ThreadPoolExecutor(max_workers=max(1, len(keys))) as pool:
        futures = {name: pool.submit(visit, name) for name in keys}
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

    run = resolved["run"]
    for item in inspected["cleanup"]:
        receipt = item.get("receipt", {})
        status = receipt.get("state")
        # The job ended while it created its scratch folder: the path, if there is one, is in the owner record.
        interrupted = status == "pending" and "scratch_path" in receipt and receipt["scratch_path"] is None
        path = item.get("owner_path") if interrupted else receipt.get("scratch_path")
        if "error" in item:
            outcome = {"attempt": item["attempt"], "state": "pending", "reason": item["error"]}
        elif status == "removed":
            outcome = {
                "attempt": item["attempt"],
                "state": "removed",
                "reason": receipt.get("reason", "cleanup receipt confirms removal"),
            }
        elif status == "not_created":
            outcome = {
                "attempt": item["attempt"],
                "state": "not_created",
                "reason": receipt.get("reason", "nothing was created"),
            }
        elif status != "pending" or not (isinstance(path, str) or (interrupted and "owner_path" not in item)):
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
            if driver.name == "direct":
                args["host"] = run["host_seen"]
            # Only where a job's ID was never recorded, so that a recovery job submitted earlier keeps its script.
            if run["launch_state"] == "abandoned" and any(
                job["role"] != "seal" and not job["scheduler_job_id"] for job in resolved["jobs"]
            ):
                args["abandoned"] = True
            # Without an outside owner record there is no node to send a job to, and no folder left to look for.
            if inspected["node_local"] and driver.name == "slurm" and "owner_path" in item:
                modules = endpoint_modules(endpoint)
                args["program"], args["launcher"] = modules["reconcile"], modules["launcher"]
                args["python"] = session.request("resolve_program", {"python": site.ssh["python"]}, timeout=timeout)[
                    "python"
                ]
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
        # The store lists no target for a folder that may never have existed, since clean would then wait for it.
        # Nor does it while the kind is unknown: no plan of clean would match a row of the wrong kind.
        if (
            inspected["node_local"] is not None
            and isinstance(path, str)
            and path.startswith("/")
            and not (interrupted and outcome["state"] != "removed")
        ):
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
