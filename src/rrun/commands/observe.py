# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Shared, site-parallel scheduler observation."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import asdict
from datetime import datetime, timezone
import json
from pathlib import PurePosixPath
from time import monotonic
import uuid

from rrun.codes import LedgerError
from rrun.store.handover import HANDOVER_ERRORS
from rrun.common.session import endpoint_modules, open_site_session
from rrun.drivers.base import load_driver
from rrun.sites.tables import load_site_file
from rrun.store.schema import format_time, parse_time
from rrun.store.queries import observation_job_key
import rrun.endpoint as endpoint


def _result(reply):
    if not reply.get("ok"):
        error = reply.get("error", {})
        raise LedgerError(
            error.get("code", "internal"), error.get("message", "store operation failed"), **error.get("details", {})
        )
    return reply["result"]


def _snapshot(observation, covered):
    executions = []
    for (job, index, restart), execution in observation.executions.items():
        evidence = asdict(execution.evidence)
        for name in ("started_at", "ended_at", "observed_at"):
            if evidence[name] is not None:
                evidence[name] = format_time(evidence[name])
        evidence["notes"] = list(evidence["notes"])
        executions.append(
            {
                "job_id": job,
                "index": index,
                "restart": restart,
                "state": execution.state,
                "evidence": evidence,
                "reason": execution.reason,
                "node_list": execution.node_list,
            }
        )
    return {
        "scheduler": observation.scheduler,
        "observed_at": format_time(observation.observed_at),
        "complete": observation.complete,
        "executions": executions,
        "covered": [[j["run_id"], j["job_name"]] for j in covered],
    }


def _bare_executions(snapshot, name):
    parent, index = observation_job_key(snapshot["scheduler"], name)
    return [
        row for row in snapshot["executions"] if row["job_id"] == parent and (index is None or row["index"] == index)
    ]


def _since(submitted):
    """Return the earliest submission in epoch seconds with a clock margin."""
    return int(parse_time(min(submitted)).timestamp()) - 3600 if submitted else 0


def _run_accounts(client, jobs, own):
    """Name the account of each job's run; a store that does not list it with the jobs is asked run by run."""
    accounts = {}
    for job in jobs:
        run_id = job["run_id"]
        if run_id not in accounts:
            run = job
            if "account" not in job:
                run = _result(client.query("run.resolve", {"handle": run_id, "project_id": None}))["run"]
            accounts[run_id] = run["account"] or own
    return accounts


def _poll_account(site, config, driver, jobs, bare, timeout, session):
    """Ask one account's session about its own jobs and receipts, and about the bare job IDs given to it."""
    submitted = [j["submitted_at"] for j in jobs if j["submitted_at"]]
    since = _since(submitted)
    receipts = [
        {"job_id": j["scheduler_job_id"], "path": str(PurePosixPath(j["run_directory"]) / "state")}
        for j in jobs
        if j["run_directory"]
    ]
    manager = (
        nullcontext(session)
        if session is not None
        else open_site_session(
            site,
            config,
            package=endpoint.__name__,
            modules=endpoint_modules(endpoint),
            ops=list(driver.endpoint_modules),
        )
    )
    bare_poll = getattr(driver, "observe_bare", None) if bare else None
    user = site.site["user"]
    with manager as active_session:
        deadline = monotonic() + timeout
        observation = (
            driver.observe(active_session, user=user, since=since, receipts=receipts, timeout=timeout)
            if jobs or bare_poll is None
            else None
        )
        # A mixed poll keeps the run accounting window and its receipt evidence.
        if bare_poll is not None:
            bare_observation = bare_poll(active_session, user=user, jobs=bare, timeout=max(0, deadline - monotonic()))
        else:
            bare_observation = observation
    if observation is None:
        observation = bare_observation
    if not observation.complete:
        raise RuntimeError(observation.error or "incomplete observation")
    return observation, bare_observation


def _run_site(
    client, config, site_key, requested, bare, now, timeout, *, holder=None, session=None, sessions=None, account=None
):
    """Observe one site, each account of it through its own session about its own runs.

    `sessions` holds the sessions of a caller that asks only those accounts; `account` asks about the bare job IDs.
    """
    site = load_site_file(site_key, config=config)
    days = config.values["observe"]["unknown_poll_days"]
    jobs = (
        _result(client.query("observe.jobs", {"site": site_key, "now": format_time(now), "unknown_poll_days": days}))[
            "jobs"
        ]
        if requested
        else []
    )
    active = [job for job in jobs if job["outcome"] in (None, "pending", "running", "unknown") and not job["stuck"]]
    stuck = [job for job in jobs if job["stuck"]]
    result = {"status": "idle", "jobs": jobs, "stuck": stuck, "bare": {}}
    own, several = site.site["user"], bool(getattr(site, "accounts", ()))
    # A run of an account that left the site file is asked about in no session.
    askable = sessions if sessions is not None else site.accounts if several else (own,)
    accounts = _run_accounts(client, active, own)
    active = [job for job in active if accounts[job["run_id"]] in askable]
    if not active and not bare:
        return result
    own_lease = holder is None
    holder = str(uuid.uuid4()) if own_lease else holder
    locked = False

    def record_failure(message):
        failure = {
            "scheduler": site.tables["scheduler"]["driver"],
            "observed_at": format_time(datetime.now(timezone.utc)),
            "complete": False,
            "failure": {"code": "observation_failed", "message": message},
        }
        try:
            _result(client.write("observe.apply", {"site": site_key, "holder": holder, "observation": failure}))
        except Exception as storage_error:
            if getattr(storage_error, "code", None) in HANDOVER_ERRORS:
                raise
            result["record_error"] = str(storage_error)

    try:
        if active:
            if own_lease:
                _result(
                    client.lease(
                        "observe.lock",
                        {"site": site_key, "holder": holder, "lease_seconds": max(120, int(timeout) + 30)},
                    )
                )
            locked = True
            jobs = _result(
                client.query("observe.jobs", {"site": site_key, "now": format_time(now), "unknown_poll_days": days})
            )["jobs"]
            active = [
                job for job in jobs if job["outcome"] in (None, "pending", "running", "unknown") and not job["stuck"]
            ]
            accounts = _run_accounts(client, active, own)
            active = [job for job in active if accounts[job["run_id"]] in askable]
            result["jobs"] = jobs
            result["stuck"] = [job for job in jobs if job["stuck"]]
            if not active and not bare:
                return result
            record = _result(client.query("observe.last", {"site": site_key}))["observation"]
            if (
                record
                and record["last_good_at"]
                and 0
                <= (now - parse_time(record["last_good_at"])).total_seconds()
                < site.tables["scheduler"]["poll_min_seconds"]
            ):
                cached = json.loads(record["last_good_answer_json"])
                covered = {tuple(pair) for pair in cached.get("covered", [])}
                if all((job["run_id"], job["job_name"]) in covered for job in active) and all(
                    _bare_executions(cached, name) for name in bare
                ):
                    result.update(status="reused", observation=cached)
                    result["bare"] = {name: _bare_executions(cached, name) for name in bare}
                    return result
        cls = load_driver(site.tables["scheduler"]["driver"])
        driver = cls(site_key, capabilities=site.tables["capabilities"])
        if not several:
            observation, bare_observation = _poll_account(site, config, driver, active, bare, timeout, session)
            snap = _snapshot(observation, active)
        else:
            bare_account = account or own
            asked = {accounts[job["run_id"]] for job in active} | ({bare_account} if bare else set())
            parts, failed = [], {}
            bare_observation = None
            for name in sorted(asked):
                mine = [job for job in active if accounts[job["run_id"]] == name]
                named = bare if name == bare_account else []
                if sessions is not None and name not in sessions:
                    failed[name] = "its session could not be opened"
                    continue
                try:
                    view = load_site_file(site_key, config=config, account=name)
                    given = (sessions or {}).get(name)
                    observation, bare_rows = _poll_account(view, config, driver, mine, named, timeout, given)
                except Exception as exc:
                    if getattr(exc, "code", None) in HANDOVER_ERRORS:
                        raise
                    failed[name] = str(exc) or type(exc).__name__
                    continue
                if named:
                    bare_observation = bare_rows
                # What one account's poll says of another account's job is not evidence about it.
                foreign = {
                    observation_job_key(observation.scheduler, job["scheduler_job_id"])[0]
                    for job in active
                    if accounts[job["run_id"]] != name
                }
                part = _snapshot(observation, mine)
                part["executions"] = [row for row in part["executions"] if row["job_id"] not in foreign]
                parts.append(part)
            result["accounts"] = {name: failed.get(name) for name in asked}
            reason = "; ".join("account {}: {}".format(name, text) for name, text in sorted(failed.items()))
            if not parts:
                if active or sessions is None:
                    raise RuntimeError(reason)
                # Only the bare job IDs' account was asked, and a caller with sessions has other runs to go on with.
                return result
            snap = {
                **parts[0],
                "observed_at": min(part["observed_at"] for part in parts),
                "executions": [row for part in parts for row in part["executions"]],
                "covered": [pair for part in parts for pair in part["covered"]],
            }
            if failed and locked:
                record_failure(reason)
        if active:
            _result(client.write("observe.apply", {"site": site_key, "holder": holder, "observation": snap}))
            result["jobs"] = _result(
                client.query("observe.jobs", {"site": site_key, "now": format_time(now), "unknown_poll_days": days})
            )["jobs"]
            result["stuck"] = [job for job in result["jobs"] if job["stuck"]]
        if bare_observation is not None and not bare_observation.complete:
            result.update(status="failed", reason=bare_observation.error or "incomplete bare observation")
            return result
        if bare and bare_observation is None and sessions is None:
            # Their account could not be asked, and another account's answer is not about them.
            result.update(status="failed", reason=reason)
            return result
        result.update(status="observed", observation=snap)
        if bare_observation is None:
            return result
        bare_snapshot = snap
        if several:
            # A question about the site is about one account, so it is not answered from the other's poll.
            bare_snapshot = result["observation"] = _snapshot(bare_observation, [])
        elif bare_observation is not observation:
            bare_snapshot = _snapshot(bare_observation, [])
        result["bare"] = {name: _bare_executions(bare_snapshot, name) for name in bare}
    except Exception as exc:
        if getattr(exc, "code", None) in HANDOVER_ERRORS:
            raise
        result.update(
            status="busy" if isinstance(exc, LedgerError) and exc.code == "reconcile_busy" else "failed",
            reason=str(exc),
        )
        if locked:
            record_failure(str(exc) or type(exc).__name__)
    finally:
        if locked and own_lease:
            try:
                _result(client.lease("observe.lock", {"site": site_key, "holder": holder, "action": "release"}))
            except Exception as exc:
                if getattr(exc, "code", None) in HANDOVER_ERRORS:
                    raise
                result["release_error"] = str(exc)
    return result


def observe_sites(client, config, sites, *, now, timeout, account=None):
    """Observe site names or bare SITE:JOBID identifiers concurrently; `account` asks about the bare IDs."""
    groups = {}
    for value in sites:
        site, sep, job = value.partition(":")
        if not site or (sep and not job):
            raise ValueError("site or bare job identifier is empty")
        group = groups.setdefault(site, {"requested": False, "bare": []})
        if sep:
            group["bare"].append(job)
        else:
            group["requested"] = True
    if not groups:
        return {}
    with ThreadPoolExecutor(max_workers=len(groups)) as pool:
        futures = {
            site: pool.submit(
                _run_site, client, config, site, item["requested"], item["bare"], now, timeout, account=account
            )
            for site, item in groups.items()
        }
        results = {site: future.result() for site, future in futures.items()}
    from rrun.notify import deliver

    failures = deliver(client, config)
    if failures:
        results[next(iter(results))].setdefault("notifications", []).extend(failures)
    return results
