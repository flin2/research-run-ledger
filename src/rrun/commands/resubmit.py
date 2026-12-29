# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Resubmit failed tasks without submitting a retry twice."""

import argparse
import hashlib
import importlib
import os

import rrun.endpoint as endpoint
from rrun.codes import LedgerError
from rrun.commands import admin, submit
from rrun.commands.reads import action_run
from rrun.common.checkpoints import checkpoint
from rrun.common.output import render_result, stamp_observed
from rrun.common.session import endpoint_modules, host_matches, open_site_session
from rrun.common.sites import ABSENT
from rrun.drivers.base import load_driver
from rrun.endpoint.submit import NOT_FOUND
from rrun.launcher.headers import header, seal_header
from rrun.model.spec import resources
from rrun.sites.config import load_ledger_config
from rrun.sites.tables import load_site_file


def add_commands(commands, options):
    parser = commands.add_parser(
        "resubmit", help="Retry failed run tasks", epilog="rrun resubmit ./hello --failed --cpus 2"
    )
    options(parser)
    parser.add_argument("run", help="the run whose failed tasks to retry")
    parser.add_argument("--failed", action="store_true", required=True, help="retry the failed tasks; required")
    parser.add_argument("--cpus", metavar="N", type=int, help="CPUs of each task of the retries")
    parser.add_argument("--memory", metavar="SIZE", help="memory of the retries, such as 8G")
    parser.add_argument("--walltime", metavar="TIME", help="time limit of the retries, such as 02:00:00")
    parser.add_argument(
        "--resource", metavar="KEY=VALUE", action="append", help="a retry resource, such as gpus=1; repeatable"
    )
    parser.add_argument("--takeover", metavar="REASON", help="act on another session's run and own it")
    parser.set_defaults(handler=execute, renderer=render_result)


def _overrides(args):
    source = argparse.Namespace(**vars(args))
    unused = ("site", "kind", "label", "entrypoint", "expect", "scratch", "cache", "min_free", "resume_from", "account")
    for name in (*unused, "with_paths", "replaces", "pins"):
        setattr(source, name, None)
    return resources(submit._overrides(source)["resources"], "resources")


def _render(run, batch, driver, python, *, resources_known=True):
    """Render scheduler jobs with planned launcher names and retry scheduler names."""
    renderer = getattr(importlib.import_module(driver.__class__.__module__), "render_submit")
    directory = run["run_directory"]
    run_id = run["run_id"]
    jobs = batch["jobs"]
    retries = [job for job in jobs if job["retry_of"] is not None]
    arrays = {job["name"]: job["array"] is not None for job in jobs}
    intents, scripts = [], {}
    for job in jobs:
        name = job["name"]
        after = {} if job["retry_of"] is not None else {item["name"]: "any" for item in retries}
        numeric = {"cpus", "memory", "walltime", "nodes", "tasks", "gpus"}
        requested = {k: int(v) if k in numeric else v for k, v in job["resources"].items()}
        plan = {
            "name": name,
            "role": "retry" if job["retry_of"] else "seal",
            "resources": requested,
            "after": after,
            "dependency_arrays": {n: arrays[n] for n in after},
        }
        if job["array"] is not None:
            plan["array"] = job["array"]
        path = os.path.join(directory, "state", f"resubmit.{batch['number']}.{name}.sh")
        rendered = renderer(plan, run_id=run_id, run_dir=directory, script=path)
        make = header if job["retry_of"] is not None else seal_header
        options = {}
        if job["retry_of"] is not None and resources_known:
            # The launch file has the first submission's values.
            own = [f"rrun_{key}={requested[key]}" for key in ("cpus", "walltime") if key in requested]
            options["options"] = [part for value in own for part in ("-X", value)]
        scripts[name] = make(
            driver.name,
            python=python,
            run_dir=directory,
            job_name=job["retry_of"] or name,
            directives=rendered["directives"],
            **options,
        )
        direct_id = (
            "direct-" + hashlib.sha256((run_id + ":" + name).encode()).hexdigest()[:12]
            if driver.name == "direct"
            else None
        )
        intents.append(
            {
                "name": name,
                "argv": rendered["argv"],
                "after": after,
                "array": arrays[name],
                "user": run["account"],
                "since": run["registered_at"][:19],
                "direct_job_id": direct_id,
                "allocation": requested,
            }
        )
    return {"run_id": run_id, "token": run["intent_token_id"], "driver": driver.name, "jobs": intents}, scripts


def execute(args):
    """Register, submit, and record one recoverable retry batch."""
    config = load_ledger_config()
    client = admin.build_client(args, config)
    resolved = action_run(client, args.run, operation="run.submission", config=config)
    run = resolved["run"]
    # These refusals precede the renderer probe, which needs a staged directory and site.
    if run["launch_state"] == "abandoned":
        raise LedgerError("resubmit_abandoned", "an abandoned run cannot be retried")
    if run["launch_state"] != "submitted":
        raise LedgerError("resubmit_launch", "run is not submitted")
    if run["site_data_state"] in ("cleaning", "cleaned"):
        raise LedgerError("resubmit_cleaned", "site data is being cleaned or has been cleaned")
    site = load_site_file(run["site_key"], config=config, account=run["account"])
    driver = load_driver(site.tables["scheduler"]["driver"])(site.key, capabilities=site.tables["capabilities"])
    payload = [j for j in resolved["jobs"] if j["role"] == "payload"]
    inline = len(payload) == 1 and payload[0]["array_spec"] is None
    seal_resources = resources({k: v for k, v in site.tables["seal"]["job"].items() if v is not ABSENT}, "seal.job")
    overrides = _overrides(args)
    # Validate renderer constraints before freezing resources in a durable batch.
    probe = []
    for index, job in enumerate(payload):
        base = {item["canonical_key"]: item["requested_value"] for item in job["resources"]}
        probe.append(
            {
                "name": "rt-probe-" + str(index),
                "retry_of": job["job_name"],
                "array": job["array_spec"],
                "resources": {**base, **overrides},
            }
        )
    if not inline and driver.name != "direct":
        probe.append({"name": "rs-probe", "retry_of": None, "array": None, "resources": seal_resources})
    _render(run, {"number": 1, "jobs": probe}, driver, "/usr/bin/python3")
    with open_site_session(
        site,
        config,
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=sorted(set(driver.endpoint_modules) | {"submit"}),
        error_classes={
            "submit_intent_conflict": "refused",
            "interpreter_unavailable": "refused",
            "resubmit_abandoned": "refused",
        },
    ) as session:
        if session.hello["user"] != run["account"] or not host_matches(
            session.hello["host"], resolved["submission"]["hostnames"]
        ):
            raise LedgerError("submit_identity_changed", "site account or hostname differs from the frozen run")
        submit.check_direct_host(driver, run, session)
        launch = session.request("read_launch", {"run_id": run["run_id"], "run_dir": run["run_directory"]})
        if not launch["exists"] or launch["launch"]["driver"] != driver.name:
            raise LedgerError("submit_driver_changed", "current driver differs from the frozen launch")
        if launch["launch"]["inline_seal"] != inline:
            raise LedgerError("submit_intent_conflict", "stored job shape differs from the frozen launch")
        python = session.request("resolve_program", {"python": site.ssh["python"]})["python"]
        # Registering reopens the run, so everything that can refuse the retry comes before it.
        batch = admin._result(
            client.write(
                "resubmit.register",
                {
                    "run_id": run["run_id"],
                    "overrides": overrides,
                    "seal_resources": seal_resources,
                    "make_seal": not inline and driver.name != "direct",
                    "takeover": args.takeover,
                },
            )
        )
        # A run of 0.2.0 has a launcher that would ignore the values, and maybe a batch frozen without them.
        intent, scripts = _render(run, batch, driver, python, resources_known=launch["launch"]["schema"] != 1)
        retry = {
            "run_dir": run["run_directory"],
            "number": batch["number"],
            "intent": intent,
            "scripts": scripts,
            "commands": driver.commands,
        }
        if driver.name == "slurm" and not driver.accounting_enabled:
            retry["accounting"] = False
        reply = session.request("submit_retry", retry)
        unknown, rejected = reply["status"] == "unknown", reply["status"] == "rejected"
        if reply["status"] == "submitted":
            checkpoint("resubmit.submitted")
        receipts = submit._receipts(run["run_id"], driver, intent, reply)
        record = {"run_id": run["run_id"], "number": batch["number"], "jobs": receipts}
        if unknown or rejected:
            record["rejection" if rejected else "unknown"] = {"job": reply["job"], "reason": reply["reason"]}
        # Without an answer from the scheduler the retry stays pending; one that it does not know may be abandoned.
        if not unknown or reply["reason"] == NOT_FOUND:
            recorded = admin._result(client.write("resubmit.record", record))
        if unknown:
            raise LedgerError(
                "resubmit_unknown",
                "scheduler acceptance cannot be established",
                result=stamp_observed({"run_id": run["run_id"], **record["unknown"]}),
            )
        if rejected:
            raise LedgerError(
                "resubmit_rejected",
                reply["reason"],
                result=stamp_observed({"run_id": run["run_id"], **record["rejection"]}),
            )
    by_name = {j["name"]: j for j in receipts}
    result = [
        {
            "name": j["name"],
            "retry_of": j["retry_of"],
            "indices": None if j["array"] is None else [int(i) for i in j["array"].split(",")],
            "id": by_name[j["name"]]["id"],
            "allocation": by_name[j["name"]]["allocation"],
        }
        for j in batch["jobs"]
        if j["retry_of"] is not None
    ]
    seal = next((by_name[j["name"]] for j in batch["jobs"] if j["retry_of"] is None), None)
    return {
        "run_id": run["run_id"],
        "resubmit_number": batch["number"],
        "retry_jobs": result,
        "seal_job": seal,
        "observed_at": recorded["observed_at"],
    }
