# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read-only cleanup plans and resumable removal of reserved site targets."""

from contextlib import closing, contextmanager, nullcontext
from fnmatch import fnmatchcase
import sqlite3

import rrun.endpoint as endpoint
from rrun.client.transport import Unreachable
from rrun.codes import LedgerError
from rrun.commands import inspect, observe
from rrun.commands.admin import _result
from rrun.commands.reads import action_run
from rrun.common.checkpoints import checkpoint
from rrun.common.output import ToolError
from rrun.common.session import endpoint_modules, open_site_session
from rrun.common.sites import ABSENT
from rrun.sites.project import expand_run_handle
from rrun.store import open_ledger_database
from rrun.store.handover import check_conflict
from rrun.store.schema import format_time, parse_time


def _read(client, op, args):
    # Normal queries flush the spool. Planning must not dispatch unrelated writes.
    try:
        return _result(client.transport.send(client._request(op, args)))
    except Unreachable as exc:
        raise LedgerError("store_unreachable", exc.message) from exc


def _targets(rows):
    return [
        {"kind": row["target_kind"], "path": row["path"], "size": row["size"], "state": row["state"]} for row in rows
    ]


def _site_targets(session, site, driver, resolved, context, attested, discard_unsealed):
    run = resolved["run"]
    node = site.tables["capabilities"]["node_scratch"]
    if node is ABSENT:
        node = None
    else:
        node = session.request(
            "resolve_storage", {"root": "/", "scratch": {"node": node}, "resolver": None}, timeout=inspect.TIMEOUT
        )["scratch"]["node"]
    places = {place["name"]: place["absolute_path"] for place in resolved["storage_places"]}
    return session.request(
        "clean_inspect",
        {
            "root": run["run_root"],
            "store_id": context["store_id"],
            "project": resolved["project_key"],
            "run_directory": run["run_directory"],
            "run_id": run["run_id"],
            "driver": driver.name,
            "job_names": [job["job_name"] for job in resolved["jobs"]],
            "snapshot": context["snapshot"],
            "stage_tokens": context["stage_tokens"],
            "node_scratch": node,
            "shared_scratch": places.get(run["scratch_place"]),
            "attested": attested,
            **({"discard_unsealed": True} if discard_unsealed else {}),
            "recovery": {
                "commands": driver.commands,
                "user": run["account"],
                "since": run["registered_at"][:19],
                "job_ids": [
                    {"id": job["scheduler_job_id"], "array_spec": job["array_spec"]}
                    for job in resolved["jobs"]
                    if job["role"] != "seal" and job["scheduler_job_id"]
                ],
            },
        },
        timeout=120,
    )


@contextmanager
def _guard_removal(client):
    handover = getattr(client.transport, "handover", None)
    if handover is None:
        yield
        return
    ledger = client.ledger
    with handover.locked():
        check_conflict(ledger.path)
        with closing(open_ledger_database(ledger.path / "store.sqlite3", ledger.expected_store_id, mode="ro")) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("BEGIN")
            if handover.check(conn, client.client_id):
                raise LedgerError("maintenance", "the store is replaying restored writes")
        yield


def _resume(client, session, row, run, context, *, plan):
    saved = context["reservation"]
    if saved is None:
        raise LedgerError("clean_plan_changed", "cleaning run has no recorded reservation")
    states = {target["target_id"]: target["state"] for target in context["targets"]}
    if states.keys() != {target["target_id"] for target in saved["targets"]}:
        raise LedgerError("clean_plan_changed", "recorded targets differ from the reservation")
    with nullcontext() if plan else _guard_removal(client):
        removed = session.request(
            "clean_preflight" if plan else "clean_apply",
            {
                "run_id": run["run_id"],
                "root": run["run_root"],
                "store_id": context["store_id"],
                "targets": [{**target, "state": states[target["target_id"]]} for target in saved["targets"]],
            },
            timeout=120,
        )
    row["observed_at"] = format_time()
    if plan:
        return
    marked = _result(client.register("clean.verify", {"run_id": run["run_id"], "target_ids": removed["target_ids"]}))
    row["targets"] = _targets(marked["targets"])
    checkpoint("clean.removed")
    row["cleaned"] = _result(client.register("clean.finish", {"run_id": run["run_id"]}))["cleaned"]


def _eligible(client, row, evidence):
    found = _read(client, "clean.check", {**evidence, "actor": client.actor, "host_id": client.host_id})["blockers"]
    row["blockers"] = found + row["blockers"]


def _blocker(exc):
    return {"code": exc.code, "message": exc.message, "fix": exc.fix}


def _run(client, config, args, handle, row, *, scheduled=False):
    if scheduled:
        resolved = _read(client, "run.submission", {"handle": expand_run_handle(handle), "project_id": None})
    else:
        resolved = action_run(client, handle, operation="run.submission", query=_read, config=config)
    run = resolved["run"]
    run_id = run["run_id"]
    context = _read(client, "clean.context", {"run_id": run_id})
    state = context["site_data_state"]
    row.update(
        run_id=run_id,
        cleaned=state == "cleaned",
        targets=_targets(context["targets"]),
        age_days=round(
            max(0, (parse_time(format_time()) - parse_time(run["registered_at"])).total_seconds()) / 86400, 2
        ),
        suggest_clean_after_days=run["suggest_clean_after_days"],
    )
    evidence = {
        "run_id": run_id,
        "takeover": args.takeover,
        "attestation": args.attest_stopped,
        "attest_required": False,
        "observation": None,
        "scratch_issues": [],
    }
    if args.discard_unsealed is not None:
        if run["launch_state"] != "abandoned" or run["outputs_state"] != "open":
            raise LedgerError("clean_discard_unsealed_unavailable", "run must be abandoned with no seal history")
        evidence["discard_unsealed"] = args.discard_unsealed
        if state in ("cleaning", "cleaned"):
            _eligible(client, row, evidence)
            row["blockers"] = [b for b in row["blockers"] if b["code"] == "clean_discard_unsealed_unavailable"]
            if row["blockers"]:
                return
    if state == "cleaned":
        if args.attest_stopped and run["site_key"]:
            site, _ = inspect._site(config, run["site_key"])
            if not site.tables["capabilities"]["attest_writers_stopped"]:
                row["blockers"].append(
                    _blocker(LedgerError("clean_attestation_unavailable", "site forbids attestation"))
                )
        return
    if not run["site_key"] or not run["run_root"] or not run["run_directory"]:
        _eligible(client, row, evidence)
        if state == "present":
            row["blockers"].append(_blocker(LedgerError("clean_target_unsafe", "run has no frozen site paths")))
        return
    try:
        site, driver = inspect._site(config, run["site_key"])
        required = site.tables["capabilities"]["attest_writers_stopped"]
        evidence["attest_required"] = required
        with open_site_session(
            site,
            config,
            package=endpoint.__name__,
            modules=endpoint_modules(endpoint),
            ops=list(dict.fromkeys((*driver.endpoint_modules, "cleanup"))),
            error_classes={"clean_target_unsafe": "refused", "clean_discard_unsealed_unavailable": "refused"},
        ) as session:
            row["observed_at"] = format_time()
            patterns = resolved["submission"]["hostnames"]
            host_matches = any(fnmatchcase(session.hello["host"], pattern) for pattern in patterns)
            if session.hello["user"] != run["account"] or not (
                host_matches if patterns else session.hello["host"] == run["host_seen"]
            ):
                raise LedgerError("action_site_mismatch", "site account or host differs from the recorded run identity")
            if state == "cleaning":
                if args.attest_stopped and not required:
                    raise LedgerError("clean_attestation_unavailable", "site forbids attestation")
                _resume(client, session, row, run, context, plan=args.plan)
                return
            if not required:
                observation = inspect._poll(driver, site, session, resolved)
                snapshot = observe._snapshot(observation, [])
                snapshot["site"] = site.key
                snapshot["job_ids"] = sorted([j["job_name"], j["scheduler_job_id"]] for j in resolved["jobs"])
                evidence["observation"] = snapshot
                row["observed_at"] = snapshot["observed_at"]
            found = _site_targets(
                session, site, driver, resolved, context, required and bool(args.attest_stopped), args.discard_unsealed
            )
            row["targets"] = [
                {"kind": t["kind"], "path": t["path"], "size": t["size"], "state": "planned"} for t in found["targets"]
            ]
            evidence["scratch_issues"] = found["scratch_issues"]
            if args.plan or state != "present":
                _eligible(client, row, evidence)
                return
            if scheduled:
                _eligible(client, row, evidence)
                if row["blockers"]:
                    return
            try:
                begun = _result(client.register("clean.begin", {**evidence, "targets": found["targets"]}))
            except LedgerError as exc:
                if exc.code != "clean_refused":
                    raise
                row["blockers"] = exc.details["blockers"]
                return
            row["targets"] = _targets(begun["targets"])
            state = "cleaning"
            checkpoint("clean.cleaning")
            _resume(client, session, row, run, {**context, **begun}, plan=False)
    except (LedgerError, ToolError) as exc:
        row["blockers"].append(_blocker(exc))
        if state != "cleaning":
            _eligible(client, row, evidence)


def _render(result):
    lines = []
    for row in result["runs"]:
        status = "cleaned" if row["cleaned"] else "blocked" if row["blockers"] else "eligible"
        lines.append(f"{row['run_id']}  {status}")
        if row["age_days"] is not None:
            advice = row["suggest_clean_after_days"]
            age = f"  Age {row['age_days']:g} days"
            lines.append(age if advice is None else f"{age} (suggested cleanup at {advice} days)")
        for target in row["targets"]:
            size = f"{target['size']} B" if target["size"] is not None else "size unavailable"
            lines.append(f"  {target['kind']}  {target['path']}  {size}  {target['state']}")
        for issue in row["blockers"]:
            lines.append(f"  {issue['code']}  {issue['message']}")
            if issue["fix"]:
                lines.append(f"    {issue['fix']}")
    return "\n".join(lines)


def clean(args):
    for reason in (args.takeover, args.attest_stopped):
        if reason is not None and not reason.strip():
            raise ToolError("usage", "takeover and attestation must be nonempty text", exit_class="usage")
    if args.discard_unsealed is not None and not args.discard_unsealed.strip():
        raise ToolError("usage", "discard reason must be nonempty text", exit_class="usage")
    config, client = inspect._context(args)
    rows = []
    for handle in args.runs:
        row = {
            "run_id": handle,
            "targets": [],
            "blockers": [],
            "cleaned": False,
            "observed_at": None,
            "age_days": None,
            "suggest_clean_after_days": None,
        }
        try:
            _run(client, config, args, handle, row)
        except (LedgerError, ToolError) as exc:
            row["blockers"].append(_blocker(exc))
        rows.append(row)
    result = {"runs": rows, "observed_at": max((r["observed_at"] for r in rows if r["observed_at"]), default=None)}
    if not args.plan and any(row["blockers"] for row in rows):
        raise LedgerError("clean_refused", "cleanup blocked for one or more runs", result=result)
    return result


def add_commands(commands, options):
    parser = commands.add_parser("clean", help="Plan or clean a run's site data", epilog="rrun clean ./hello --plan")
    options(parser)
    parser.add_argument("runs", metavar="RUN", nargs="+")
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--attest-stopped", metavar="TEXT")
    parser.add_argument(
        "--discard-unsealed", metavar="REASON", help="Discard outputs of an abandoned, never-sealed run"
    )
    parser.add_argument("--takeover", metavar="REASON")
    parser.set_defaults(handler=clean, renderer=_render)
