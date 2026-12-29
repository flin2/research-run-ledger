# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read-only cleanup plans and resumable removal of reserved site targets."""

from contextlib import ExitStack, closing, contextmanager, nullcontext
import sqlite3

import rrun.endpoint as endpoint
from rrun.client.transport import Unreachable
from rrun.codes import LedgerError
from rrun.commands import inspect, observe
from rrun.commands.admin import _result
from rrun.commands.reads import action_run
from rrun.common.checkpoints import checkpoint
from rrun.common.output import ToolError
from rrun.common.session import endpoint_modules, host_matches, open_site_session
from rrun.common.sites import claim_arguments
from rrun.sites.project import expand_run_handle
from rrun.sites.tables import load_site_file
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


@contextmanager
def _account_sessions(config, site, session, ops):
    """Yield a function that gives the view and session of one of the site's accounts, opening each once.

    `session` is the one open already, for the account of `site`.
    """
    opened = {site.site["user"]: (site, session)}
    with ExitStack() as stack:

        def of(account):
            if account not in opened:
                view = load_site_file(site.key, config=config, account=account)
                found = stack.enter_context(_open(view, config, ops))
                if found.hello["user"] != account:
                    raise LedgerError("action_site_mismatch", "its alias logs in as " + found.hello["user"])
                opened[account] = view, found
            return opened[account]

        yield of


def _open(site, config, ops):
    return open_site_session(
        site,
        config,
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=ops,
        error_classes={"clean_target_unsafe": "refused", "clean_discard_unsealed_unavailable": "refused"},
    )


def _snapshot_owner(site, session, run, store_id, path):
    """Name the account that placed a snapshot, when that is not this session's; None otherwise."""
    owner = session.request(
        "clean_owner",
        {
            "root": run["run_root"],
            "store_id": store_id,
            "run_id": run["run_id"],
            "path": path,
            **claim_arguments(site),
        },
        timeout=120,
    )["owner"]
    return None if owner == session.hello["user"] else owner


def _site_targets(site, session, driver, resolved, context, attested, discard_unsealed, quiet_abandoned):
    run = resolved["run"]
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
            **claim_arguments(site),
            "shared_scratch": places.get(run["scratch_place"]),
            "attested": attested,
            **({"discard_unsealed": True} if discard_unsealed else {}),
            "recovery": {
                "commands": driver.commands,
                "user": run["account"],
                "since": run["registered_at"][:19],
                "host": run["host_seen"],
                "job_ids": [
                    {"id": job["scheduler_job_id"], "array_spec": job["array_spec"]}
                    for job in resolved["jobs"]
                    if job["role"] != "seal" and job["scheduler_job_id"]
                ],
                # An abandoned run of which no job can run: its own records answer for what the ledger never learned.
                **({"abandoned": True} if quiet_abandoned else {}),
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


def _resume(client, site, session, sessions, row, run, context, *, plan):
    saved = context["reservation"]
    if saved is None:
        raise LedgerError("clean_plan_changed", "cleaning run has no recorded reservation")
    states = {target["target_id"]: target["state"] for target in context["targets"]}
    if states.keys() != {target["target_id"] for target in saved["targets"]}:
        raise LedgerError("clean_plan_changed", "recorded targets differ from the reservation")
    targets = [{**target, "state": states[target["target_id"]]} for target in saved["targets"]]

    def remove(view, opened, chosen):
        return opened.request(
            "clean_preflight" if plan else "clean_apply",
            {
                "run_id": run["run_id"],
                "root": run["run_root"],
                "store_id": context["store_id"],
                **claim_arguments(view),
                "targets": chosen,
            },
            timeout=120,
        )["target_ids"]

    with nullcontext() if plan else _guard_removal(client):
        removed = []
        snapshot = saved.get("snapshot")
        owner = None if snapshot is None else _snapshot_owner(site, session, run, context["store_id"], snapshot)
        if owner is not None:
            # Its files are read-only and that account's own. Nothing of this removal needs the run's state folder.
            placed = [target for target in targets if (target["kind"], target["path"]) == ("snapshot", snapshot)]
            targets = [target for target in targets if target not in placed]
            removed += remove(*sessions(owner), placed)
        removed += remove(site, session, targets)
    row["observed_at"] = format_time()
    if plan:
        return
    marked = _result(client.register("clean.verify", {"run_id": run["run_id"], "target_ids": sorted(removed)}))
    row["targets"] = _targets(marked["targets"])
    checkpoint("clean.removed")
    row["cleaned"] = _result(client.register("clean.finish", {"run_id": run["run_id"]}))["cleaned"]


def _recorded_identity(session, run, patterns):
    """Whether the session has the account and a host that the run recorded at submission."""
    host = session.hello["host"]
    return session.hello["user"] == run["account"] and (
        host_matches(host, patterns) if patterns else host == run["host_seen"]
    )


def _check_abandoned(site, session, driver, reader, store_id, *, plan, seal_jobs=False):
    """Report as ``reason`` why a job of an abandoned run may still start or run, None once none can.

    The session is one to the run's site, under the account that submitted it. ``seal_jobs`` counts those too, which
    matters for the run's own folder and not for a checkpoint that it reads.
    """
    if not _recorded_identity(session, reader, reader["hostnames"]):
        return {"reason": "this session does not have its recorded account and host"}
    # A direct job's unit is known only to the host that started it.
    if driver.name == "direct" and session.hello["host"] != reader["host_seen"]:
        return {"reason": "its jobs run on host " + reader["host_seen"]}
    return session.request(
        "reader_inspect",
        {
            "root": reader["run_root"],
            "store_id": store_id,
            "run_id": reader["run_id"],
            "run_directory": reader["run_directory"],
            **claim_arguments(site),
            "driver": driver.name,
            "commands": driver.commands,
            "user": reader["account"],
            "jobs": reader["jobs"],
            "plan": plan,
            "seal_jobs": seal_jobs,
        },
        timeout=120,
    )


def _keep_snapshot(site, session, sessions, row, run, context, targets):
    """Leave a snapshot that another account placed and that cannot be reached; say which folder stays and why.

    This is decided before anything is reserved, and the snapshot stays recorded as present.
    """
    path = context["snapshot"]
    placed = next((t for t in targets if (t["kind"], t["path"]) == ("snapshot", path)), None)
    if placed is None or placed["identity"] is None:
        return False
    owner = _snapshot_owner(site, session, run, context["store_id"], path)
    if owner is None:
        return False
    try:
        sessions(owner)
    except (LedgerError, ToolError) as exc:
        targets.remove(placed)
        row["kept"] = {"path": path, "reason": "account {} placed it: {}".format(owner, exc.message)}
        return True
    return False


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
        site, driver = inspect._site(config, run["site_key"], run["account"])
        required = site.tables["capabilities"]["attest_writers_stopped"]
        evidence["attest_required"] = required
        ops = list(dict.fromkeys((*driver.endpoint_modules, "cleanup", "readers")))
        with _open(site, config, ops) as session, _account_sessions(config, site, session, ops) as sessions:
            row["observed_at"] = format_time()
            if not _recorded_identity(session, run, resolved["submission"]["hostnames"]):
                raise LedgerError("action_site_mismatch", "site account or host differs from the recorded run identity")
            if state == "cleaning":
                if args.attest_stopped and not required:
                    raise LedgerError("clean_attestation_unavailable", "site forbids attestation")
                _resume(client, site, session, sessions, row, run, context, plan=args.plan)
                return
            # Abandoned readers of the checkpoint and an abandoned run itself, before anything is reserved.
            quiet = False
            if readers := [*context.get("readers", []), *([context["own"]] if context.get("own") else [])]:
                held = {}
                for reader in readers:
                    try:
                        # A run of another account is checked in that account's session, which alone reads its state.
                        of_reader = site, session
                        if site.accounts and reader["account"]:
                            of_reader = sessions(reader["account"])
                        own = reader["run_id"] == run_id
                        reason = _check_abandoned(
                            *of_reader, driver, reader, context["store_id"], plan=args.plan, seal_jobs=own
                        )["reason"]
                    except (LedgerError, ToolError) as exc:
                        reason = "its account cannot be reached: " + exc.message
                    if reason is not None:
                        held[reader["run_id"]] = reason
                released = [reader["run_id"] for reader in readers if reader["run_id"] not in held]
                evidence["readers"] = {"released": released, "held": held}
                quiet = run_id in released
            if not required:
                observation = inspect._poll(driver, site, session, resolved)
                snapshot = observe._snapshot(observation, [])
                snapshot["site"] = site.key
                snapshot["job_ids"] = sorted([j["job_name"], j["scheduler_job_id"]] for j in resolved["jobs"])
                evidence["observation"] = snapshot
                row["observed_at"] = snapshot["observed_at"]
            attested = required and bool(args.attest_stopped)
            found = _site_targets(site, session, driver, resolved, context, attested, args.discard_unsealed, quiet)
            keep = _keep_snapshot(site, session, sessions, row, run, context, found["targets"])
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
                reservation = {**evidence, "targets": found["targets"], **({"keep_snapshot": True} if keep else {})}
                begun = _result(client.register("clean.begin", reservation))
            except LedgerError as exc:
                if exc.code != "clean_refused":
                    raise
                row["blockers"] = exc.details["blockers"]
                return
            row["targets"] = _targets(begun["targets"])
            state = "cleaning"
            checkpoint("clean.cleaning")
            _resume(client, site, session, sessions, row, run, {**context, **begun}, plan=False)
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
        if "kept" in row:
            lines.append(f"  snapshot  {row['kept']['path']}  stays ({row['kept']['reason']})")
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
    parser.add_argument("runs", metavar="RUN", nargs="+", help="runs to clean")
    parser.add_argument("--plan", action="store_true", help="show targets and blockers; remove nothing")
    parser.add_argument("--attest-stopped", metavar="TEXT", help="your statement that the jobs have stopped")
    parser.add_argument("--discard-unsealed", metavar="REASON", help="discard outputs of an abandoned, unsealed run")
    parser.add_argument("--takeover", metavar="REASON", help="act on another session's run and own it")
    parser.set_defaults(handler=clean, renderer=_render)
