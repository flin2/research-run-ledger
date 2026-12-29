# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store-side cleanup eligibility checks."""

import json
import os
import re

from rrun.codes import LedgerError, lookup
from rrun.endpoint.launcher import is_attempt_scratch
from rrun.model.parsers.slurm import expand_array_spec
from rrun.store.handlers import headline
from rrun.store.handlers.ownership import require_owner
from rrun.store.offdisk import qualifying_copies
from rrun.store.queries import observation_job_key
from rrun.store.schema import format_time, parse_time

_TERMINAL = frozenset(("succeeded", "failed", "cancelled"))


def _run(db, run_id):
    run = db.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    if run is None:
        raise LedgerError("dependency_missing", "run is not registered", run_id=run_id)
    return run


def blocker(code, message):
    return {"code": code, "message": message, "fix": lookup(code).fix}


def _stopped(db, run, observation, now):
    if not isinstance(observation, dict) or observation.get("complete") is not True:
        return False
    if observation.get("site") != run["site_key"]:
        return False
    if not 0 <= (parse_time(now) - parse_time(observation.get("observed_at"))).total_seconds() <= 120:
        return False
    jobs = db.execute("SELECT * FROM jobs WHERE run_id = ? ORDER BY job_name", (run["run_id"],)).fetchall()
    job_ids = [[job["job_name"], job["scheduler_job_id"]] for job in jobs]
    if not jobs or job_ids != observation.get("job_ids"):
        return False
    scheduler = observation["scheduler"]
    for job in jobs:
        if job["outcome"] not in _TERMINAL:
            return False
        tasks = db.execute(
            "SELECT task_index, outcome FROM tasks WHERE run_id = ? AND job_name = ?",
            (run["run_id"], job["job_name"]),
        ).fetchall()
        if any(task["outcome"] not in _TERMINAL for task in tasks):
            return False
        if not job["scheduler_job_id"]:
            if job["outcome"] == "cancelled" and job["evidence_note"]:
                continue
            return False
        if job["array_spec"] and set(expand_array_spec(job["array_spec"])) - {task["task_index"] for task in tasks}:
            return False
        parent, index = observation_job_key(scheduler, job["scheduler_job_id"])
        if any(
            entry["job_id"] == parent
            and (entry["index"] is None or index is None or entry["index"] == index)
            and entry["state"] not in _TERMINAL
            for entry in observation["executions"]
        ):
            return False
    return True


def _stored_terminal(db, run_id):
    """Return whether every job and task of the run is terminal by stored facts."""
    jobs = db.execute("SELECT outcome FROM jobs WHERE run_id = ?", (run_id,)).fetchall()
    tasks = db.execute("SELECT outcome FROM tasks WHERE run_id = ?", (run_id,)).fetchall()
    return bool(jobs) and all(row["outcome"] in _TERMINAL for row in [*jobs, *tasks])


def _readers(db, run_id):
    """Return the runs that the stored facts do not release from this run's checkpoint."""
    return db.execute(
        "SELECT r.* FROM checkpoint_deps d JOIN runs r ON r.run_id = d.run_id WHERE d.checkpoint_run_id = ? "
        # Cleaning an abandoned run needed evidence that its writers had stopped.
        "AND NOT (r.launch_state = 'abandoned' AND r.site_data_state = 'cleaned') AND "
        "(NOT EXISTS (SELECT 1 FROM jobs j WHERE j.run_id = r.run_id) OR "
        "EXISTS (SELECT 1 FROM jobs j WHERE j.run_id = r.run_id AND "
        "(j.outcome IS NULL OR j.outcome NOT IN ('succeeded','failed','cancelled'))) OR "
        "EXISTS (SELECT 1 FROM tasks t WHERE t.run_id = r.run_id AND "
        "(t.outcome IS NULL OR t.outcome NOT IN ('succeeded','failed','cancelled')))) ORDER BY r.run_id",
        (run_id,),
    ).fetchall()


def _reader_evidence(value):
    """Return what the site showed of abandoned readers: those that no job can read for, and why others still hold."""
    if value is None:
        return set(), {}
    if (
        not isinstance(value, dict)
        or set(value) != {"released", "held"}
        or not isinstance(value["released"], list)
        or not isinstance(value["held"], dict)
        or any(not isinstance(item, str) or not item for item in [*value["released"], *value["held"].values()])
    ):
        raise ValueError("invalid checkpoint reader evidence")
    return set(value["released"]), value["held"]


def _reader(db, run):
    """Describe an abandoned reader for the check at the site."""
    return {
        **{
            name: run[name] for name in ("run_id", "account", "host_seen", "run_root", "run_directory", "registered_at")
        },
        "hostnames": [
            row[0]
            for row in db.execute(
                "SELECT pattern FROM run_hostnames WHERE run_id = ? ORDER BY ordinal", (run["run_id"],)
            )
        ],
        "jobs": [
            dict(row)
            for row in db.execute(
                "SELECT job_name AS name, role, scheduler_job_id, array_spec FROM jobs WHERE run_id = ? "
                "ORDER BY ordinal",
                (run["run_id"],),
            )
        ],
    }


def blockers(
    db,
    run_id,
    *,
    actor_id,
    takeover,
    attest_required,
    attestation,
    observation,
    scratch_issues,
    now,
    discard_unsealed=None,
    config=None,
    readers=None,
):
    """Evaluate eligibility using stored facts and a complete, recent site observation."""
    run = _run(db, run_id)
    found = []

    def add(code, message):
        found.append(blocker(code, message))

    for value in (takeover, attestation):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ValueError("takeover and attestation must be nonempty text")
    if discard_unsealed is not None and (not isinstance(discard_unsealed, str) or not discard_unsealed.strip()):
        raise ValueError("discard reason must be nonempty text")
    if attestation and not attest_required:
        add("clean_attestation_unavailable", "this site does not require an attestation")
    released, reasons = _reader_evidence(readers)
    # The site's check of an abandoned run counts for more than what the ledger last saw, or never learned, of its jobs.
    abandoned = run["launch_state"] == "abandoned"
    held = reasons.get(run_id) if abandoned else None
    quiet = abandoned and run_id in released
    # An attestation covers what the scheduler cannot show; it never overrides a job that is still active.
    if held is not None:
        stopped = False
        add("clean_writers_active", "a job of this abandoned run may still start or run: " + held)
    else:
        if attest_required:
            stopped = bool(attestation) and (quiet or _stored_terminal(db, run_id))
        else:
            stopped = quiet or _stopped(db, run, observation, now)
        if not stopped:
            add("clean_writers_active", "writer-stopped evidence is incomplete")
    for issue in scratch_issues:
        if not (
            attest_required and stopped and issue.split(": ", 1)[-1] == "scheduler cannot confirm scratch recovery"
        ):
            add("clean_writers_active", issue)
    discardable = (
        run["launch_state"] == "abandoned"
        and run["outputs_state"] == "open"
        and not db.execute("SELECT 1 FROM seals WHERE run_id = ? LIMIT 1", (run_id,)).fetchone()
    )
    if discard_unsealed and not discardable:
        add("clean_discard_unsealed_unavailable", "run must be abandoned with no seal history")
    if run["outputs_state"] != "sealed":
        if not (discard_unsealed and discardable):
            add("clean_outputs_open", "outputs are still open")
            if discardable:
                found[-1]["fix"] = "run rrun reconcile to record a seal the site has, or pass --discard-unsealed REASON"
    else:
        retrieved = run["retrieval_state"] in ("complete", "not_needed")
        if run["retrieval_state"] == "partial":
            retrieved = (
                db.execute(
                    "SELECT 1 FROM retrievals WHERE run_id = ? AND seal_number = ? AND kind = 'partial' "
                    "AND rest_disposition = 'not_needed' LIMIT 1",
                    (run_id, run["current_seal_number"]),
                ).fetchone()
                is not None
            )
        if not retrieved:
            add("clean_not_retrieved", "current seal has not been retrieved or marked not needed")
        if config is None:
            from rrun.store import StoreConfig

            config = StoreConfig()
        copies = qualifying_copies(db, config, run["current_seal_digest"], backup_only=config.in_project)
        if not copies:
            if config.in_project:
                add("clean_manifest_on_store", "current sealed manifest has no verified off-disk backup copy")
                found[-1]["fix"] = "run rrun backup create with an off-disk backup target configured"
            else:
                add("clean_manifest_on_store", "current sealed manifest has no copy off the home disk")
    holds = []
    for reader in _readers(db, run_id):
        name = reader["run_id"]
        if reader["launch_state"] != "abandoned":
            holds.append(name)
        elif name not in released:
            holds.append(f"{name} (abandoned: {reasons[name]})" if name in reasons else name)
    if holds:
        add("clean_checkpoint_held", "checkpoint is held by: " + ", ".join(holds))
    if db.execute("SELECT 1 FROM pins WHERE run_id = ?", (run_id,)).fetchone():
        add("clean_pinned", "run is pinned")
    if run["site_data_state"] != "present":
        add("clean_site_data_unavailable", "site data is " + run["site_data_state"])
    owner = db.execute(
        "SELECT COALESCE((SELECT actor_id FROM takeovers WHERE run_id = ? "
        "ORDER BY takeover_id DESC LIMIT 1), ?) AS owner",
        (run_id, run["submitted_by"]),
    ).fetchone()[0]
    if owner != actor_id and not (isinstance(takeover, str) and takeover.strip()):
        add("takeover_required", "run is owned by another actor")
    return found


# An abandoned run without a recorded folder never gets one: no job of it can start, and it has nothing to clean.
_NEEDS_SNAPSHOTS = "site_data_state <> 'cleaned' AND NOT (launch_state = 'abandoned' AND site_data_state = 'absent')"


def _placement_key(run):
    return (run["project_id"], run["snapshot_digest"], run["site_key"], run["run_root"])


def _snapshot(db, run):
    row = db.execute(
        "SELECT s.directory_name FROM snapshots s JOIN snapshot_placements p USING (project_id, manifest_digest) "
        "WHERE p.project_id = ? AND p.manifest_digest = ? AND p.site_key = ? AND p.run_root = ? "
        "AND p.state = 'present'",
        _placement_key(run),
    ).fetchone()
    if (
        row
        and not db.execute(
            "SELECT 1 FROM runs WHERE project_id = ? AND snapshot_digest = ? AND site_key = ? AND run_root = ? "
            "AND run_id <> ? AND " + _NEEDS_SNAPSHOTS + " LIMIT 1",
            (*_placement_key(run), run["run_id"]),
        ).fetchone()
    ):
        return os.path.join(run["run_root"], run["run_id"].split("/")[0], "snapshots", row["directory_name"])
    return None


def _stage_tokens(db, run):
    return [
        row[0]
        for row in db.execute(
            "SELECT intent_token_id FROM runs WHERE project_id = ? AND site_key = ? "
            "AND (run_root = ? OR run_root IS NULL) AND intent_token_id IS NOT NULL AND " + _NEEDS_SNAPSHOTS,
            (run["project_id"], run["site_key"], run["run_root"]),
        )
    ]


def _target_rows(db, run_id):
    return [
        dict(row) for row in db.execute("SELECT * FROM clean_targets WHERE run_id = ? ORDER BY target_id", (run_id,))
    ]


def context(ctx, args):
    """Read frozen cleanup targets or the information needed to discover them."""
    if set(args) != {"run_id"}:
        raise ValueError("clean.context requires run_id")
    db = ctx.connection
    with db:
        db.execute("BEGIN")
        run = _run(db, args["run_id"])
        targets = _target_rows(db, run["run_id"])
        row = db.execute(
            "SELECT detail_json FROM events WHERE run_id = ? AND kind = 'clean.cleaning' ORDER BY cursor DESC LIMIT 1",
            (run["run_id"],),
        ).fetchone()
        return {
            "site_data_state": run["site_data_state"],
            "store_id": ctx.store_id,
            "snapshot": _snapshot(db, run),
            "stage_tokens": _stage_tokens(db, run),
            "targets": targets,
            "reservation": json.loads(row[0]) if row else None,
            "readers": [_reader(db, r) for r in _readers(db, run["run_id"]) if r["launch_state"] == "abandoned"],
            # An abandoned run is described like such a reader, for the same check before its own data goes.
            "own": _reader(db, run) if run["launch_state"] == "abandoned" and run["run_directory"] else None,
        }


def _eligibility(db, run, args, actor_id, now, *, config, replay=False):
    issues = args["scratch_issues"]
    if (
        type(args["attest_required"]) is not bool
        or not isinstance(issues, list)
        or any(not isinstance(issue, str) for issue in issues)
    ):
        raise ValueError("invalid site capabilities or scratch observations")
    found = blockers(
        db,
        run["run_id"],
        actor_id=actor_id,
        takeover=args["takeover"],
        attest_required=args["attest_required"],
        attestation=args["attestation"],
        observation=args["observation"],
        scratch_issues=issues,
        now=now,
        discard_unsealed=args.get("discard_unsealed"),
        config=config,
        readers=args.get("readers"),
    )
    if (
        not replay
        and db.execute(
            "SELECT 1 FROM locks WHERE name = ? AND lease_ends_at > ?",
            ("reconcile:" + (run["site_key"] or ""), now),
        ).fetchone()
    ):
        found.append(blocker("reconcile_busy", "site reconciliation or a scheduler action holds the site lease"))
    return found


def check(ctx, args):
    """Check blockers using the caller identity without registering the actor."""
    fields = {
        "run_id",
        "takeover",
        "attest_required",
        "attestation",
        "observation",
        "scratch_issues",
        "actor",
        "host_id",
    }
    if set(args) - {"discard_unsealed", "readers"} != fields or not isinstance(args["actor"], dict):
        raise ValueError("invalid cleanup check")
    db = ctx.connection
    actor = args["actor"]
    with db:
        db.execute("BEGIN")
        row = db.execute(
            "SELECT actor_id FROM actors WHERE kind = ? AND user IS ? AND host IS ? AND tool IS ? AND session IS ?",
            (
                actor.get("kind") or ("agent" if any(actor.get(k) for k in ("tool", "session", "model")) else "script"),
                actor.get("user"),
                args["host_id"],
                actor.get("tool"),
                actor.get("session"),
            ),
        ).fetchone()
        run = _run(db, args["run_id"])
        return {"blockers": _eligibility(db, run, args, row[0] if row else None, format_time(), config=ctx.config)}


def _valid_target(run, target, snapshot, stage_tokens, places, attested):
    if not isinstance(target, dict) or set(target) != {"kind", "path", "root", "size", "identity", "scratch"}:
        raise ValueError("invalid cleanup target fields")
    path, root, size, identity = (target[name] for name in ("path", "root", "size", "identity"))
    if (
        any(
            not isinstance(p, str) or not p.startswith("/") or os.path.normpath(p) != p or "\0" in p
            for p in (path, root)
        )
        or not path.startswith(root.rstrip("/") + "/")
        or path == root
        or type(size) is not int
        or size < 0
        or (
            identity is not None
            and (
                not isinstance(identity, list)
                or len(identity) != 2
                or any(type(x) is not int or x < 0 for x in identity)
            )
        )
    ):
        raise ValueError("invalid cleanup target path, size or directory identity")
    kind = target["kind"]
    scratch = target["scratch"]
    if kind == "run_directory":
        return path == run["run_directory"] and root == run["run_root"] and scratch is None
    if kind == "snapshot":
        if root != run["run_root"] or scratch is not None:
            return False
        if path == snapshot:
            return True
        parent = os.path.join(root, run["run_id"].split("/")[0], "snapshots")
        stage = re.fullmatch(r"\.staging-(?:tree-)?([a-f0-9]{32})", os.path.basename(path))
        return os.path.dirname(path) == parent and stage is not None and stage[1] not in stage_tokens
    if kind not in ("scratch_place", "node_local_scratch") or not isinstance(scratch, dict):
        return False
    if set(scratch) != {"state", "attempt", "owner", "evidence"}:
        return False
    attempt = scratch["attempt"]
    if not isinstance(attempt, str) or re.fullmatch(r"[A-Za-z0-9_.-]+\.r[0-9]+", attempt) is None:
        return False
    if not is_attempt_scratch(path, root, attempt, run["run_directory"]):
        return False
    if kind == "scratch_place" and root not in places:
        return False
    evidence = scratch["evidence"]
    if scratch["state"] == "removed":
        return identity is None and size == 0 and isinstance(evidence, dict) and bool(evidence)
    if scratch["state"] != "pending" or kind != "scratch_place" or identity is None:
        return False
    owner = scratch["owner"]
    return (
        isinstance(owner, dict)
        and owner.get("schema") == 1
        and owner.get("run_id") == run["run_id"]
        and owner.get("scratch_path") == path
        and owner.get("attempt") == attempt
        and (
            attested
            or (
                isinstance(evidence, dict)
                and (
                    set(evidence) == {"job_id", "started", "ended", "nodes", "node_count"}
                    or (
                        set(evidence) == {"unit", "LoadState", "ActiveState", "KillMode", "ControlGroup"}
                        and re.fullmatch(r"direct-[0-9a-f]{12}\.r[0-9]+", attempt)
                        and evidence["unit"] == "rrun-" + attempt.split(".")[0] + ".service"
                        and evidence["LoadState"] in ("loaded", "not-found")
                        and evidence["ActiveState"] in ("inactive", "failed")
                        and evidence["KillMode"] == "control-group"
                    )
                )
            )
        )
    )


def _validate_plan(db, run, targets, attested, *, keep_snapshot):
    snapshot = None if keep_snapshot else _snapshot(db, run)
    tokens = _stage_tokens(db, run)
    existing = _target_rows(db, run["run_id"])
    places = {
        row[0] for row in db.execute("SELECT absolute_path FROM run_storage_places WHERE run_id = ?", (run["run_id"],))
    }
    if not isinstance(targets, list) or not all(
        _valid_target(run, target, snapshot, tokens, places, attested) for target in targets
    ):
        return False
    paths = {t["path"] for t in targets}
    if len(paths) != len(targets) or run["run_directory"] not in paths:
        return False
    planned = {(t["kind"], t["path"]) for t in targets}
    if snapshot and ("snapshot", snapshot) not in planned:
        return False
    if any((t["target_kind"], t["path"]) not in planned for t in existing):
        return False
    # A previous cleanup may be removing the same orphan, or finishing the other use of a shared snapshot.
    peers = db.execute(
        "SELECT run_id, snapshot_digest FROM runs WHERE run_id <> ? AND project_id = ? AND site_key = ? "
        "AND run_root = ? AND site_data_state = 'cleaning'",
        (run["run_id"], run["project_id"], run["site_key"], run["run_root"]),
    )
    return all(
        peer["snapshot_digest"] != run["snapshot_digest"]
        and paths.isdisjoint(t["path"] for t in _target_rows(db, peer["run_id"]))
        for peer in peers
    )


def begin(ctx, args):
    """Reserve the exact targets while checking eligibility against the same transaction."""
    fields = {
        "run_id",
        "takeover",
        "attest_required",
        "attestation",
        "observation",
        "scratch_issues",
        "targets",
    }
    # Sent only to leave a snapshot whose account cannot be reached: it is not a target and stays present.
    keep = args.get("keep_snapshot", False)
    if set(args) - {"discard_unsealed", "readers", "keep_snapshot"} != fields or type(keep) is not bool:
        raise ValueError("invalid cleanup reservation")
    db = ctx.connection
    run = _run(db, args["run_id"])
    replay = "replay" in ctx.request
    now = ctx.at if replay else format_time()
    found = _eligibility(db, run, args, ctx.actor_id, now, config=ctx.config, replay=replay)
    targets = args["targets"]
    attested = args["attest_required"] and bool(args["attestation"])
    if not found and not _validate_plan(db, run, targets, attested, keep_snapshot=keep):
        found.append(blocker("clean_plan_changed", "the targets changed while planning cleanup"))
    if found:
        raise LedgerError("clean_refused", "cleanup blocked", blockers=found)
    require_owner(ctx, run["run_id"], args["takeover"])
    if args["attestation"] is not None:
        db.execute(
            "INSERT INTO clean_attestations (run_id, actor_id, text, at) VALUES (?, ?, ?, ?)",
            (run["run_id"], ctx.actor_id, args["attestation"], ctx.at),
        )
    rows = _target_rows(db, run["run_id"])
    prior = {(t["target_kind"], t["path"]): t["target_id"] for t in rows}
    next_id = max(prior.values(), default=0)
    reservation = []
    for target in targets:
        key = (target["kind"], target["path"])
        target_id = prior.get(key)
        if target_id is None:
            next_id += 1
            target_id = next_id
            db.execute(
                "INSERT INTO clean_targets (run_id, target_id, target_kind, path, size, state, planned_at) "
                "VALUES (?, ?, ?, ?, ?, 'planned', ?)",
                (run["run_id"], target_id, *key, target["size"], ctx.at),
            )
        else:
            db.execute(
                "UPDATE clean_targets SET size = ? WHERE run_id = ? AND target_id = ?",
                (target["size"], run["run_id"], target_id),
            )
        reservation.append({**target, "target_id": target_id})
    snapshot = None if keep else _snapshot(db, run)
    if snapshot:
        db.execute(
            "UPDATE snapshot_placements SET state = 'tombstoned' "
            "WHERE project_id = ? AND manifest_digest = ? AND site_key = ? AND run_root = ?",
            _placement_key(run),
        )
    db.execute(
        "UPDATE runs SET site_data_state = 'cleaning', site_data_changed_at = ? WHERE run_id = ?",
        (ctx.at, run["run_id"]),
    )
    detail = {"targets": reservation, "snapshot": snapshot}
    # Nothing blocks, so any reader that the stored facts still list was released by the site's evidence.
    if released := [row["run_id"] for row in _readers(db, run["run_id"])]:
        detail["released_readers"] = released
    ctx.event(
        kind="clean.cleaning", run_id=run["run_id"], field="site_data", old="present", new="cleaning", detail=detail
    )
    if args.get("discard_unsealed") is not None:
        ctx.event(kind="clean.discard_unsealed", run_id=run["run_id"], detail={"reason": args["discard_unsealed"]})
    headline.changed(ctx, run)
    return {"reservation": detail, "targets": _target_rows(db, run["run_id"])}


def verify(ctx, args):
    """Record removal followed by verified absence for the reserved targets."""
    if set(args) != {"run_id", "target_ids"}:
        raise ValueError("clean.verify requires run_id and target_ids")
    db = ctx.connection
    run = _run(db, args["run_id"])
    rows = _target_rows(db, run["run_id"])
    if not rows or args["target_ids"] != [row["target_id"] for row in rows]:
        raise LedgerError("clean_plan_changed", "verified targets differ from the reservation")
    if run["site_data_state"] == "cleaning":
        db.execute(
            "UPDATE clean_targets SET state = 'removed', removed_at = ? WHERE run_id = ? AND state = 'planned'",
            (ctx.at, run["run_id"]),
        )
        db.execute(
            "UPDATE clean_targets SET state = 'verified', verified_at = ? WHERE run_id = ? AND state = 'removed'",
            (ctx.at, run["run_id"]),
        )
    elif run["site_data_state"] != "cleaned":
        raise LedgerError("clean_site_data_unavailable", "run is outside cleanup")
    return {"targets": _target_rows(db, run["run_id"])}


def finish(ctx, args):
    """Complete once after every target has been verified."""
    if set(args) != {"run_id"}:
        raise ValueError("clean.finish requires run_id")
    db = ctx.connection
    run = _run(db, args["run_id"])
    if run["site_data_state"] == "cleaned":
        return {"cleaned": True}
    rows = _target_rows(db, run["run_id"])
    if run["site_data_state"] != "cleaning" or not rows or any(row["state"] != "verified" for row in rows):
        raise LedgerError("clean_plan_changed", "cleanup cannot finish before all targets are verified")
    db.execute(
        "UPDATE snapshot_placements SET state = 'removed' "
        "WHERE project_id = ? AND manifest_digest = ? AND site_key = ? AND run_root = ? AND state = 'tombstoned'",
        _placement_key(run),
    )
    db.execute(
        "UPDATE runs SET site_data_state = 'cleaned', site_data_changed_at = ? WHERE run_id = ?",
        (ctx.at, run["run_id"]),
    )
    ctx.event(kind="clean.cleaned", run_id=run["run_id"], field="site_data", old="cleaning", new="cleaned")
    headline.changed(ctx, run)
    return {"cleaned": True}


def stage_run(ctx, args):
    """Keep a new submission from reusing a snapshot reserved for removal."""
    from rrun.store.handlers.submission import staged

    result = staged(ctx, args)
    run = _run(ctx.connection, args["run_id"])
    if ctx.connection.execute(
        "SELECT 1 FROM snapshot_placements WHERE project_id = ? AND manifest_digest = ? "
        "AND site_key = ? AND run_root = ? AND state = 'tombstoned'",
        _placement_key(run),
    ).fetchone():
        raise LedgerError("clean_plan_changed", "snapshot cleanup is in progress on this site")
    return result


def reconcile_runs(ctx, args):
    """Leave reserved targets with the cleanup operation that owns them."""
    from rrun.store.handlers.reconcile import runs

    with ctx.connection:
        ctx.connection.execute("BEGIN")
        result = runs(ctx, args)
        return {
            **result,
            "runs": [
                row for row in result["runs"] if _run(ctx.connection, row["run_id"])["site_data_state"] != "cleaning"
            ],
        }


def reconcile_scratch(ctx, args):
    """Do not add or transition targets after a cleanup reservation."""
    from rrun.store.handlers.reconcile import record_cleanup

    if "run_id" in args and _run(ctx.connection, args["run_id"])["site_data_state"] in ("cleaning", "cleaned"):
        raise LedgerError("clean_site_data_unavailable", "scratch is reserved for cleanup", run_id=args["run_id"])
    return record_cleanup(ctx, args)
