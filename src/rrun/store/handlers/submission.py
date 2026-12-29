# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Atomic submission facts; all choices are supplied by the submitting client."""

import os
import re

from rrun.codes import LedgerError
from rrun.model.ids import parse_run_id, snapshot_name
from rrun.store.handlers import headline
from rrun.store.protocol import validate_digest, validate_hex_id


def _text(value, name):
    if not isinstance(value, str) or not value or "\x00" in value:
        raise ValueError(name + " must be nonempty text")
    return value


def _run(ctx, run_id):
    parse_run_id(run_id)
    row = ctx.connection.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    if row is None:
        raise LedgerError("dependency_missing", "run is not registered", run_id=run_id)
    return row


def register(ctx, args):
    """Record a complete immutable submission plan and its snapshot provenance."""
    fields = {
        "run_id",
        "project_id",
        "site",
        "kind",
        "label",
        "entrypoint",
        "policy",
        "spec_text",
        "expect",
        "jobs",
        "findings",
        "snapshot",
        "hostnames",
        "token",
    }
    if set(args) != fields:
        raise ValueError("run.register has invalid fields")
    project_key, runname = parse_run_id(args["run_id"])
    project_id = validate_hex_id(args["project_id"], "project_id")
    validate_hex_id(args["token"], "token")
    for field in ("site", "kind", "entrypoint", "spec_text"):
        _text(args[field], field)
    if args["label"] is not None:
        _text(args["label"], "label")
    policy = args["policy"]
    if not isinstance(policy, dict) or set(policy) != {"expect_required", "suggest_clean_after_days", "record_days"}:
        raise ValueError("invalid kind policy")
    if type(policy["expect_required"]) is not bool or any(
        v is not None and (type(v) is not int or v < 0)
        for v in (policy["suggest_clean_after_days"], policy["record_days"])
    ):
        raise ValueError("invalid kind policy values")
    for field in ("expect", "hostnames"):
        if not isinstance(args[field], list):
            raise ValueError(field + " must be a list")
        for value in args[field]:
            _text(value, field)
    snap = args["snapshot"]
    if not isinstance(snap, dict) or set(snap) != {
        "digest",
        "directory_name",
        "anchor_commit",
        "repositories",
        "file_count",
        "byte_total",
    }:
        raise ValueError("invalid snapshot")
    digest = validate_digest(snap["digest"])
    if snapshot_name(snap["anchor_commit"], digest) != snap["directory_name"]:
        raise ValueError("snapshot name does not match digest and anchor")
    if any(type(snap[k]) is not int or snap[k] < 0 for k in ("file_count", "byte_total")):
        raise ValueError("invalid snapshot counts")
    repositories = snap["repositories"]
    if not isinstance(repositories, list) or not repositories:
        raise ValueError("snapshot repositories required")
    seen_paths = set()
    for repo in repositories:
        if not isinstance(repo, list) or len(repo) != 2:
            raise ValueError("invalid snapshot repository")
        path, commit = repo
        if (
            not isinstance(path, str)
            or not path
            or path.startswith("/")
            or any(p in ("", ".", "..") for p in path.split("/"))
            or path in seen_paths
        ):
            raise ValueError("invalid snapshot repository path")
        if not isinstance(commit, str) or re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", commit) is None:
            raise ValueError("invalid repository commit")
        seen_paths.add(path)
    if [project_key, snap["anchor_commit"]] not in repositories:
        raise ValueError("snapshot anchor repository does not match project")
    jobs = args["jobs"]
    if not isinstance(jobs, list) or not jobs:
        raise ValueError("jobs required")
    seen = set()
    for job in jobs:
        if not isinstance(job, dict) or set(job) != {"name", "role", "array", "after", "resources"}:
            raise ValueError("invalid job")
        name = job["name"]
        if not isinstance(name, str) or re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", name) is None or name in seen:
            raise ValueError("invalid job name")
        if job["role"] not in ("payload", "seal") or (job["array"] is not None and not isinstance(job["array"], str)):
            raise ValueError("invalid job role or array")
        if not isinstance(job["after"], dict) or any(
            k not in seen or v not in ("ok", "any") for k, v in job["after"].items()
        ):
            raise ValueError("invalid job dependencies")
        if not isinstance(job["resources"], dict) or any(
            not isinstance(k, str) or not k or type(v) not in (str, int) or str(v) == ""
            for k, v in job["resources"].items()
        ):
            raise ValueError("invalid job resources")
        seen.add(name)
    payload = [job for job in jobs if job["role"] == "payload"]
    seals = [job for job in jobs if job["role"] == "seal"]
    needs_seal = len(payload) != 1 or any(job["array"] is not None for job in payload)
    if not payload or len(seals) != int(needs_seal):
        raise ValueError("planned seal job does not match the payload jobs")
    if seals and (
        jobs[-1] is not seals[0]
        or seals[0]["array"] is not None
        or seals[0]["after"] != {job["name"]: "any" for job in payload}
    ):
        raise ValueError("seal must be last and depend on every payload in any state")
    findings = args["findings"]
    if not isinstance(findings, list):
        raise ValueError("findings must be a list")
    for finding in findings:
        if not isinstance(finding, dict) or set(finding) != {
            "check_name",
            "finding",
            "path",
            "waived",
            "waiver_reason",
            "waiver_actor",
        }:
            raise ValueError("invalid finding")
        for field in ("check_name", "finding", "path"):
            _text(finding[field], field)
        if (
            finding["waived"] is not True
            or not isinstance(finding["waiver_reason"], str)
            or not finding["waiver_reason"].strip()
        ):
            raise ValueError("unwaived finding")
        if not isinstance(finding["waiver_actor"], dict):
            raise ValueError("invalid waiver actor")
        # Waivers are attributed to the authenticated actor on the request.
        if finding["waiver_actor"] != ctx.request["actor"]:
            raise ValueError("waiver actor differs from request actor")
    conn = ctx.connection
    project = conn.execute("SELECT key FROM projects WHERE project_id = ?", (project_id,)).fetchone()
    if project is None:
        raise LedgerError("dependency_missing", "project is not registered", project_id=project_id)
    if project["key"] != project_key:
        raise ValueError("run ID project does not match project ID")
    if conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (args["run_id"],)).fetchone():
        raise ValueError("run ID is already registered")
    manifest = conn.execute(
        "SELECT m.file_count, m.byte_total FROM manifests m JOIN manifest_roles r "
        "ON m.digest = r.digest AND r.role = 'snapshot' WHERE m.digest = ?",
        (digest,),
    ).fetchone()
    if manifest is None:
        raise LedgerError("dependency_missing", "snapshot manifest is not registered", digest=digest)
    if (manifest["file_count"], manifest["byte_total"]) != (snap["file_count"], snap["byte_total"]):
        raise ValueError("snapshot counts do not match manifest")
    old = conn.execute(
        "SELECT 1 FROM snapshots WHERE project_id = ? AND manifest_digest = ?", (project_id, digest)
    ).fetchone()
    if old is None:
        conn.execute(
            "INSERT INTO snapshots VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                project_id,
                digest,
                snap["directory_name"],
                snap["anchor_commit"],
                snap["file_count"],
                snap["byte_total"],
                ctx.at,
            ),
        )
        conn.executemany(
            "INSERT INTO snapshot_repositories VALUES (?, ?, ?, ?)", [(project_id, digest, *r) for r in repositories]
        )
    else:
        # The same files at other commits keep the first folder name; each run's commits are in run_repositories.
        saved_paths = {
            r["layout_path"]
            for r in conn.execute(
                "SELECT layout_path FROM snapshot_repositories WHERE project_id = ? AND manifest_digest = ?",
                (project_id, digest),
            )
        }
        if saved_paths != seen_paths:
            raise ValueError("snapshot repository paths differ from registered snapshot")
    run_id = args["run_id"]
    conn.execute(
        "INSERT INTO runs (run_id, project_id, runname, label, kind, registered_at, submitted_by, site_key, "
        "entrypoint, snapshot_digest, expect_required, suggest_clean_after_days, record_days, intent_token_id, "
        "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            run_id,
            project_id,
            runname,
            args["label"],
            args["kind"],
            ctx.at,
            ctx.actor_id,
            args["site"],
            args["entrypoint"],
            digest,
            int(policy["expect_required"]),
            policy["suggest_clean_after_days"],
            policy["record_days"],
            args["token"],
            ctx.at,
            ctx.at,
            ctx.at,
            ctx.at,
            ctx.at,
        ),
    )
    conn.execute("INSERT INTO run_specs VALUES (?, ?)", (run_id, args["spec_text"]))
    conn.executemany(
        "INSERT INTO run_expectations VALUES (?, ?, ?)", [(run_id, i, v) for i, v in enumerate(args["expect"])]
    )
    conn.executemany(
        "INSERT INTO run_hostnames VALUES (?, ?, ?)", [(run_id, i, v) for i, v in enumerate(args["hostnames"])]
    )
    conn.executemany("INSERT INTO run_repositories VALUES (?, ?, ?)", [(run_id, *r) for r in repositories])
    for i, job in enumerate(jobs):
        conn.execute(
            "INSERT INTO jobs (run_id, job_name, ordinal, role, array_spec) VALUES (?, ?, ?, ?, ?)",
            (run_id, job["name"], i, job["role"], job["array"]),
        )
        conn.executemany(
            "INSERT INTO job_dependencies VALUES (?, ?, ?, ?)",
            [(run_id, job["name"], name, condition) for name, condition in job["after"].items()],
        )
        conn.executemany(
            "INSERT INTO job_resources (run_id, job_name, canonical_key, requested_value) VALUES (?, ?, ?, ?)",
            [(run_id, job["name"], k, str(v)) for k, v in job["resources"].items()],
        )
    conn.executemany(
        "INSERT INTO payload_checks VALUES (?, ?, ?, ?, 1, ?, ?)",
        [(run_id, f["check_name"], f["finding"], f["path"], f["waiver_reason"], ctx.actor_id) for f in findings],
    )
    ctx.event(kind="run.registered", run_id=run_id, detail={"snapshot_digest": digest})
    headline.registered(ctx, run_id)
    return {"run_id": run_id, "created": True}


def staged(ctx, args):
    """Freeze site identity, storage paths and an optional checkpoint dependency."""
    fields = {
        "run_id",
        "account",
        "host_seen",
        "run_root",
        "run_directory",
        "scratch_place",
        "storage_places",
        "checkpoint_run_id",
    }
    if set(args) != fields:
        raise ValueError("run.staged has invalid fields")
    run = _run(ctx, args["run_id"])
    for k in ("account", "host_seen", "run_root", "run_directory"):
        _text(args[k], k)
    for k in ("run_root", "run_directory"):
        if not os.path.isabs(args[k]) or os.path.normpath(args[k]) != args[k]:
            raise ValueError(k + " must be a normalized absolute path")
    expected = os.path.join(args["run_root"], args["run_id"].split("/")[0], "runs", args["run_id"].split("/")[1])
    if args["run_directory"] != expected:
        raise ValueError("run directory does not match run root and ID")
    places = args["storage_places"]
    if not isinstance(places, dict) or any(
        not isinstance(k, str) or not k or not isinstance(v, str) or not os.path.isabs(v) or os.path.normpath(v) != v
        for k, v in places.items()
    ):
        raise ValueError("invalid storage places")
    if args["scratch_place"] is not None and args["scratch_place"] not in places:
        raise ValueError("scratch place is not registered")
    conn = ctx.connection
    if run["launch_state"] != "registered":
        raise ValueError("run has already been staged")
    source = args["checkpoint_run_id"]
    if source is not None:
        old = _run(ctx, source)
        if (
            source == args["run_id"]
            or old["site_key"] != run["site_key"]
            or old["run_root"] != args["run_root"]
            or old["site_data_state"] != "present"
        ):
            raise LedgerError(
                "checkpoint_unavailable",
                "checkpoint source is not present on the same site and run root",
                run_id=source,
            )
        conn.execute("INSERT INTO checkpoint_deps VALUES (?, ?, ?)", (args["run_id"], source, ctx.at))
    conn.execute(
        "UPDATE runs SET account = ?, host_seen = ?, run_root = ?, run_directory = ?, scratch_place = ?, "
        "launch_state = 'staged', launch_changed_at = ? WHERE run_id = ?",
        (
            args["account"],
            args["host_seen"],
            args["run_root"],
            args["run_directory"],
            args["scratch_place"],
            ctx.at,
            args["run_id"],
        ),
    )
    conn.executemany(
        "INSERT INTO run_storage_places VALUES (?, ?, ?)", [(args["run_id"], k, v) for k, v in places.items()]
    )
    ctx.event(kind="run.staged", run_id=args["run_id"])
    headline.changed(ctx, run)
    return {"run_id": args["run_id"]}


def placed(ctx, args):
    """Record a verified snapshot placement and the store's claimed root."""
    if (
        set(args) != {"run_id", "mover", "transfer_attempt_id", "store_id", "reused"}
        or type(args["reused"]) is not bool
    ):
        raise ValueError("run.placed has invalid fields")
    run = _run(ctx, args["run_id"])
    _text(args["mover"], "mover")
    if args["transfer_attempt_id"] is not None:
        _text(args["transfer_attempt_id"], "transfer_attempt_id")
    validate_hex_id(args["store_id"], "store_id")
    conn = ctx.connection
    store_id = conn.execute("SELECT store_id FROM meta WHERE singleton = 1").fetchone()[0]
    if args["store_id"] != store_id or run["launch_state"] != "staged":
        raise ValueError("placement store or run state does not match")
    conn.execute(
        "INSERT OR IGNORE INTO run_root_claims VALUES (?, ?, ?, ?, ?)",
        (run["site_key"], run["account"], run["run_root"], ctx.at, store_id),
    )
    conn.execute(
        "INSERT INTO snapshot_placements (project_id, manifest_digest, site_key, run_root, state, mover, "
        "transfer_attempt_id, placed_at, verified_at) VALUES (?, ?, ?, ?, 'present', ?, ?, ?, ?) "
        "ON CONFLICT (project_id, manifest_digest, site_key, run_root) DO UPDATE SET state = 'present', "
        "mover = excluded.mover, transfer_attempt_id = excluded.transfer_attempt_id, "
        "placed_at = excluded.placed_at, verified_at = excluded.verified_at",
        (
            run["project_id"],
            run["snapshot_digest"],
            run["site_key"],
            run["run_root"],
            args["mover"],
            args["transfer_attempt_id"],
            ctx.at,
            ctx.at,
        ),
    )
    conn.execute("UPDATE runs SET snapshot_mover = ? WHERE run_id = ?", (args["mover"], args["run_id"]))
    ctx.event(kind="run.snapshot-placed", run_id=args["run_id"], detail={"reused": args["reused"]})
    return {"run_id": args["run_id"]}


def rundir(ctx, args):
    """Record that this run's exclusively created directory is present."""
    if set(args) != {"run_id"}:
        raise ValueError("run.rundir requires run_id")
    run = _run(ctx, args["run_id"])
    if run["launch_state"] not in ("staged", "submit_unknown") or not run["snapshot_mover"]:
        raise ValueError("run directory requires a verified snapshot placement")
    if run["site_data_state"] == "present":
        return {"run_id": args["run_id"], "changed": False}
    if run["site_data_state"] != "absent":
        raise LedgerError("checkpoint_unavailable", "run data is no longer available", run_id=args["run_id"])
    ctx.connection.execute(
        "UPDATE runs SET site_data_state = 'present', site_data_changed_at = ? WHERE run_id = ?",
        (ctx.at, args["run_id"]),
    )
    ctx.event(kind="run.directory-created", run_id=args["run_id"])
    headline.changed(ctx, run)
    return {"run_id": args["run_id"], "changed": True}


def _record_receipts(ctx, run_id, jobs, expected):
    """Record the expected receipts, preserving identities already in the ledger."""
    if not isinstance(jobs, list):
        raise ValueError("job receipts must be a list")
    conn = ctx.connection
    seen = set()
    ids = set()
    for job in jobs:
        if (
            not isinstance(job, dict)
            or set(job) != {"name", "id", "visible_id", "allocation"}
            or job["name"] not in expected
            or job["name"] in seen
        ):
            raise ValueError("invalid job receipt")
        for key in ("id", "visible_id"):
            _text(job[key], key)
        if job["id"] in ids:
            raise ValueError("scheduler job IDs must be unique")
        ids.add(job["id"])
        if not isinstance(job["allocation"], dict):
            raise ValueError("invalid allocation")
        requested = {
            r["canonical_key"]
            for r in conn.execute(
                "SELECT canonical_key FROM job_resources WHERE run_id = ? AND job_name = ?",
                (run_id, job["name"]),
            )
        }
        if set(job["allocation"]) != requested or any(
            v is not None and (type(v) not in (int, str) or str(v) == "") for v in job["allocation"].values()
        ):
            raise ValueError("allocation does not match requested resources")
        seen.add(job["name"])
    if seen != expected:
        raise ValueError("all expected jobs require receipts")
    for job in jobs:
        old = conn.execute(
            "SELECT scheduler_job_id, scheduler_visible_id, outcome FROM jobs WHERE run_id=? AND job_name=?",
            (run_id, job["name"]),
        ).fetchone()
        if old[0] is not None and (old[0], old[1]) != (job["id"], job["visible_id"]):
            raise ValueError("scheduler identity changed")
        if old[0] is None and old[2] == "cancelled":
            raise ValueError("submission was already rejected")
        conn.execute(
            "UPDATE jobs SET scheduler_job_id = ?, scheduler_visible_id = ?, submitted_at = COALESCE(submitted_at, ?), "
            # A retry that the scheduler did not know when it was looked for, and that has been found since.
            "outcome = CASE WHEN scheduler_job_id IS NULL AND outcome = 'unknown' THEN 'pending' ELSE outcome END "
            "WHERE run_id = ? AND job_name = ?",
            (job["id"], job["visible_id"], ctx.at, run_id, job["name"]),
        )
        conn.executemany(
            "UPDATE job_resources SET accepted_value = ? WHERE run_id = ? AND job_name = ? AND canonical_key = ?",
            [(None if v is None else str(v), run_id, job["name"], k) for k, v in job["allocation"].items()],
        )


def _reject_jobs(ctx, run_id, jobs, reason):
    """Cancel only unsubmitted rows and refresh the jobs fact."""
    conn = ctx.connection
    for name in jobs:
        changed = conn.execute(
            "UPDATE jobs SET outcome='cancelled', evidence_note=? "
            "WHERE run_id=? AND job_name=? AND scheduler_job_id IS NULL",
            (reason, run_id, name),
        )
        if changed.rowcount != 1:
            raise ValueError("cannot reject an accepted job")
    _refresh_jobs(ctx, run_id)


def _refresh_jobs(ctx, run_id):
    """Set the run's jobs fact from its jobs."""
    from rrun.store.handlers.resubmit import jobs_fact

    fact = jobs_fact(ctx.connection, run_id)
    ctx.connection.execute(
        "UPDATE runs SET jobs_state=?, jobs_changed_at=? WHERE run_id=? AND jobs_state<>?",
        (fact, ctx.at, run_id, fact),
    )


def submitted(ctx, args):
    """Atomically record every receipt and the accepted allocation."""
    if set(args) != {"run_id", "jobs", "watch_id"}:
        raise ValueError("run.submitted has invalid fields")
    if args["watch_id"] is not None:
        validate_hex_id(args["watch_id"], "watch_id")
    run = _run(ctx, args["run_id"])
    if run["launch_state"] not in ("staged", "submit_unknown") or run["site_data_state"] != "present":
        raise ValueError("run is not staged with a present run directory")
    conn = ctx.connection
    planned = {r["job_name"] for r in conn.execute("SELECT job_name FROM jobs WHERE run_id = ?", (args["run_id"],))}
    _record_receipts(ctx, args["run_id"], args["jobs"], planned)
    conn.execute(
        "UPDATE runs SET launch_state = 'submitted', launch_changed_at = ?, "
        "site_data_state = 'present', site_data_changed_at = ? WHERE run_id = ?",
        (ctx.at, ctx.at, args["run_id"]),
    )
    ctx.event(kind="run.submitted", run_id=args["run_id"], detail={"jobs": args["jobs"], "watch_id": args["watch_id"]})
    headline.changed(ctx, run)
    return {"run_id": args["run_id"], "jobs": args["jobs"], "observed_at": ctx.at}


def unknown(ctx, args):
    """Record an incomplete initial submission and any accepted jobs."""
    fields = {"run_id", "job", "reason"}
    if set(args) not in (fields, fields | {"jobs", "rejected"}):
        raise ValueError("run.submit_unknown has invalid fields")
    run_id = args["run_id"]
    run = _run(ctx, run_id)
    _text(args["reason"], "reason")
    rejected = args.get("rejected", False)
    if type(rejected) is not bool:
        raise ValueError("rejected must be boolean")
    planned = [
        r[0] for r in ctx.connection.execute("SELECT job_name FROM jobs WHERE run_id=? ORDER BY ordinal", (run_id,))
    ]
    if run["launch_state"] not in ("staged", "submit_unknown") or args["job"] not in planned:
        raise ValueError("incomplete submission does not name a planned staged job")
    index = planned.index(args["job"])
    if "jobs" in args:
        _record_receipts(ctx, run_id, args["jobs"], set(planned[:index]))
        ctx.connection.execute(
            "UPDATE jobs SET outcome='pending' WHERE run_id=? AND scheduler_job_id IS NOT NULL AND outcome IS NULL",
            (run_id,),
        )
    if rejected:
        _reject_jobs(ctx, run_id, planned[index:], args["reason"])
    ctx.connection.execute(
        "UPDATE runs SET launch_state = 'submit_unknown', launch_changed_at = ?, "
        "site_data_state = 'present', site_data_changed_at = ? WHERE run_id = ?",
        (ctx.at, ctx.at, run_id),
    )
    detail = {key: val for key, val in args.items() if key != "run_id"}
    ctx.event(kind="run.submit-rejected" if rejected else "run.submit-unknown", run_id=run_id, detail=detail)
    headline.changed(ctx, run)
    return {"run_id": run_id, "job": args["job"], "reason": args["reason"]}


def read(ctx, args):
    """Resolve a run with its frozen submission inputs for recovery."""
    from rrun.store.queries import resolve_run

    if set(args) != {"handle", "project_id"}:
        raise ValueError("run.submission requires handle and project_id")
    handle, project_id = args["handle"], args["project_id"]
    if not isinstance(handle, str) or not handle or "\0" in handle:
        raise ValueError("handle must be nonempty text")
    if project_id is not None and (not isinstance(project_id, str) or not project_id or "\0" in project_id):
        raise ValueError("project_id must be nonempty text or null")
    return resolve_run(ctx.connection, handle, project_id, include_submission=True)
