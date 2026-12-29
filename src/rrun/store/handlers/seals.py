# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Record a seal against a stored manifest and stopped payload jobs."""

from pathlib import Path

from rrun.codes import LedgerError
from rrun.model.outcome import expectations_result, freeze_allowed
from rrun.store.handlers import headline
from rrun.store.manifests import validate_compressed_manifest
from rrun.store.protocol import validate_digest
from rrun.store.schema import parse_time


def record(ctx, args, *, emit_changes=True):
    """Validate and record a new ordered seal."""
    fields = {"run_id", "digest", "file_count", "byte_total", "expectations", "unmet_patterns", "seal_job", "sealed_at"}
    if set(args) != fields:
        raise ValueError("seal.record requires " + ", ".join(sorted(fields)))
    run_id = args["run_id"]
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("invalid run ID")
    digest = validate_digest(args["digest"])
    parse_time(args["sealed_at"])
    if any(type(args[k]) is not int or args[k] < 0 for k in ("file_count", "byte_total")):
        raise ValueError("invalid counts")
    if args["expectations"] not in ("met", "unmet", "none") or not isinstance(args["unmet_patterns"], list):
        raise ValueError("invalid expectations")
    if any(not isinstance(p, str) for p in args["unmet_patterns"]):
        raise ValueError("invalid unmet patterns")
    if args["seal_job"] is not None and (not isinstance(args["seal_job"], str) or not args["seal_job"]):
        raise ValueError("invalid seal job")
    conn = ctx.connection
    run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    if run is None:
        raise LedgerError("dependency_missing", "run is not registered", run_id=run_id)
    jobs = conn.execute("SELECT job_name, outcome FROM jobs WHERE run_id = ? AND role != 'seal'", (run_id,)).fetchall()
    if run["launch_state"] != "abandoned" and not freeze_allowed({row["job_name"]: row["outcome"] for row in jobs}):
        raise LedgerError("seal_jobs_active", "payload jobs have not stopped", run_id=run_id)
    row = conn.execute("SELECT file_count, byte_total FROM manifests WHERE digest = ?", (digest,)).fetchone()
    if row is None:
        raise LedgerError("dependency_missing", "manifest has not been stored", digest=digest)
    path = Path(ctx.manifest_dir) / digest[:2] / (digest + ".jsonl.gz")
    entries, _, actual_digest, count, total = validate_compressed_manifest(path.read_bytes())
    if (
        actual_digest != digest
        or (row["file_count"], row["byte_total"]) != (count, total)
        or (count, total) != (args["file_count"], args["byte_total"])
    ):
        raise LedgerError("seal_manifest_mismatch", "manifest digest or counts differ", digest=digest)
    if any(e["path"].split("/")[0] not in ("output", "logs") for e in entries):
        raise LedgerError("seal_manifest_mismatch", "manifest contains paths outside output and logs", digest=digest)
    patterns = [
        r["pattern"]
        for r in conn.execute("SELECT pattern FROM run_expectations WHERE run_id = ? ORDER BY ordinal", (run_id,))
    ]
    result, unmet = expectations_result(patterns, [e["path"] for e in entries])
    if (result, list(unmet)) != (args["expectations"], args["unmet_patterns"]):
        raise LedgerError("seal_manifest_mismatch", "expectations do not match manifest", digest=digest)
    seal_job = args["seal_job"]
    if (
        seal_job is not None
        and not conn.execute(
            "SELECT 1 FROM jobs WHERE run_id = ? AND job_name = ? AND role = 'seal'", (run_id, seal_job)
        ).fetchone()
    ):
        if run["launch_state"] != "abandoned":
            raise ValueError("seal job is not registered")
        # The reply to its submission was lost before the run was given up, so the seal is kept without it.
        seal_job = None
    number = conn.execute("SELECT COALESCE(MAX(seal_number), 0) + 1 FROM seals WHERE run_id = ?", (run_id,)).fetchone()[
        0
    ]
    conn.execute(
        "INSERT INTO seals (run_id, seal_number, manifest_digest, sealed_at, file_count, byte_total, "
        "expectations_result, seal_job_name) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id, number, digest, args["sealed_at"], count, total, result, seal_job),
    )
    conn.execute(
        "UPDATE seals SET superseded_by = ? WHERE run_id = ? AND seal_number != ? AND superseded_by IS NULL",
        (number, run_id, number),
    )
    conn.executemany(
        "INSERT INTO seal_unmet_patterns VALUES (?, ?, ?, ?)", [(run_id, number, i, p) for i, p in enumerate(unmet)]
    )
    conn.execute(
        "UPDATE runs SET outputs_state = 'sealed', current_seal_number = ?, current_seal_digest = ?, "
        "expectations_state = ?, outputs_changed_at = ?, retrieval_state = 'none', retrieval_seal_number = ?, "
        "retrieval_seal_digest = ?, retrieval_changed_at = ? WHERE run_id = ?",
        (number, digest, result, args["sealed_at"], number, digest, args["sealed_at"], run_id),
    )
    ctx.event(kind="seal.recorded", run_id=run_id, detail={"seal_number": number, "digest": digest})
    if emit_changes:
        headline.changed(ctx, run)
    return {"run_id": run_id, "seal_number": number, "digest": digest, "expectations": result}
