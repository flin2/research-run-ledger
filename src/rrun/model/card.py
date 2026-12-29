# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Create and read portable immutable run cards."""

import json
from pathlib import Path

from rrun.codes import LedgerError
from rrun.model.outcome import expectations_result
from rrun.store.queries import run_headline
from rrun.store.schema import format_time


def make_card(
    resolved,
    entries,
    *,
    kind,
    selection_digest,
    rest,
    destination,
    mover,
    attempt=None,
    receipt=None,
    snapshot_attempt=None,
    replaced_by=(),
):
    """Capture the saved run and this verified retrieval in a portable document."""
    run = dict(resolved["run"])
    retrieval_state = "complete" if run["retrieval_state"] == "complete" or kind == "complete" else "partial"
    run["retrieval_state"] = retrieval_state
    headline, reason = run_headline(run)
    submission = resolved["submission"]
    spec = json.loads(submission["spec_text"] or "{}")
    expectations, unmet = expectations_result(submission["expectations"], [e["path"] for e in entries])
    return {
        "schema": 1,
        "run_id": run["run_id"],
        "project_key": resolved["project_key"],
        "label": run["label"],
        "kind": run["kind"],
        "site": run["site_key"],
        "account": run["account"],
        "facts": {
            "launch": run["launch_state"],
            "jobs": run["jobs_state"],
            "outputs": {
                "state": run["outputs_state"],
                "digest": run["current_seal_digest"],
                "expectations": run["expectations_state"],
            },
            "retrieval": {"state": retrieval_state, "seal_digest": run["retrieval_seal_digest"]},
            "site_data": run["site_data_state"],
        },
        "headline": headline,
        "headline_reason": reason,
        "jobs": resolved["jobs"],
        "seal": {
            "number": run["current_seal_number"],
            "digest": run["current_seal_digest"],
            "file_count": len(entries),
            "byte_total": sum(e["size"] for e in entries if e["type"] == "file"),
            "expectations": expectations,
            "unmet_patterns": list(unmet),
        },
        "retrieval": {
            "kind": kind,
            "selection_digest": selection_digest,
            "rest_disposition": rest,
            "destination": Path(destination).name,
        },
        "mover": mover,
        "transfer_attempt": attempt,
        "transfer_receipt": receipt,
        "snapshot_transfer_attempt": snapshot_attempt,
        "snapshot_digest": run["snapshot_digest"],
        "repositories": submission["repositories"],
        "pins": spec.get("pins", {}),
        "replaces": spec.get("replaces"),
        "replaced_by": list(replaced_by),
        "written_at": format_time(),
    }


def card_bytes(card):
    """Serialize one card without platform-specific formatting."""
    return (json.dumps(card, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")


def write_exclusive(path, data):
    """Create a file once and accept an existing file only if its bytes agree."""
    try:
        with open(path, "xb") as stream:
            stream.write(data)
            stream.flush()
            import os

            os.fsync(stream.fileno())
    except FileExistsError:
        if Path(path).is_symlink() or Path(path).read_bytes() != data:
            raise LedgerError("destination_exists", "existing retrieval metadata differs: {}".format(path)) from None


def read_card(path):
    """Read a schema-1 card without loading site or store configuration."""
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(value, dict) or type(value.get("schema")) is not int or value["schema"] != 1:
            raise ValueError("not a schema-1 run card")
        if not isinstance(value.get("run_id"), str) or not isinstance(value.get("seal"), dict):
            raise ValueError("missing run identity or seal")
        return value
    except (OSError, UnicodeError, ValueError) as exc:
        raise LedgerError("card_invalid", "cannot read run card: {}".format(exc)) from exc
