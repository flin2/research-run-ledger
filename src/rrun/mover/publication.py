# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Verify transfer-command receipts before making their copies usable."""

import errno
import hashlib
import os
import re
import stat

from rrun.codes import LedgerError
from rrun.common.checkpoints import checkpoint
from rrun.common.sites import claim_arguments
from rrun.endpoint import stage
from rrun.mover.builtin import _request
from rrun.mover.compare import compare_identity, compare_receipt, files_from


def checked_receipt(transfer, outcome, entries, *, source, destination, account, hostnames, end, selection=None):
    """Return the compact receipt after checking its copy and the frozen site identity."""
    attempt = outcome.get("attempt")
    if attempt is None:
        raise LedgerError("transfer_verification_failed", "transfer returned no published attempt")
    receipt, files = transfer.receipt(attempt)
    if (
        receipt is None
        or files is None
        or receipt.get("attempt") != attempt
        or not isinstance(receipt.get("manifest_sha256"), str)
        or not re.fullmatch(r"[0-9a-f]{64}", receipt["manifest_sha256"])
    ):
        raise LedgerError("transfer_verification_failed", "transfer returned no valid receipt for " + attempt)
    for name, path in (("source", source), ("destination", destination)):
        endpoint = receipt.get(name)
        if not isinstance(endpoint, dict) or endpoint.get("path") != os.fspath(path):
            raise LedgerError("transfer_verification_failed", f"transfer receipt identifies a different {name} path")
    if end == "destination" and receipt.get("read_only") is not True:
        raise LedgerError("transfer_verification_failed", "snapshot receipt does not attest to a read-only copy")
    identity_error = compare_identity(receipt, account=account, host_patterns=hostnames, end=end)
    if identity_error is not None:
        raise LedgerError("transfer_verification_failed", identity_error.message)
    try:
        comparison = compare_receipt(entries, files, selection=selection)
    except ValueError as exc:
        raise LedgerError("transfer_verification_failed", str(exc)) from exc
    if not comparison.ok:
        paths = sorted(set(comparison.missing) | set(comparison.extra) | comparison.differing.keys())
        raise LedgerError(
            "transfer_verification_failed",
            "transfer receipt differs at " + ", ".join(repr(path) for path in paths[:10]),
            missing=comparison.missing[:1000],
            extra=comparison.extra[:1000],
            mismatched=list(comparison.differing)[:1000],
        )
    return receipt


def place_snapshot(transfer, *, site, session, resolved, snapshot, store_id, yes_large, takeover):
    """Place a snapshot at its site path and verify the receipt before use."""
    run = resolved["run"]
    args = {
        "root": run["run_root"],
        "store_id": store_id,
        "project": resolved["project_key"],
        "snapshot": snapshot.directory_name,
        "token": run["intent_token_id"],
        **claim_arguments(site),
    }
    prepare = {**args, "transfer": True}
    destination = _request(session, "stage_prepare", prepare)["path"]
    outcome = transfer.copy(
        snapshot.root,
        destination,
        destination_site=site,
        purpose="snapshot",
        run_id=run["run_id"],
        project=resolved["project_key"],
        yes_large=yes_large,
        takeover=takeover,
        defer_final=True,
    )
    try:
        checked_receipt(
            transfer,
            outcome,
            snapshot.manifest,
            source=snapshot.root,
            destination=destination,
            account=run["account"],
            hostnames=resolved["submission"]["hostnames"],
            end="destination",
        )
        if _request(session, "stage_prepare", prepare)["status"] != "present":
            raise LedgerError("transfer_verification_failed", "published snapshot is missing at " + destination)
    except LedgerError as exc:
        if exc.code == "transfer_verification_failed":
            if outcome["outcome"] == "published":
                _request(session, "snapshot_remove", args)
            transfer.finalize(outcome["ledger_request_id"], exc.code)
        raise
    checkpoint("transfer.compared")
    return {**outcome, "status": "reused" if outcome["outcome"] == "already_present" else "published"}


def _rmdir_if_empty(path):
    try:
        path.rmdir()
    except OSError as exc:
        if exc.errno not in (errno.ENOENT, errno.EEXIST, errno.ENOTEMPTY):
            raise


def retrieve(
    transfer,
    *,
    site,
    resolved,
    chosen,
    selection_digest,
    destination,
    yes_large,
    takeover,
    write_metadata,
):
    """Copy the selected paths to a private sibling and publish after comparison."""
    run = resolved["run"]
    source = run["run_directory"]
    if any(entry["path"].split("/", 1)[0] not in ("output", "logs") for entry in chosen):
        raise ValueError("sealed manifest contains paths outside output or logs")
    if os.path.lexists(destination):
        raise LedgerError("destination_exists", f"retrieval destination already exists: {destination}")
    # Keep HopCopy's destination stable until the ledger accepts or rejects the receipt.
    identity = (
        transfer.client.client_id,
        run["run_id"],
        run["current_seal_number"],
        selection_digest,
        str(destination),
    )
    suffix = hashlib.sha256(repr(identity).encode()).hexdigest()
    workspace = destination.parent / (".rrun-fetch-" + suffix)
    destination.parent.mkdir(parents=True, exist_ok=True)
    workspace.mkdir(mode=0o700, exist_ok=True)
    info = workspace.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise LedgerError("destination_exists", f"retrieval staging directory is not private: {workspace}")
    staged = workspace / "payload"
    paths = files_from(chosen)
    try:
        outcome = transfer.copy(
            source,
            staged,
            source_site=site,
            purpose="retrieval",
            run_id=run["run_id"],
            project=resolved["project_key"],
            seal_number=run["current_seal_number"],
            selection_digest=selection_digest,
            files=paths,
            yes_large=yes_large,
            takeover=takeover,
            defer_final=True,
        )
    except Exception:
        _rmdir_if_empty(workspace)
        raise
    try:
        receipt = checked_receipt(
            transfer,
            outcome,
            chosen,
            source=source,
            destination=staged,
            account=run["account"],
            hostnames=resolved["submission"]["hostnames"],
            end="source",
            selection=paths,
        )
    except LedgerError as exc:
        if exc.code == "transfer_verification_failed":
            if staged.is_dir() and not staged.is_symlink():
                stage._remove_tree(str(staged))
            else:
                staged.unlink(missing_ok=True)
            transfer.finalize(outcome["ledger_request_id"], exc.code)
            _rmdir_if_empty(workspace)
            exc.details.update(attempt=outcome.get("attempt"))
        raise
    if staged.is_symlink() or not staged.is_dir():
        if not os.path.lexists(destination):
            _rmdir_if_empty(workspace)
            transfer.finalize(outcome["ledger_request_id"], "transfer_reply_unknown")
        raise LedgerError("transfer_reply_unknown", "transfer copy is missing at its private destination")
    checkpoint("transfer.compared")
    write_metadata(staged, receipt)
    try:
        stage._rename_no_replace(str(staged), str(destination))
    except OSError as exc:
        if exc.errno in (errno.EEXIST, errno.ENOTEMPTY):
            raise LedgerError("destination_exists", f"retrieval destination already exists: {destination}") from exc
        raise
    _rmdir_if_empty(workspace)
    checkpoint("fetch.renamed")
    return {**outcome, "status": "retrieved", "receipt": receipt}
