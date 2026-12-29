# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Select and retrieve sealed run outputs."""

import hashlib
import json
import os
from pathlib import Path

from rrun.codes import LedgerError
from rrun.model.manifest import subset
from rrun.model.outcome import PatternError, match_pattern, validate_pattern
from rrun.mover.base import select_mover


def selection(entries, patterns):
    """Return the manifest subset, its selection digest and selected byte count."""
    if patterns is None:
        chosen = subset(entries, (entry["path"] for entry in entries))
        digest = None
    else:
        try:
            patterns = [validate_pattern(pattern) for pattern in patterns]
        except PatternError as exc:
            raise LedgerError("fetch_pattern_invalid", str(exc)) from exc
        matches = [entry["path"] for entry in entries if any(match_pattern(p, entry["path"]) for p in patterns)]
        if not matches:
            raise LedgerError("fetch_empty", "no sealed paths match the selection")
        chosen = subset(entries, matches)
        paths = sorted(entry["path"] for entry in chosen)
        encoded = json.dumps(paths, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(encoded).hexdigest()
    return chosen, digest, sum(e["size"] for e in chosen if e["type"] == "file")


def destination(root, runname, seal_number, seal_digest, selection_digest):
    """Choose the canonical location, or the seal-specific location when necessary."""
    suffix = ".only-" + selection_digest[:8] if selection_digest is not None else ""
    base = Path(root) / (runname + suffix)
    if not os.path.lexists(base):
        return base
    card = base / "run-card.json"
    if not card.is_file():
        return base
    try:
        data = json.loads(card.read_text(encoding="utf-8"))
        old = data["seal"]
        if not isinstance(old["number"], int) or not isinstance(old["digest"], str):
            raise ValueError("invalid seal")
    except (OSError, ValueError, KeyError, TypeError):
        raise LedgerError("destination_exists", "existing destination has an unreadable run card") from None
    if old["number"] != seal_number or old["digest"] != seal_digest:
        return Path(root) / (runname + "." + seal_digest[:12] + suffix)
    return base


def checked_selection(entries, patterns, site, config):
    """Apply the transfer size gate before creating any destination."""
    chosen, digest, size = selection(entries, patterns)
    mover = select_mover(size, site, config)
    return chosen, digest, size, mover


def _manifest(client, run_id, digest):
    from rrun.commands.admin import _result
    from rrun.model.manifest import manifest_digest

    entries = []
    cursor = None
    while True:
        page = _result(client.query("run.manifest", {"handle": run_id, "cursor": cursor, "limit": 1000}))
        entries.extend(page["items"])
        cursor = page["cursor"]
        if cursor is None:
            break
    if manifest_digest(entries) != digest:
        raise LedgerError("fetch_seal_changed", "seal changed while its manifest was read; retry fetch")
    return entries


def _verified_existing(path, entries):
    from rrun.endpoint import manifest

    if path.is_symlink() or not path.is_dir():
        return False
    try:
        actual = manifest.build_manifest(path)
        metadata = {"run-card.json", "manifest.jsonl.gz"}
        for entry in actual:
            if entry["path"] in metadata and entry["type"] != "file":
                return False
        return [entry for entry in actual if entry["path"] not in metadata] == entries
    except (OSError, manifest.EndpointManifestError):
        return False


def _problems_local(run_directory, entries):
    from rrun.endpoint import manifest
    from rrun.model.manifest import compare

    try:
        actual = manifest.build_manifest(run_directory)
        paths = {entry["path"] for entry in entries}
        missing, _, mismatched = compare(entries, [entry for entry in actual if entry["path"] in paths])
        return [
            {"path": path, "problem": issue}
            for issue, paths in (("missing", missing), ("mismatched", mismatched))
            for path in paths
        ]
    except (OSError, manifest.EndpointManifestError):
        return []


def _existing_card(path, expected):
    """Keep a previously created card, checking its immutable retrieval identity."""
    if path.is_symlink():
        raise LedgerError("destination_exists", "run card is a symlink")
    try:
        old = json.loads(path.read_text(encoding="utf-8"))
        for key in ("schema", "run_id", "project_key", "seal", "retrieval", "snapshot_digest", "repositories"):
            if old[key] != expected[key]:
                raise ValueError("card differs")
    except (OSError, ValueError, KeyError, TypeError):
        raise LedgerError("destination_exists", "existing run card differs from this retrieval") from None
    return old


def fetch(args):
    """Retrieve the current seal and record it only after verified publication."""
    from contextlib import nullcontext

    import rrun.endpoint as endpoint
    from rrun.commands.admin import _result, build_client
    from rrun.common.config import effective_alias
    from rrun.common.output import ToolError, stamp_observed
    from rrun.common.session import endpoint_modules, host_matches, open_site_session
    from rrun.endpoint import manifest
    from rrun.model.card import card_bytes, make_card, write_exclusive
    from rrun.mover.builtin import retrieve
    from rrun.mover import publication
    from rrun.mover.transfer import Transfer
    from rrun.sites.config import load_ledger_config
    from rrun.commands.reads import action_run
    from rrun.sites.project import find_project
    from rrun.sites.tables import load_site_file

    if args.only is None and args.rest is not None:
        raise LedgerError("fetch_rest_invalid", "--rest requires --only")
    takeover = getattr(args, "takeover", None)
    if takeover is not None and not takeover.strip():
        raise LedgerError("transfer_takeover_invalid", "--takeover requires a nonempty reason")
    project = find_project(Path.cwd())
    config = load_ledger_config()
    client = build_client(args, config)
    resolved = action_run(client, args.run, operation="run.submission", config=config)
    run = resolved["run"]
    if project.id != run["project_id"]:
        raise LedgerError("fetch_wrong_project", "the working project does not match this run")
    if run["outputs_state"] != "sealed" or not run["current_seal_digest"]:
        raise LedgerError(
            "fetch_not_sealed", "run is not sealed yet; run rrun wait {} or rrun reconcile".format(run["run_id"])
        )
    number, digest = run["current_seal_number"], run["current_seal_digest"]
    entries = _manifest(client, run["run_id"], digest)
    site = load_site_file(run["site_key"], config=config, account=run["account"])
    selected, selection_digest, size, mover = checked_selection(entries, args.only, site, config)
    kind = "partial" if args.only is not None else "complete"
    rest = (args.rest or "on_site") if kind == "partial" else None
    dest = destination(project.root / project.retrieval_root, run["runname"], number, digest, selection_digest)
    card_path = dest / "run-card.json"
    record = {
        "run_id": run["run_id"],
        "seal_number": number,
        "seal_digest": digest,
        "kind": kind,
        "selection_digest": selection_digest,
        "rest_disposition": rest,
        "destination": str(dest),
        "mover": mover,
        "transfer_attempt": None,
        "transfer_receipt": None,
        "problems": [],
    }
    show = _result(client.query("run.show", {"handle": run["run_id"]}))
    snapshot_attempt = show["transfer_attempt_ids"]["snapshot"] if run["snapshot_mover"] == "transfer" else None

    def new_card(receipt):
        return make_card(
            resolved,
            entries,
            kind=kind,
            selection_digest=selection_digest,
            rest=rest,
            destination=dest,
            mover=mover,
            attempt=None if receipt is None else receipt["attempt"],
            receipt=None if receipt is None else receipt["manifest_sha256"],
            snapshot_attempt=snapshot_attempt,
            # A store one version older sends no such field.
            replaced_by=show.get("replaced_by", []),
        )

    def write_metadata(directory, receipt=None):
        card = new_card(receipt)
        path = directory / "run-card.json"
        if os.path.lexists(path):
            prior = _existing_card(path, card)
            if receipt is not None and any(
                prior.get(key) != card[key] for key in ("transfer_attempt", "transfer_receipt")
            ):
                raise LedgerError("destination_exists", "existing run card has different transfer evidence")
            card = prior
        write_exclusive(directory / "manifest.jsonl.gz", manifest.encode_manifest(entries))
        write_exclusive(path, card_bytes(card))

    transfer_result = None
    reused_request_id = None
    session_context = (
        open_site_session(site, config, package=endpoint.__name__, modules=endpoint_modules(endpoint), ops=["stage"])
        if mover == "builtin"
        else nullcontext()
    )
    with session_context as session:
        if session is not None:
            if run["account"] and run["account"] != session.hello["user"]:
                raise LedgerError("submit_identity_changed", "site account differs from the frozen run account")
            hostnames = resolved["submission"]["hostnames"]
            if hostnames and not host_matches(session.hello["host"], hostnames):
                raise LedgerError("submit_identity_changed", "site hostname differs from the frozen run hostnames")
        try:
            existing = os.path.lexists(dest) and (
                os.path.lexists(card_path) or os.path.lexists(dest / "manifest.jsonl.gz")
            )
            if existing:
                if not _verified_existing(dest, selected):
                    raise LedgerError("destination_exists", "existing retrieval does not match the seal")
                if os.path.lexists(card_path):
                    card = _existing_card(card_path, new_card(None))
                    record.update(mover=card.get("mover", mover), transfer_attempt=card.get("transfer_attempt"))
                    if mover == "transfer" and record["transfer_attempt"]:
                        open_request = _result(
                            client.query(
                                "transfer.open",
                                {
                                    "run_id": run["run_id"],
                                    "purpose": "retrieval",
                                    "seal_number": number,
                                    "selection_digest": selection_digest,
                                },
                            )
                        )["request"]
                        if (
                            open_request is not None
                            and open_request["issuing_client_id"] == client.client_id
                            and open_request["attempt_id"] == record["transfer_attempt"]
                        ):
                            reused_request_id = open_request["transfer_request_id"]
                status = "reused"
            if mover == "transfer" and not existing:
                transfer = Transfer(client, config)
                transfer_result = publication.retrieve(
                    transfer,
                    site=site,
                    resolved=resolved,
                    chosen=selected,
                    selection_digest=selection_digest,
                    destination=dest,
                    yes_large=getattr(args, "yes_large", False),
                    takeover=takeover,
                    write_metadata=write_metadata,
                )
                status = transfer_result["status"]
                record.update(transfer_attempt=transfer_result["attempt"], transfer_receipt=transfer_result["receipt"])
            elif not existing:
                outcome = retrieve(
                    site=site,
                    config=config,
                    session=session,
                    run_directory=run["run_directory"],
                    sealed_manifest=selected,
                    destination=dest,
                    size_checked=True,
                )
                status = outcome["status"]
        except (LedgerError, FileNotFoundError) as exc:
            code = getattr(exc, "code", None)
            if (
                code in ("retrieval_mismatch", "transfer_verification_failed")
                or mover == "builtin"
                and isinstance(exc, FileNotFoundError)
            ):
                details = exc.details if isinstance(exc, LedgerError) else {}
                problems = [
                    {"path": path, "problem": issue}
                    for path, issue in sorted(
                        {
                            (path, issue)
                            for field, issue in (
                                ("missing", "missing"),
                                ("extra", "mismatched"),
                                ("mismatched", "mismatched"),
                            )
                            for path in details.get(field, [])
                            if path and "\0" not in path
                        }
                    )
                ]
                if mover == "builtin" and not problems and effective_alias(site, config).value == "local":
                    problems = _problems_local(run["run_directory"], selected)
                _result(
                    client.write(
                        "retrieval.record",
                        {**record, "kind": "failed", "transfer_attempt": details.get("attempt"), "problems": problems},
                    )
                )
                if code == "transfer_verification_failed":
                    raise
                raise LedgerError(
                    "fetch_verification_failed", "retrieval did not match the sealed manifest", problems=problems
                ) from exc
            raise
    if transfer_result is None:
        write_metadata(dest)
    _result(client.write("retrieval.record", record))
    cleanup_error = None
    if transfer_result is not None:
        transfer.finalize(transfer_result["ledger_request_id"], transfer_result["outcome"])
        cleanup_error = transfer_result.get("cleanup_error")
    elif reused_request_id is not None:
        Transfer(client, config).finalize(reused_request_id, "published")
    result = stamp_observed(
        {
            "run_id": run["run_id"],
            "seal_number": number,
            "seal_digest": digest,
            "kind": kind,
            "destination": str(dest),
            "card_path": str(card_path),
            "files": "reused" if status == "reused" else sum(e["type"] == "file" for e in selected),
            "bytes": "reused" if status == "reused" else size,
            "mover": record["mover"],
        }
    )
    if cleanup_error is not None:
        raise ToolError(**cleanup_error, exit_class="incomplete", result=result)
    if kind == "partial":
        raise LedgerError("fetch_partial", "partial retrieval recorded", result=result)
    return result


def add_commands(commands, options):
    """Register fetch and its selection options."""
    from rrun.common.output import render_result

    parser = commands.add_parser("fetch", help="Retrieve a sealed run", epilog="rrun fetch ./hello")
    options(parser)
    parser.add_argument("run")
    parser.add_argument("--only", action="extend", nargs="+")
    parser.add_argument("--rest", choices=("on_site", "not_needed"))
    parser.add_argument("--yes-large", action="store_true", help="approve a transfer above its confirmation size")
    parser.add_argument("--takeover", metavar="REASON", help="start a new transfer instead of another client's")
    parser.set_defaults(handler=fetch, renderer=render_result)
