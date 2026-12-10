# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Check and reserve release of a client's retained manifest."""

import re

from rrun.store.offdisk import qualifying_copies
from rrun.store.protocol import validate_digest


def _identity(digest, state_id, client_id, host_id):
    if not isinstance(state_id, str) or re.fullmatch(r"[0-9a-f]{32}", state_id) is None:
        raise ValueError("invalid state directory identity")
    return ("client_retained", "state:{}/{}".format(state_id, digest), host_id, client_id)


def _active(db, digest, identity):
    return db.execute(
        "SELECT copy_id FROM manifest_copies WHERE digest = ? AND location_kind = ? AND location = ? "
        "AND host_id IS ? AND client_id = ? AND released_at IS NULL",
        (digest, *identity),
    ).fetchone()


def check(ctx, args):
    """Report which held digests have a qualifying backup target copy."""
    if set(args) != {"digests", "client_id", "host_id", "state_id"} or not isinstance(args["digests"], list):
        raise ValueError("invalid manifest release check")
    if not isinstance(args["client_id"], str) or not args["client_id"]:
        raise ValueError("invalid client identity")
    if args["host_id"] is not None and not isinstance(args["host_id"], str):
        raise ValueError("invalid host identity")
    result = {}
    for digest in args["digests"]:
        digest = validate_digest(digest)
        identity = _identity(digest, args["state_id"], args["client_id"], args["host_id"])
        result[digest] = bool(_active(ctx.connection, digest, identity)) and bool(
            qualifying_copies(ctx.connection, ctx.config, digest, backup_only=True)
        )
    return {"eligible": result}


def release(ctx, args):
    """Reserve release atomically with the check, before client deletion."""
    if set(args) != {"digest", "state_id"}:
        raise ValueError("manifest.release requires digest")
    digest = validate_digest(args["digest"])
    client = ctx.request["client"]
    identity = _identity(digest, args["state_id"], client["client_id"], client["host_id"])
    row = _active(ctx.connection, digest, identity)
    if not row:
        return {"released": False}
    if "replay" not in ctx.request and not qualifying_copies(ctx.connection, ctx.config, digest, backup_only=True):
        return {"released": False}
    ctx.connection.execute(
        "UPDATE manifest_copies SET released_at = ? WHERE digest = ? AND location_kind = 'client_retained' "
        "AND location = ? AND released_at IS NULL",
        (ctx.at, digest, identity[1]),
    )
    return {"released": True}
