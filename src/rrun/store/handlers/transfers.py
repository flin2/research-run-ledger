# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Transactional ownership and lifecycle of transfer requests."""

import uuid

from rrun.codes import LedgerError
from rrun.store.protocol import validate_digest


_KEY = {"run_id", "purpose", "seal_number", "selection_digest"}
_CREATE = _KEY | {"source_path", "destination_path", "transfer_request_id"}


def _text(value, name):
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        raise ValueError(name + " must be nonempty text")


def _key(args):
    _text(args["run_id"], "run_id")
    purpose = args["purpose"]
    seal = args["seal_number"]
    selection = args["selection_digest"]
    if purpose == "snapshot":
        if seal is not None or selection is not None:
            raise ValueError("snapshot cannot name a seal or selection")
    elif purpose == "retrieval":
        if type(seal) is not int or seal < 1:
            raise ValueError("retrieval requires a positive seal number")
        if selection is not None:
            validate_digest(selection)
    else:
        raise ValueError("unknown transfer purpose")


def _open(ctx, args):
    return ctx.connection.execute(
        "SELECT * FROM transfer_requests WHERE run_id=? AND purpose=? AND seal_number IS ? "
        "AND selection_digest IS ? AND final_at IS NULL AND superseded_by IS NULL",
        tuple(args[k] for k in ("run_id", "purpose", "seal_number", "selection_digest")),
    ).fetchone()


def _owned(ctx, row):
    if row["issuing_client_id"] != ctx.request["client"]["client_id"]:
        raise LedgerError(
            "transfer_elsewhere",
            "transfer belongs to client {} on host {}; request {}, attempt {}".format(
                row["issuing_client_id"], row["host_id"], row["transfer_request_id"], row["attempt_id"]
            ),
            host_id=row["host_id"],
            client_id=row["issuing_client_id"],
            transfer_request_id=row["transfer_request_id"],
            attempt_id=row["attempt_id"],
        )


def read(ctx, args):
    if set(args) != _KEY:
        raise ValueError("transfer.open requires the transfer key")
    _key(args)
    row = _open(ctx, args)
    return {"request": dict(row) if row is not None else None}


def _create(ctx, args):
    try:
        if str(uuid.UUID(args["transfer_request_id"])) != args["transfer_request_id"]:
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        raise ValueError("transfer_request_id must be a canonical UUID") from None
    for name in ("source_path", "destination_path"):
        _text(args[name], name)
    client = ctx.request["client"]
    ctx.connection.execute(
        "INSERT INTO transfer_requests (transfer_request_id,run_id,purpose,seal_number,selection_digest,"
        "source_path,destination_path,issuing_client_id,host_id,created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
        tuple(
            args[k]
            for k in (
                "transfer_request_id",
                "run_id",
                "purpose",
                "seal_number",
                "selection_digest",
                "source_path",
                "destination_path",
            )
        )
        + (client["client_id"], client["host_id"], ctx.at),
    )
    return ctx.connection.execute(
        "SELECT * FROM transfer_requests WHERE transfer_request_id=?", (args["transfer_request_id"],)
    ).fetchone()


def request(ctx, args):
    if set(args) != _CREATE:
        raise ValueError("transfer.request has invalid fields")
    _key(args)
    row = _open(ctx, args)
    if row is not None:
        _owned(ctx, row)
        if any(row[k] != args[k] for k in ("source_path", "destination_path")):
            raise LedgerError(
                "transfer_paths_differ",
                f"open transfer request {row['transfer_request_id']} uses "
                f"{row['source_path']!r} to {row['destination_path']!r}",
                transfer_request_id=row["transfer_request_id"],
                source_path=row["source_path"],
                destination_path=row["destination_path"],
            )
        return {"request": dict(row), "created": False}
    row = _create(ctx, args)
    return {"request": dict(row), "created": True}


def takeover(ctx, args):
    if set(args) - {"expected_request_id"} != _CREATE | {"reason"}:
        raise ValueError("transfer.takeover has invalid fields")
    _key(args)
    _text(args["reason"], "reason")
    old = _open(ctx, args)
    if old is None:
        raise ValueError("no open transfer to take over")
    if "expected_request_id" in args and args["expected_request_id"] != old["transfer_request_id"]:
        _owned(ctx, old)
        raise ValueError("the open transfer changed before takeover")
    new = _create(ctx, args)
    ctx.connection.execute(
        "UPDATE transfer_requests SET superseded_by=? WHERE transfer_request_id=?",
        (new["transfer_request_id"], old["transfer_request_id"]),
    )
    ctx.event(
        kind="transfer.takeover",
        run_id=args["run_id"],
        old=old["transfer_request_id"],
        new=new["transfer_request_id"],
        detail={"reason": args["reason"], "previous_client_id": old["issuing_client_id"]},
    )
    return {"request": dict(new), "superseded": old["transfer_request_id"]}


def _row(ctx, args, fields):
    if set(args) != fields:
        raise ValueError("invalid transfer operation fields")
    row = ctx.connection.execute(
        "SELECT * FROM transfer_requests WHERE transfer_request_id=?", (args["transfer_request_id"],)
    ).fetchone()
    if row is None:
        raise LedgerError("dependency_missing", "transfer request is not registered")
    _owned(ctx, row)
    return row


def attempt(ctx, args):
    row = _row(ctx, args, {"transfer_request_id", "attempt_id"})
    _text(args["attempt_id"], "attempt_id")
    if row["attempt_id"] == args["attempt_id"]:
        return {"request": dict(row)}
    if row["final_at"] is not None or row["attempt_id"] is not None:
        raise ValueError("transfer attempt is already final or differs")
    ctx.connection.execute(
        "UPDATE transfer_requests SET attempt_id=? WHERE transfer_request_id=?",
        (args["attempt_id"], args["transfer_request_id"]),
    )
    return {
        "request": dict(
            ctx.connection.execute(
                "SELECT * FROM transfer_requests WHERE transfer_request_id=?", (args["transfer_request_id"],)
            ).fetchone()
        )
    }


def final(ctx, args):
    row = _row(ctx, args, {"transfer_request_id", "outcome"})
    _text(args["outcome"], "outcome")
    if row["final_at"] is not None:
        if row["outcome"] != args["outcome"]:
            raise ValueError("transfer already has a different final outcome")
    else:
        ctx.connection.execute(
            "UPDATE transfer_requests SET outcome=?, final_at=? WHERE transfer_request_id=?",
            (args["outcome"], ctx.at, args["transfer_request_id"]),
        )
    return {
        "request": dict(
            ctx.connection.execute(
                "SELECT * FROM transfer_requests WHERE transfer_request_id=?", (args["transfer_request_id"],)
            ).fetchone()
        )
    }
