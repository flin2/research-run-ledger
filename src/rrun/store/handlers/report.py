# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Read report evidence that is not exposed by run.show."""

from rrun.store.queries import inspection_run


def read(ctx, args):
    if set(args) != {"handle"}:
        raise ValueError("run.report requires handle")
    db = ctx.connection
    run = inspection_run(db, args["handle"])
    run_id = run["run_id"]
    row = db.execute(
        "SELECT * FROM seals WHERE run_id=? AND seal_number=?", (run_id, run["current_seal_number"])
    ).fetchone()
    seal = dict(row) if row else None
    if seal is not None:
        seal["unmet_patterns"] = [
            item["pattern"]
            for item in db.execute(
                "SELECT pattern FROM seal_unmet_patterns WHERE run_id=? AND seal_number=? ORDER BY ordinal",
                (run_id, seal["seal_number"]),
            )
        ]
    retrievals = [
        dict(item)
        for item in db.execute("SELECT * FROM retrievals WHERE run_id=? ORDER BY at, retrieval_id", (run_id,))
    ]
    for retrieval in retrievals:
        retrieval["problems"] = [
            dict(item)
            for item in db.execute(
                "SELECT path, problem FROM retrieval_problems WHERE retrieval_id=? ORDER BY path, problem",
                (retrieval["retrieval_id"],),
            )
        ]
    return {"seal": seal, "retrievals": retrievals}
