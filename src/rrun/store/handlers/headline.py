# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Record changes to saved run facts and the derived headline transactionally."""

from rrun.store.queries import run_headline


def run_facts(row):
    """Return the saved facts in the shape used by run.show."""
    return {
        "launch": row["launch_state"],
        "jobs": row["jobs_state"],
        "outputs": {
            "state": row["outputs_state"],
            "digest": row["current_seal_digest"],
            "expectations": row["expectations_state"],
        },
        "retrieval": {"state": row["retrieval_state"], "seal_digest": row["retrieval_seal_digest"]},
        "site_data": row["site_data_state"],
    }


def snapshot(ctx, run_id):
    return ctx.connection.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()


def current(ctx, run_id):
    row = snapshot(ctx, run_id)
    return run_headline(dict(row))[0] if row is not None else None


def _fields(row):
    for field, value in run_facts(row).items():
        if isinstance(value, dict):
            for name, leaf in value.items():
                yield field + "." + name, leaf
        else:
            yield field, value


def _emit_facts(ctx, old, new):
    before = {} if old is None else dict(_fields(old))
    for field, value in _fields(new):
        if field not in before or before[field] != value:
            ctx.event(kind="run.fact", run_id=new["run_id"], field=field, old=before.get(field), new=value)


def registered(ctx, run_id):
    _emit_facts(ctx, None, snapshot(ctx, run_id))


def changed(ctx, *before):
    """Append fact events after every headline event in this write."""
    after = []
    for old in before:
        run_id = old["run_id"]
        new = snapshot(ctx, run_id)
        old_headline = run_headline(dict(old))[0]
        new_headline = run_headline(dict(new))[0]
        if old_headline != new_headline:
            ctx.event(kind="run.headline", run_id=run_id, field="headline", old=old_headline, new=new_headline)
        after.append(new)
    for old, new in zip(before, after):
        _emit_facts(ctx, old, new)
