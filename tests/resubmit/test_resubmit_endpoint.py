# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Retry receipts recover uncertain scheduler submissions."""

from types import SimpleNamespace

import pytest

from rrun.endpoint import submit
from rrun.endpoint.server import OpError


def test_started_retry_recovers_and_reuses_receipt(tmp_path, monkeypatch):
    (tmp_path / "state").mkdir()
    job = {
        "name": "rt-abcdef",
        "argv": ["sbatch", "script"],
        "after": {},
        "array": True,
        "user": "test",
        "since": "2026-01-01",
        "direct_job_id": None,
        "allocation": {"cpus": 1},
    }
    args = {
        "run_dir": str(tmp_path),
        "number": 1,
        "intent": {"run_id": "project/run", "token": "a" * 32, "driver": "slurm", "jobs": [job]},
        "scripts": {job["name"]: "#!/bin/bash\n"},
        "commands": {},
    }
    calls = []

    def run(argv, **_):
        calls.append(argv)
        return 1, "", "lost reply"

    monkeypatch.setattr(submit, "_run", run)
    monkeypatch.setattr(submit, "_find", lambda *args: (None, "accounting unavailable"))
    monkeypatch.setattr(submit, "_allocation", lambda *args: {"cpus": 1})
    ctx = SimpleNamespace(checkpoint=lambda _: None)
    first = submit.submit_retry(args, ctx)
    assert first["status"] == "unknown"
    monkeypatch.setattr(submit, "_find", lambda *args: ("123", None))
    second = submit.submit_retry(args, ctx)
    assert second["ids"] == {job["name"]: "123"}
    assert submit.submit_retry(args, ctx) == second
    assert len(calls) == 1
    assert (tmp_path / "state" / "resubmit.1.rt-abcdef.id").read_text() == "123\n"

    # A client that registered the next batch comes only after the run was abandoned and checked.
    (tmp_path / "state" / submit.CLAIM).write_bytes(submit.EXCLUDED)
    with pytest.raises(OpError, match="abandoned"):
        submit.submit_retry({**args, "number": 2}, ctx)
    assert len(calls) == 1 and not list((tmp_path / "state").glob("resubmit.2.*"))
