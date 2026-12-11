# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for frozen project, run, job-reference and snapshot identifiers."""

from datetime import datetime, timedelta, timezone

import pytest

from rrun import codes
from rrun.model import ids


def test_project_keys_ids_and_run_id(monkeypatch):
    assert ids.suggest_project_key("My Project (v2)!") == "my-project-v2"
    assert ids.is_project_key("a1")
    assert not ids.is_project_key("a")
    for invalid in ("Upper", "a_1", "a-", "a--b", "1start", "a" * 41):
        with pytest.raises(codes.LedgerError) as error:
            ids.validate_project_key(invalid)
        assert error.value.code == "invalid_project_key"

    monkeypatch.setattr(ids.secrets, "token_hex", lambda size: "f" * (size * 2))
    assert ids.new_project_id() == "f" * 32
    when = datetime(2026, 10, 5, 14, 3, 59, tzinfo=timezone(timedelta(hours=8)))
    assert ids.make_runname(when) == "20261005T0603Z-ffffffffffff"
    runname = ids.make_runname(when, "0a1b2c3d4e5f")
    assert runname == "20261005T0603Z-0a1b2c3d4e5f"
    for valid_runname in (runname, "20261005T0603Z-0a1b2c"):
        assert ids.parse_run_id("example/" + valid_runname) == ("example", valid_runname)
    with pytest.raises(ValueError):
        ids.make_runname(when, "0a1b2c")
    with pytest.raises(ValueError):
        ids.make_runname(datetime(2026, 10, 5, 14, 3), "0a1b2c3d4e5f")
    for invalid_runname in ("20261305T0603Z-0a1b2c", "20261005T0603Z-0a1b2c3"):
        with pytest.raises(ValueError):
            ids.parse_run_id("example/" + invalid_runname)


def test_parse_job_refs_and_snapshot_names():
    assert ids.parse_job_ref("cluster1:123.server[4]", {"cluster1"}) == (
        "cluster1",
        "123.server[4]",
    )
    assert ids.parse_job_ref("other:123", {"cluster1"}) is None
    assert ids.parse_job_ref(r"C:\\runs\\job", {"cluster1"}) is None
    assert ids.parse_job_ref("https://example.test/job", {"cluster1"}) is None
    assert ids.parse_job_ref("cluster1:", {"cluster1"}) is None
    assert ids.parse_job_ref("cluster1:12 34", {"cluster1"}) is None

    commit = "a" * 40
    digest = "b" * 64
    assert ids.snapshot_name(commit, digest) == "a" * 12 + "-" + "b" * 12
    assert ids.snapshot_name("c" * 64, digest).startswith("c" * 12)
    with pytest.raises(ValueError):
        ids.snapshot_name("A" * 40, digest)
