# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import pytest

from rrun.codes import LedgerError
from rrun.commands.submit import kind_policy


class KindStore:
    def __init__(self, required):
        self.required = required
        self.calls = []

    def query(self, op, args):
        self.calls.append((op, args))
        return {
            "ok": True,
            "result": {"kind": args["kind"], "expect_required": self.required, "suggest_clean_after_days": 30},
        }


def test_kind_policy_from_store():
    store = KindStore(True)
    policy = kind_policy(store, {"kind": "production", "expect": ["output/x"]})
    assert store.calls == [("kinds.effective", {"kind": "production"})]
    assert policy["expect_required"] is True
    assert policy["suggest_clean_after_days"] == 30


def test_required_expectation_refused_with_kind_and_flag():
    with pytest.raises(LedgerError, match="production.*--expect") as exc:
        kind_policy(KindStore(True), {"kind": "production", "expect": []})
    assert exc.value.code == "expect_required"


def test_optional_expectation():
    assert not kind_policy(KindStore(False), {"kind": "trial", "expect": []})["expect_required"]
