# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Tests for the mover choice shared by placement and retrieval."""

from types import SimpleNamespace

import pytest

from rrun.codes import LedgerError
from rrun.common.sites import ABSENT
from rrun.mover.base import select_mover


@pytest.mark.parametrize(
    ("size", "limit", "command", "choice"),
    [
        (100, ABSENT, ABSENT, "builtin"),
        (10, 10, ABSENT, "builtin"),
        (11, 10, ["hopcopy"], "transfer"),
        (0, 0, ABSENT, "builtin"),
    ],
)
def test_choice(size, limit, command, choice):
    site = SimpleNamespace(tables={"transfer": {"direct_max_bytes": limit}})
    config = SimpleNamespace(values={"transfer": {"command": command}})
    assert select_mover(size, site, config) == choice


def test_limit_refuses_without_transfer_command():
    site = SimpleNamespace(tables={"transfer": {"direct_max_bytes": 0}})
    config = SimpleNamespace(values={"transfer": {"command": ABSENT}})
    with pytest.raises(LedgerError) as raised:
        select_mover(1, site, config)
    assert raised.value.code == "transfer_needed"
    assert raised.value.exit_class == 3
    assert "transfer.direct_max_bytes" in raised.value.message
    assert "transfer.command" in raised.value.message


@pytest.mark.parametrize("size", [-1, True, 1.5])
def test_invalid_size_rejected(size):
    with pytest.raises(ValueError):
        select_mover(size, None, None)
