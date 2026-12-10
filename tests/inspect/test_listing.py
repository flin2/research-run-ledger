# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Endpoint listing bounds and containment."""

import pytest

from rrun.endpoint import listing
from rrun.endpoint.server import OpError


def test_tail_incremental_and_grep(tmp_path):
    (tmp_path / "log").write_text("one\nerror two\nthree\n")
    args = {"root": str(tmp_path), "path": "log"}
    assert listing.tail({**args, "lines": 2}, None)["text"] == "error two\nthree\n"
    assert listing.tail({**args, "grep": "error"}, None)["text"] == "error two\n"
    assert listing.incremental({**args, "offset": 4, "bytes": 5}, None)["text"] == "error"


def test_containment_and_size_cap(tmp_path):
    (tmp_path / "file").write_text("12345")
    assert listing.cat({"root": str(tmp_path), "path": str(tmp_path / "file")}, None)["text"] == "12345"
    args = {"root": str(tmp_path), "path": "file", "bytes": 4}
    with pytest.raises(OpError, match="cap"):
        listing.cat(args, None)
    with pytest.raises(OpError, match="escapes"):
        listing.cat({"root": str(tmp_path), "path": "../elsewhere"}, None)
    (tmp_path / "link").symlink_to(tmp_path.parent)
    with pytest.raises(OpError, match="escapes"):
        listing.listing({"root": str(tmp_path), "path": "link"}, None)


def test_listing_is_bounded(tmp_path):
    for index in range(1001):
        (tmp_path / str(index)).touch()
    result = listing.listing({"root": str(tmp_path)}, None)
    assert result["truncated"]
    assert len(result["items"]) == listing.MAX_ENTRIES
