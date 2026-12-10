# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Effective kind policy read operation."""

from typing import Any

from rrun.codes import LedgerError


def effective(ctx: Any, args: dict[str, Any]) -> dict[str, object]:
    """Return all kind policies, or one named effective policy."""
    if set(args) - {"kind"}:
        raise ValueError("kinds.effective accepts only the optional kind field")
    kinds = ctx.config.effective_kinds()
    if "kind" not in args:
        return {"kinds": kinds}
    name = args["kind"]
    if not isinstance(name, str) or not name:
        raise ValueError("kind must be a nonempty string")
    if name not in kinds:
        raise LedgerError("bad_request", "unknown run kind {!r}".format(name), kind=name)
    return {"kind": name, **kinds[name]}
