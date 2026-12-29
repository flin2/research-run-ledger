# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Choose the mover before creating any destination or staging files."""

from typing import Literal

from rrun.codes import LedgerError
from rrun.common.config import Config
from rrun.common.sites import ABSENT, Site


def select_mover(payload_bytes: int, site: Site, config: Config) -> Literal["builtin", "transfer"]:
    """Select the copy mechanism using the payload size and effective settings."""
    if type(payload_bytes) is not int or payload_bytes < 0:
        raise ValueError("payload_bytes must be a nonnegative integer")
    limit = site.tables["transfer"]["direct_max_bytes"]
    command = config.values["transfer"]["command"]
    if limit is not ABSENT and payload_bytes > limit:
        if command is ABSENT:
            raise LedgerError(
                "transfer_needed",
                (
                    "payload of {} bytes exceeds site transfer.direct_max_bytes {}; "
                    "configure transfer.command in config.toml or adjust the site limit"
                ).format(payload_bytes, limit),
            )
        # Without a route of its own the copy would log in as the site's own account.
        account = getattr(site, "account", None)
        if account is not None and any(
            item["user"] == account and item["transfer_site"] is ABSENT for item in site.tables["account"]
        ):
            raise LedgerError(
                "transfer_needed",
                (
                    "payload of {} bytes exceeds site transfer.direct_max_bytes {}, and account {!r} "
                    "has no transfer_site; set transfer_site in its [[account]] entry"
                ).format(payload_bytes, limit, account),
                fix=str(site.path),
            )
        return "transfer"
    return "builtin"
