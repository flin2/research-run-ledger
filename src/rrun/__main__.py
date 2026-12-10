# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run the ResearchRunLedger command-line entry point."""

import sys

from .cli import main


if __name__ == "__main__":
    sys.exit(main())
