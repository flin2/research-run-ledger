# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store-wide event pages and resumable streams."""

import math
import signal
import sys
import time
from typing import Any, Callable

from rrun.codes import LedgerError, to_tool_error
from rrun.commands.reads import _query, read_query
from rrun.common.output import ToolError, envelope, error_object, render_result, write_event, write_line


def page(args: Any) -> dict:
    return _query(args, "events.since", {"cursor": args.since, "limit": args.limit})


class _Stop(BaseException):
    def __init__(self, signum: int):
        self.signum = signum


def follow(args: Any) -> int:
    cursor = args.since
    previous = {}
    emitting = False
    pending = None

    def stop(signum: int, frame: Any) -> None:
        nonlocal pending
        if emitting:
            pending = signum
        else:
            raise _Stop(signum)

    try:
        if not math.isfinite(args.interval) or args.interval <= 0:
            raise ToolError("usage", "interval must be positive and finite", exit_class="usage")
        if args.timeout is not None and (not math.isfinite(args.timeout) or args.timeout < 0):
            raise ToolError("usage", "timeout must be nonnegative and finite", exit_class="usage")
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.signal(sig, stop)
        deadline = None if args.timeout is None else time.monotonic() + args.timeout
        query = read_query(args)
        while True:
            result = query("events.since", {"cursor": cursor, "limit": args.limit})
            for item in result["items"]:
                emitting = True
                try:
                    write_event(sys.stdout, "ledger.event", **item)
                    cursor = item["cursor"]
                finally:
                    emitting = False
                if pending is not None:
                    raise _Stop(pending)
            if deadline is not None and time.monotonic() >= deadline:
                break
            if len(result["items"]) == args.limit:
                continue
            delay = args.interval if deadline is None else min(args.interval, max(0, deadline - time.monotonic()))
            time.sleep(delay)
        write_line(sys.stdout, envelope(result={"next_cursor": cursor}))
        return 0
    except _Stop as exc:
        error = {
            "code": "interrupted",
            "message": "interrupted by " + signal.Signals(exc.signum).name,
            "retry": True,
            "fix": None,
        }
        write_line(sys.stdout, envelope(result={"next_cursor": cursor}, error=error))
        return 128 + exc.signum
    except (LedgerError, ToolError) as exc:
        error = to_tool_error(exc) if isinstance(exc, LedgerError) else exc
        write_line(sys.stdout, envelope(result={"next_cursor": cursor}, error=error_object(error)))
        from rrun.common.output import exit_code

        return exit_code(error.exit_class)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def add_commands(subparsers: Any, options: Callable[[Any], None]) -> None:
    parser = subparsers.add_parser(
        "events", help="Read the event feed", epilog="rrun events -n 10\nrrun events --follow --timeout 60"
    )
    options(parser)
    parser.add_argument("--since")
    parser.add_argument("--follow", action="store_true")
    parser.add_argument("--interval", type=float, default=2)
    parser.add_argument("--timeout", type=float)
    parser.add_argument("-n", "--limit", type=int, default=50)
    parser.set_defaults(handler=page, renderer=render_result)
