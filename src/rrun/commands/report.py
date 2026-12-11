# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Generate a self-contained report from saved state."""

from rrun.commands.reads import report_run
from rrun.common.output import ToolError, render_result
from rrun.model.report import render_report


def _all_pages(query, operation, handle):
    items = []
    cursor = None
    while True:
        page = query(operation, {"handle": handle, "cursor": cursor, "limit": 1000})
        items.extend(page["items"])
        cursor = page["cursor"]
        if cursor is None:
            return items


def report(args):
    if args.json and not args.output:
        raise ToolError("usage", "--json requires --output for report", exit_class="usage")
    query, show, status = report_run(args)
    handle = show["run"]["run_id"]
    details = query("run.report", {"handle": handle})
    page = render_report(
        {**show, **details, **status}, _all_pages(query, "run.jobs", handle), _all_pages(query, "run.events", handle)
    )
    if not args.output:
        return page
    data = page.encode("utf-8")
    try:
        with open(args.output, "xb") as stream:
            stream.write(data)
    except FileExistsError as exc:
        raise ToolError(
            "report_output_exists", "report output already exists: {}".format(args.output), exit_class="refused"
        ) from exc
    except OSError as exc:
        raise ToolError(
            "report_output_failed", "cannot write report output: {}".format(exc), exit_class="failed"
        ) from exc
    return {"path": args.output, "bytes": len(data), **status}


def _render(result):
    return result if isinstance(result, str) else render_result(result)


def add_commands(subparsers, options):
    parser = subparsers.add_parser(
        "report", help="Render a saved run as HTML", epilog="rrun report ./hello --html --output run-report.html"
    )
    options(parser)
    parser.add_argument("run")
    parser.add_argument("--html", required=True, action="store_true")
    parser.add_argument("--output", metavar="FILE")
    parser.set_defaults(handler=report, renderer=_render)
