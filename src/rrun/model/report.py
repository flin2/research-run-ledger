# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Render saved run evidence as a standalone HTML page."""

from html import escape
import json


def _value(value):
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False, sort_keys=True)
    return escape("" if value is None else str(value), quote=True)


def _table(rows, columns):
    if not rows:
        return "<p>None recorded.</p>"
    header = "".join('<th scope="col">{}</th>'.format(_value(title)) for _, title in columns)
    body = "".join(
        "<tr>" + "".join("<td>{}</td>".format(_value(row.get(key))) for key, _ in columns) + "</tr>" for row in rows
    )
    return '<div class="table"><table><thead><tr>' + header + "</tr></thead><tbody>" + body + "</tbody></table></div>"


def render_report(show, jobs, events):
    """Render a run.show result and all pages of jobs and events."""
    run = show["run"]
    title = "Run " + str(run.get("label") or run["run_id"])
    sections = [
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        "<title>{}</title><style>body{{font:1rem sans-serif;max-width:90rem;margin:2rem auto;padding:0 1rem;}}"
        "table{{border-collapse:collapse;width:100%;}}th,td{{border:1px solid #777;padding:.4rem;text-align:left;"
        "vertical-align:top;overflow-wrap:anywhere;}}.table{{overflow-x:auto;}}"
        "section{{margin:2rem 0;}}</style></head><body>"
        "<h1>{}</h1><p>Headline: <strong>{}</strong> {}</p>".format(
            _value(title), _value(title), _value(show["headline"]), _value(show.get("headline_reason"))
        )
    ]
    if "ledger" in show:
        sections.append("<p>Ledger: {}</p>".format(_value(show["ledger"])))
    for row in show.get("skipped", []):
        sections.append("<p>Skipped ledger {}: {}</p>".format(_value(row["ledger"]), _value(row["message"])))
    sections.append(
        "<section><h2>Facts</h2>"
        + _table([{"fact": k, "value": v} for k, v in show["facts"].items()], [("fact", "Fact"), ("value", "Value")])
        + "</section>"
    )
    sections.append(
        "<section><h2>Jobs and tasks</h2>"
        + _table(
            jobs,
            [
                ("record_type", "Type"),
                ("job_name", "Job"),
                ("task_index", "Task"),
                ("outcome", "Outcome"),
                ("state_word", "Scheduler state"),
                ("exit_status", "Exit status"),
                ("exit_signal", "Signal"),
                ("exit_receipt", "Exit receipt"),
                ("restart_number", "Restart"),
                ("evidence_note", "Evidence"),
            ],
        )
        + "</section>"
    )
    sections.append(
        "<section><h2>Resources</h2>"
        + _table(
            show.get("resources", []),
            [
                ("job_name", "Job"),
                ("canonical_key", "Resource"),
                ("requested_value", "Requested"),
                ("accepted_value", "Accepted"),
            ],
        )
        + "</section>"
    )
    sections.append(
        "<section><h2>Usage</h2>"
        + _table(
            show.get("usage", []),
            [
                ("job_name", "Job"),
                ("task_index", "Task"),
                ("elapsed", "Elapsed"),
                ("cpu_time", "CPU time"),
                ("peak_memory", "Peak memory"),
            ],
        )
        + "</section>"
    )
    seal = show.get("seal")
    sections.append(
        "<section><h2>Current seal</h2>"
        + _table(
            [{"field": k, "value": v} for k, v in seal.items()] if seal else [],
            [("field", "Field"), ("value", "Value")],
        )
        + "</section>"
    )
    sections.append(
        "<section><h2>Retrievals</h2>"
        + _table(
            show.get("retrievals", []),
            [
                ("kind", "Kind"),
                ("destination_path", "Destination"),
                ("at", "Time"),
                ("seal_number", "Seal"),
                ("problems", "Problem paths"),
            ],
        )
        + "</section>"
    )
    sections.append(
        "<section><h2>Events</h2>"
        + _table(
            events,
            [
                ("cursor", "Cursor"),
                ("kind", "Kind"),
                ("at", "Time"),
                ("field", "Field"),
                ("old_value", "Old value"),
                ("new_value", "New value"),
                ("detail_json", "Details"),
            ],
        )
        + "</section></body></html>\n"
    )
    return "".join(sections)
