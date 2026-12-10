# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""HTML report rendering."""

from html.parser import HTMLParser

from rrun.model.report import render_report


def test_page_is_self_contained_and_escapes_values():
    show = {
        "run": {"run_id": "run1", "label": '<b>&"'},
        "headline": "succeeded",
        "headline_reason": None,
        "facts": {
            "launch": "submitted",
            "jobs": "succeeded",
            "outputs": "sealed",
            "retrieval": "complete",
            "site_data": "present",
        },
        "seal": {"digest": "digest123", "unmet_patterns": ['<b>&"']},
    }
    show["retrievals"] = [{"problems": [{"path": "output/missing", "problem": "missing"}]}]
    page = render_report(show, [], [{"field": "status", "new_value": "fresh"}])
    HTMLParser().feed(page)
    assert all(value not in page.lower() for value in ("http:", "https:", "//", "<script"))
    assert "succeeded" in page and "digest123" in page
    assert "output/missing" in page and "fresh" in page
    assert "&lt;b&gt;&amp;&quot;" in page and '<b>&"' not in page
