# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""The report read returns saved seals and retrieval history."""

import sqlite3
from types import SimpleNamespace

from rrun.store.handlers import report


def test_saved_details(monkeypatch):
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE seals (run_id TEXT, seal_number INTEGER, manifest_digest TEXT,
            file_count INTEGER, byte_total INTEGER);
        CREATE TABLE seal_unmet_patterns (run_id TEXT, seal_number INTEGER, ordinal INTEGER, pattern TEXT);
        CREATE TABLE retrievals (retrieval_id INTEGER, run_id TEXT, seal_number INTEGER, kind TEXT,
            destination_path TEXT, at TEXT);
        CREATE TABLE retrieval_problems (retrieval_id INTEGER, path TEXT, problem TEXT);
        INSERT INTO seals VALUES ('run', 1, 'old', 1, 2), ('run', 2, 'new', 3, 4);
        INSERT INTO seal_unmet_patterns VALUES ('run', 2, 0, 'output/missing');
        INSERT INTO retrievals VALUES (1, 'run', 1, 'complete', '/old', '2026-01-01'),
            (2, 'run', 2, 'failed', '/new', '2026-01-02');
        INSERT INTO retrieval_problems VALUES (2, 'output/missing', 'missing');
    """)
    monkeypatch.setattr(report, "inspection_run", lambda conn, handle: {"run_id": "run", "current_seal_number": 2})
    result = report.read(SimpleNamespace(connection=db), {"handle": "run"})
    assert result["seal"]["manifest_digest"] == "new"
    assert result["seal"]["unmet_patterns"] == ["output/missing"]
    assert [row["destination_path"] for row in result["retrievals"]] == ["/old", "/new"]
    assert result["retrievals"][1]["problems"] == [{"path": "output/missing", "problem": "missing"}]
