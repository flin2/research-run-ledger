# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

from datetime import date, timedelta

from rrun.store.backup import retention_plan


def test_two_years_dailies():
    start = date(2024, 1, 1)
    days = [start + timedelta(days=i) for i in range(731)]
    rows = [{"name": day.isoformat(), "created_at": day.isoformat() + "T00:00:00.000000Z"} for day in days]
    today = days[-1]
    policy = {"daily": 31, "weekly_months": 6, "monthly": "all"}
    retained = []
    for day, row in zip(days, rows):
        retained.append(row)
        deleted = set(retention_plan(retained, day, policy))
        retained = [item for item in retained if item["name"] not in deleted]
    kept = {date.fromisoformat(row["name"]) for row in retained}
    weeks = {}
    months = {}
    for day in days:
        weeks.setdefault(day.isocalendar()[:2], day)
        months.setdefault((day.year, day.month), day)
    expected = {day for day in days if (today - day).days < 31}
    expected.update(day for day in weeks.values() if day >= date(2025, 6, 30))
    expected.update(months.values())
    assert kept == expected


def test_zero_keeps_newest():
    rows = [{"name": "one", "created_at": "2024-01-01T00:00:00.000000Z"}]
    assert retention_plan(rows, date(2026, 1, 1), {"daily": 0, "weekly_months": 0, "monthly": "0"}) == []
