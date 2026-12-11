# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Command and follow contracts."""

import json
import os
import signal

import pytest

from rrun.cli import main
from rrun.codes import LedgerError
from rrun.commands import events


def lines(capsys):
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_page(monkeypatch, capsys):
    monkeypatch.setattr(
        events, "_query", lambda args, operation, values: {"items": [], "next_cursor": values["cursor"]}
    )
    assert main(["events", "--since", "abc", "--json"]) == 0
    assert lines(capsys)[0]["result"]["next_cursor"] == "abc"


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_follow_interrupt_and_resume(monkeypatch, capsys, sig):
    records = [{"cursor": str(i), "kind": "changed"} for i in range(1, 4)]
    available = []

    def query(operation, values):
        start = int(values["cursor"] or 0)
        items = [item for item in available if int(item["cursor"]) > start][: values["limit"]]
        return {"items": items, "next_cursor": items[-1]["cursor"] if items else values["cursor"]}

    def sleep(delay):
        if not available:
            available.extend(records[:2])
        else:
            os.kill(os.getpid(), sig)

    monkeypatch.setattr(events, "read_query", lambda args: query)
    monkeypatch.setattr(events.time, "sleep", sleep)
    assert main(["events", "--follow", "--interval", "0.01"]) == 128 + sig
    first = lines(capsys)
    assert [row["cursor"] for row in first[:-1]] == ["1", "2"]
    assert first[-1]["result"]["next_cursor"] == "2"
    available.append(records[2])
    assert main(["events", "--follow", "--since", "2", "--timeout", "0"]) == 0
    second = lines(capsys)
    assert [row["cursor"] for row in second[:-1]] == ["3"]
    assert second[-1]["result"]["next_cursor"] == "3"


def test_follow_unreachable_retains_cursor(monkeypatch, capsys):
    calls = []

    def query(operation, values):
        calls.append(True)
        if len(calls) == 1:
            return {"items": [{"cursor": "one", "kind": "x"}], "next_cursor": "one"}
        raise LedgerError("store_unreachable", "offline")

    monkeypatch.setattr(events, "read_query", lambda args: query)
    monkeypatch.setattr(events.time, "sleep", lambda delay: None)
    assert main(["events", "--follow"]) == 4
    output = lines(capsys)
    assert output[-1]["result"]["next_cursor"] == "one"
    assert output[-1]["error"]["code"] == "store_unreachable"


def test_signal_during_write_keeps_emitted_cursor(monkeypatch, capsys):
    monkeypatch.setattr(
        events, "read_query", lambda args: lambda op, values: {"items": [{"cursor": "one", "kind": "x"}]}
    )
    write = events.write_event

    def write_and_interrupt(*args, **kwargs):
        write(*args, **kwargs)
        os.kill(os.getpid(), signal.SIGINT)

    monkeypatch.setattr(events, "write_event", write_and_interrupt)
    assert main(["events", "--follow"]) == 130
    output = lines(capsys)
    assert output[0]["cursor"] == output[-1]["result"]["next_cursor"] == "one"
