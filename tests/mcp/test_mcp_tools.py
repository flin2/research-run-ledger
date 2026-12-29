# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import pytest

from rrun.commands import reads, wait
from rrun.common.output import ToolError
from rrun.mcp import tools


@pytest.mark.parametrize(
    "name,handler,arguments",
    [
        ("list_runs", "ls", {"site": "cluster1", "limit": 5}),
        ("get_run", "show", {"run": "run1"}),
        ("list_jobs", "show", {"run": "run1", "limit": 4}),
        ("get_watch", "watch_show", {"id": "watch1"}),
    ],
)
def test_reads(monkeypatch, name, handler, arguments):
    monkeypatch.delenv("RRUN_ACTOR", raising=False)

    def fake(args):
        print("discarded")
        return {"actor": args.actor, "jobs": getattr(args, "jobs", None), "ledger": args.ledger}

    monkeypatch.setattr(wait if name == "get_watch" else reads, handler, fake)
    value = tools.call(name, {**arguments, "ledger": "winter-runs"}, ("client", "1"))["structuredContent"]
    assert value["ledger"] == "winter-runs"
    assert value["actor"] == "tool=client"
    assert value["jobs"] == (name == "list_jobs" if name in ("get_run", "list_jobs") else None)


def test_server_ledger_falls_back_for_each_tool_call(monkeypatch, capsys):
    import io
    import json
    import sys

    from rrun.cli import main

    calls = [
        {"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": {"name": "list_runs", "arguments": args}}
        for i, args in enumerate(({}, {"ledger": "default"}, {}))
    ]
    monkeypatch.setattr(sys, "stdin", io.StringIO("\n".join(map(json.dumps, calls))))
    monkeypatch.setattr(reads, "ls", lambda args: {"ledger": args.ledger})
    assert main(["--ledger", "weekly", "mcp"]) == 0
    replies = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["result"]["structuredContent"]["ledger"] for r in replies] == ["weekly", "default", "weekly"]


def test_actor_stable_across_client_versions(monkeypatch):
    monkeypatch.delenv("RRUN_ACTOR", raising=False)
    monkeypatch.setattr(reads, "ls", lambda args: {"actor": args.actor})
    actors = [tools.call("list_runs", {}, ("client", version))["structuredContent"]["actor"] for version in ("1", "2")]
    assert actors == ["tool=client", "tool=client"]


def test_error(monkeypatch):
    def fail(args):
        raise ToolError("usage", "bad", exit_class="usage", fix="rrun ls")

    monkeypatch.setattr(reads, "ls", fail)
    result = tools.call("list_runs", {}, None)
    assert result["isError"]
    assert result["structuredContent"]["error"]["exit_class"] == "usage"
    assert result["structuredContent"]["error"]["fix"] == "rrun ls"


@pytest.mark.parametrize(
    "name,arguments",
    [
        ("submit", {"spec": "submit.toml", "dry_run": True}),
        ("wait", {"items": ["run1"], "timeout": 0.25}),
        ("reconcile", {"site": "cluster1"}),
        ("fetch", {"run": "run1", "only": ["a", "b"]}),
        ("resubmit", {"run": "run1", "failed": True}),
        ("cancel", {"run": "run1", "reason": "test"}),
        ("alter", {"run": "run1", "hold": True}),
        ("clean", {"runs": ["run1"], "plan": True}),
        ("abandon", {"run": "run1", "reason": "test"}),
        ("note", {"run": "run1", "text": "test"}),
        ("pin", {"run": "run1", "reason": "test"}),
        ("unpin", {"run": "run1"}),
    ],
)
def test_actions(monkeypatch, name, arguments):
    from rrun import cli

    original = cli._parser

    def parser():
        value = original()
        # Only replace the handler on the top-level parser used for dispatch.
        command = tools.TOOLS[name][0].split()[0]
        sub = next(a for a in value._actions if hasattr(a, "choices") and isinstance(a.choices, dict))
        sub.choices[command].set_defaults(
            handler=lambda args: {"values": {k: v for k, v in vars(args).items() if k not in ("handler", "renderer")}}
        )
        return value

    monkeypatch.setattr(cli, "_parser", parser)
    result = tools.call(name, {**arguments, "ledger": "winter-runs"}, None)["structuredContent"]["values"]
    assert result["ledger"] == "winter-runs"
    assert result["command"] == tools.TOOLS[name][0]
    for key, value in arguments.items():
        if key != "timeout":
            assert result[key] == value
    if name == "wait":
        assert result["deadline"] == "0.25s"


def test_names_and_schemas_exclude_unsafe_surfaces():
    import json

    definitions = tools.definitions()
    for definition in definitions:
        schema = definition["inputSchema"]
        assert schema["properties"]["ledger"] == {"type": "string"}
        assert "ledger" not in schema.get("required", [])
    text = json.dumps(definitions).lower()
    assert all(word not in text for word in ("exec", "shell", "credential"))
    assert {
        tool["name"] for tool in tools.definitions() if tool.get("annotations", {}).get("readOnlyHint")
    } == tools.READ_ONLY


def test_environment_actor_takes_precedence(monkeypatch):
    from rrun.common.actor import current_actor

    monkeypatch.setenv("RRUN_ACTOR", "tool=explicit,session=abc")
    monkeypatch.setattr(reads, "ls", lambda args: current_actor(flag=args.actor))
    actor = tools.call("list_runs", {}, ("client", "1"))["structuredContent"]
    assert actor["tool"] == "explicit"
    assert actor["session"] == "abc"


def test_detected_session_is_not_renamed_after_the_client(monkeypatch):
    from rrun.commands.admin import actor
    from rrun.common.config import config_dir

    config_dir().mkdir(parents=True)
    (config_dir() / "config.toml").write_text('[[actor.tool]]\nname = "codex"\nsession_env = "CODEX_THREAD_ID"\n')
    monkeypatch.setenv("CODEX_THREAD_ID", "thread")
    monkeypatch.setattr(reads, "ls", lambda args: actor(args.actor))
    identity = tools.call("list_runs", {}, ("client", "1"))["structuredContent"]
    assert (identity["kind"], identity["tool"], identity["session"]) == ("agent", "codex", "thread")


def test_wait_deadline_result(monkeypatch):
    def deadline(args):
        assert args.deadline == "0.05s"
        raise ToolError("wait_deadline", "Wait ended: deadline", exit_class="deadline", result={"verdict": "deadline"})

    monkeypatch.setattr(wait, "wait", deadline)
    reply = tools.call("wait", {"items": ["run1"], "timeout": 0.05}, None)
    assert reply["isError"] is True
    assert reply["structuredContent"]["error"]["exit_class"] == "deadline"
    assert reply["structuredContent"]["result"] == {"verdict": "deadline"}


def test_invalid_inputs():
    for name, args in [("wait", {"items": ["run1"]}), ("get_run", {"run": 2}), ("get_run", {"unknown": 2}), ([], {})]:
        with pytest.raises(ValueError):
            tools.call(name, args, None)


def test_native_stdout_is_not_protocol_output(monkeypatch, capfd):
    import os

    def noisy(args):
        print("python output")
        os.write(1, b"child output\n")
        return {"ok": True}

    monkeypatch.setattr(reads, "ls", noisy)
    assert tools.call("list_runs", {}, None)["structuredContent"] == {"ok": True}
    assert capfd.readouterr().out == ""
