# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import os
import pwd
import socket
from pathlib import Path

import pytest

from rrun.common.actor import current_actor, parse_actor_value
from rrun.common.output import ToolError
from rrun.common.tool import ACTOR_ENV

ROOT = Path(__file__).resolve().parents[1]
CONVENTIONS = json.loads((ROOT / "tests/conventions/conventions.json").read_text())


class _Stdin:
    def __init__(self, terminal: bool) -> None:
        self.terminal = terminal

    def isatty(self) -> bool:
        return self.terminal


def test_each_actor_kind_has_the_expected_record():
    person = current_actor(env={}, stdin=_Stdin(True))
    agent = current_actor(flag="tool=codex,session=abc,model=model-x", env={}, stdin=_Stdin(False))
    script = current_actor(env={ACTOR_ENV: "tool=batch,session=job-1"}, stdin=_Stdin(False))
    system = current_actor(flag="tool=timer,kind=system", env={}, stdin=_Stdin(False))

    assert person["kind"] == "person"
    assert agent == {
        "kind": "agent",
        "login": pwd.getpwuid(os.getuid()).pw_name,
        "host": socket.gethostname(),
        "tool": "codex",
        "session": "abc",
        "model": "model-x",
    }
    assert script["kind"] == "script"
    assert script["tool"] == "batch"
    assert script["session"] == "job-1"
    assert script["model"] is None
    assert system["kind"] == "system"
    assert system["tool"] == "timer"


def test_unidentified_noninteractive_actor_is_a_script():
    actor = current_actor(env={}, stdin=_Stdin(False))

    assert actor == {
        "kind": "script",
        "login": pwd.getpwuid(os.getuid()).pw_name,
        "host": socket.gethostname(),
        "tool": None,
        "session": None,
        "model": None,
    }


def test_login_comes_from_process_user_id_not_environment(monkeypatch):
    monkeypatch.setenv("USER", "someone-else")
    monkeypatch.setenv("LOGNAME", "someone-else")

    actor = current_actor(env={}, stdin=_Stdin(False))

    assert actor["login"] == pwd.getpwuid(os.getuid()).pw_name


def test_actor_flag_takes_precedence_over_environment():
    actor = current_actor(
        flag="tool=flag,model=chosen",
        env={ACTOR_ENV: "tool=environment,session=kept"},
        stdin=_Stdin(False),
    )

    assert actor["kind"] == "agent"
    assert actor["tool"] == "flag"
    assert actor["session"] == "kept"
    assert actor["model"] == "chosen"


@pytest.mark.parametrize(
    ("flag", "variable", "items"),
    [
        (None, None, ("agent", "codex", "thread", None)),
        ("model=m", None, ("agent", "codex", "thread", "m")),
        ("session=flag", "tool=batch,session=variable,model=v", ("agent", "batch", "flag", "v")),
        (None, "kind=system", ("system", "codex", "thread", None)),
    ],
)
def test_given_items_replace_detected_ones_one_by_one(flag, variable, items):
    env = {} if variable is None else {ACTOR_ENV: variable}
    actor = current_actor(flag=flag, env=env, stdin=_Stdin(True), detected={"tool": "codex", "session": "thread"})

    assert tuple(actor[key] for key in ("kind", "tool", "session", "model")) == items


@pytest.mark.parametrize(
    ("value", "item"),
    [
        ("unknown=x", "unknown"),
        ("tool=one,tool=two", "tool"),
        ("tool", "tool"),
        ("tool=  ", "tool"),
        ("kind=agent", "kind"),
        ("=x", "<empty>"),
        ("tool=x,,session=y", "<empty>"),
    ],
)
def test_malformed_actor_values_are_usage_errors_naming_item_and_source(value: str, item: str):
    with pytest.raises(ToolError) as caught:
        current_actor(flag=value, env={}, stdin=_Stdin(False))

    assert caught.value.exit_class == "usage"
    assert item in caught.value.message
    assert "--actor" in caught.value.message


def test_environment_value_errors_name_the_variable():
    with pytest.raises(ToolError) as caught:
        current_actor(env={ACTOR_ENV: "tool="}, stdin=_Stdin(False))

    assert caught.value.exit_class == "usage"
    assert "tool" in caught.value.message
    assert ACTOR_ENV in caught.value.message


def test_record_shape_kind_values_and_value_items_match_conventions():
    actor_rules = CONVENTIONS["actor"]
    person = current_actor(env={}, stdin=_Stdin(True))
    agent = current_actor(flag="model=m", env={}, stdin=_Stdin(False))
    script = current_actor(flag="tool=t", env={}, stdin=_Stdin(False))
    system = current_actor(flag="kind=system", env={}, stdin=_Stdin(False))
    accepted = parse_actor_value(" model=m, tool=t,kind=system,session=s ")

    assert list(person) == actor_rules["keys"]
    assert [person["kind"], agent["kind"], script["kind"], system["kind"]] == actor_rules["kinds"]
    assert set(accepted) == set(actor_rules["value_items"])
    assert set(accepted) == {"tool", "session", "model", "kind"}
    assert accepted == {"model": "m", "tool": "t", "kind": "system", "session": "s"}
    assert parse_actor_value("") == {}
