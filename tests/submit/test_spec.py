# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json

import pytest

from rrun.codes import LedgerError
from rrun.model.spec import canonical_json, resolve_spec


def test_resolve_defaults_overrides_and_job_resources():
    spec = resolve_spec(
        {
            "kind": "validation",
            "entrypoint": "launch/run.sh",
            "resources": {"memory": "64G"},
            "job": [
                {"name": "compose", "array": "0-63%60", "resources": {"memory": "32G"}},
                {"name": "join", "after": {"compose": "ok"}},
            ],
        },
        defaults={"site": "cluster1", "expect": ["output/**/*.csv"]},
        overrides={"resources": {"cpus": 16}},
        site_defaults={"nodes": 1, "walltime": "04:00:00"},
    )
    assert spec["resources"] == {"cpus": 16, "memory": 65536, "nodes": 1, "walltime": 14400}
    assert spec["job"][0]["resources"]["memory"] == 32768
    assert spec["job"][1]["after"] == {"compose": "ok"}
    assert json.loads(canonical_json(spec)) == spec
    assert canonical_json(spec) == json.dumps(spec, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


@pytest.mark.parametrize(
    "changes, field",
    [
        ({"unknown": 1}, "unknown"),
        ({"label": "foo/bar"}, "label"),
        ({"entrypoint": "../run"}, "entrypoint"),
        ({"expect": ["../out"]}, "expect"),
        ({"resources": {"unknown": 1}}, "unknown"),
        ({"resources": {"walltime": "01:99:00"}}, "walltime"),
        ({"job": [{"name": "a", "after": {"b": "ok"}}, {"name": "b", "after": {"a": "ok"}}]}, "after"),
        ({"job": [{"name": "a", "array": "1-3:0"}]}, "array"),
    ],
)
def test_invalid_specs(changes, field):
    spec = {"site": "example", "kind": "validation", "entrypoint": "run.sh", **changes}
    with pytest.raises(LedgerError, match=field) as caught:
        resolve_spec(spec)
    assert caught.value.code == "spec_invalid"


def test_default_job():
    spec = resolve_spec({"site": "x", "kind": "validation", "entrypoint": "run.sh"})
    assert spec["job"][0]["name"] == "main"
