# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Site profile schema and resolver checks."""

import json
from pathlib import Path

import pytest

from rrun.common.config import Setting
from rrun.common.output import ToolError
from rrun.common.sites import ABSENT
from rrun.sites.config import effective_settings, load_ledger_config
from rrun.sites.tables import list_site_files, load_site_file, parse_resolver_output

FIXTURES = Path(__file__).parent / "fixtures" / "sites"


@pytest.fixture
def profile(tmp_path):
    directory = tmp_path / "rrun" / "sites"
    directory.mkdir(parents=True)
    path = directory / "cluster1.toml"
    path.write_text((FIXTURES / "cluster1.toml").read_text())
    config = load_ledger_config({"XDG_CONFIG_HOME": str(tmp_path), "HOME": str(tmp_path)})
    return path, config


def test_sample(profile):
    _, config = profile
    site = load_site_file("cluster1", config=config)
    assert site.site == {
        "key": "cluster1",
        "title": "Example University HPC",
        "user": "alice",
        "hostnames": ["login*.cluster1.example.edu"],
        "verified": "2026-12-01",
    }
    assert site.ssh == {"alias": "cluster1", "fresh_login": True, "login_shell": True, "python": "/usr/bin/python3"}
    assert site.tables["scheduler"] == {"driver": "slurm", "poll_min_seconds": 60}
    assert site.tables["storage"] == {
        "root": "/scratch/$USER/runs",
        "scratch": {"default": "/scratch/$USER/tmp", "fast": "/fast/$USER/tmp"},
        "cache": {},
        "resolver": ABSENT,
        "machine": ABSENT,
        "needs_min_free": ABSENT,
    }
    assert site.tables["submit"]["defaults"]["partition"] == "general"
    assert site.tables["submit"]["defaults"]["nodes"] == site.tables["submit"]["defaults"]["tasks"] == 1
    assert site.tables["submit"]["defaults"]["cpus"] is ABSENT
    assert site.tables["capabilities"] == {
        "accounting": True,
        "process_tracking": "cgroup",
        "node_scratch": "/tmp/run-$USER",
        "terminal_record_seconds": 0,
        "quota_command": "quota -s",
        "quota_free_command": ABSENT,
        "attest_writers_stopped": False,
    }
    assert site.tables["seal"]["job"]["cpus"] == 1
    assert site.tables["seal"]["job"]["memory"] == "2G"
    assert site.tables["seal"]["job"]["walltime"] == "02:00:00"
    assert site.tables["seal"]["inline_max_files"] == 2000
    assert site.tables["transfer"] == {"direct_max_bytes": ABSENT, "site": ABSENT}
    assert list_site_files(config=config)[0].site.key == "cluster1"


@pytest.mark.parametrize(
    "table", ["scheduler", "storage", "submit", "submit.defaults", "capabilities", "seal", "seal.job", "transfer"]
)
def test_unknown_site_keys(profile, table):
    path, config = profile
    text = path.read_text()
    if table == "submit.defaults":
        text = text.replace("defaults = {", "defaults = { unknown = true,")
    elif table == "seal.job":
        text = text.replace("job = {", "job = { unknown = true,")
    else:
        text = text.replace(f"[{table}]\n", f"[{table}]\nunknown = true\n")
    path.write_text(text)
    with pytest.raises(ToolError, match=r"cluster1\.toml:.*unknown"):
        load_site_file("cluster1", config=config)


def test_env_table(profile):
    path, config = profile
    original = path.read_text()
    path.write_text(original + '\n[env]\nPATH = "$HOME/bin:/usr/bin"\n')
    assert load_site_file("cluster1", config=config).tables["env"] == {"PATH": "$HOME/bin:/usr/bin"}
    path.write_text(original + '\n[env]\nPATH = "$PATH:/usr/bin"\n')
    with pytest.raises(ToolError, match=r"cluster1\.toml: env\.PATH") as caught:
        load_site_file("cluster1", config=config)
    assert caught.value.code == "config_invalid"


@pytest.mark.parametrize(
    ("table", "line", "key"),
    [
        ("storage.scratch", 'run = "${DIR_RUN}/scratch/tmp"', None),
        ("storage.scratch", 'run = "$DIR_RUN/elsewhere"', "storage.scratch.run"),
        ("storage.cache", 'run = "$DIR_RUN/scratch/tmp"', "storage.cache.run"),
        ("storage.scratch", 'node = "/scratch"', "storage.scratch.node"),
        ("storage", 'machine = ""', "storage.machine"),
        ("storage", 'needs_min_free = ["fast", "node", "other"]', "storage.needs_min_free"),
        ("capabilities", "quota_free_command = []", "capabilities.quota_free_command"),
    ],
)
def test_scratch_settings(profile, table, line, key):
    path, config = profile
    text = path.read_text()
    start = text.index("scratch = {")
    text = text[:start] + text[text.index("\n", start) + 1 :]
    text += '\n[storage.scratch]\nfast = "/fast/$USER/tmp"\n'
    if table == "storage.scratch":
        text += line + "\n"
    elif table == "storage.cache":
        text += "[storage.cache]\n" + line + "\n"
    else:
        text = text.replace(f"[{table}]\n", f"[{table}]\n{line}\n", 1)
    path.write_text(text)
    if key is None:
        assert load_site_file("cluster1", config=config).tables["storage"]["scratch"]["run"]
        return
    with pytest.raises(ToolError) as caught:
        load_site_file("cluster1", config=config)
    assert caught.value.message.startswith(f"cluster1.toml: {key} "), caught.value.message


def test_transfer_site_must_be_a_site_key(profile):
    path, config = profile
    path.write_text(path.read_text().replace("[transfer]\n", '[transfer]\nsite = "Cluster1"\n'))
    with pytest.raises(ToolError, match=r"cluster1\.toml: transfer\.site") as caught:
        load_site_file("cluster1", config=config)
    assert caught.value.code == "config_invalid"


def test_scheduler_driver_must_be_nonempty(profile):
    path, config = profile
    original = path.read_text()
    path.write_text(original.replace('driver = "slurm"', 'driver = ""'))
    with pytest.raises(ToolError, match=r"cluster1\.toml: scheduler\.driver") as caught:
        load_site_file("cluster1", config=config)
    assert caught.value.code == "config_invalid"
    path.write_text(original.replace('driver = "slurm"', 'driver = "example.scheduler:Driver"'))
    assert load_site_file("cluster1", config=config).tables["scheduler"]["driver"] == "example.scheduler:Driver"


def test_type_and_storage_alternatives(profile):
    path, config = profile
    original = path.read_text()
    path.write_text(original.replace('driver = "slurm"', "driver = 4"))
    with pytest.raises(ToolError, match="scheduler.driver"):
        load_site_file("cluster1", config=config)
    path.write_text(
        original.replace('root = "/scratch/$USER/runs"', 'root = "/scratch/$USER/runs"\nresolver = ["resolver"]')
    )
    with pytest.raises(ToolError, match="cluster1.toml: storage"):
        load_site_file("cluster1", config=config)
    assert list_site_files(config=config)[0].error is not None
    path.write_text(original.replace('root = "/scratch/$USER/runs"', "# root removed"))
    with pytest.raises(ToolError, match="storage"):
        load_site_file("cluster1", config=config)
    path.write_text(
        original.replace('root = "/scratch/$USER/runs"', 'resolver = ["resolver", ""]').replace(
            'scratch = { default = "/scratch/$USER/tmp", fast = "/fast/$USER/tmp" }', ""
        )
    )
    assert load_site_file("cluster1", config=config).tables["storage"]["resolver"] == ["resolver", ""]


def test_resolver_output():
    result = parse_resolver_output(
        '{"root":" /runs/$USER ", "scratch":{"fast":" /fast/$USER "}}', source="resolver command"
    )
    assert result == {"root": " /runs/$USER ", "scratch": {"fast": " /fast/$USER "}, "resolver": ABSENT}
    cached = parse_resolver_output('{"root":"/x","scratch":{},"cache":{"big":"/c"}}', source="resolver command")
    assert cached["cache"] == {"big": "/c"}
    for text in (
        "{",
        "{}",
        '{"root":1,"scratch":{}}',
        '{"root":"/x","scratch":{"x":3}}',
        '{"root":"/x","scratch":{},"extra":1}',
        '{"root":"a","root":"b","scratch":{}}',
    ):
        with pytest.raises(ToolError, match="resolver command"):
            parse_resolver_output(text, source="resolver command")


@pytest.mark.parametrize(
    ("original", "replacement", "key"),
    [
        ('root = "/scratch/$USER/runs"', 'root = ""', "storage.root"),
        ('fast = "/fast/$USER/tmp"', 'fast = ""', "storage.scratch.fast"),
        ("fast = ", '"" = ', "storage.scratch"),
    ],
)
def test_empty_site_storage_paths_and_place_names(profile, original, replacement, key):
    path, config = profile
    path.write_text(path.read_text().replace(original, replacement))
    with pytest.raises(ToolError) as caught:
        load_site_file("cluster1", config=config)
    assert caught.value.code == "config_invalid"
    assert caught.value.message.startswith(f"cluster1.toml: {key} ")


@pytest.mark.parametrize(
    ("root", "scratch", "key"),
    [
        ("", {}, "storage.root"),
        ("/runs", {"fast": ""}, "storage.scratch.fast"),
        ("/runs", {"": "/fast"}, "storage.scratch"),
    ],
)
def test_empty_resolver_storage_paths_and_place_names(root, scratch, key):
    source = "cluster1 resolver output"
    with pytest.raises(ToolError) as caught:
        parse_resolver_output(json.dumps({"root": root, "scratch": scratch}), source=source)
    assert caught.value.code == "config_invalid"
    assert caught.value.message.startswith(f"{source}: {key} ")


def test_an_account_that_a_site_with_one_account_does_not_have(profile):
    _, config = profile
    own = load_site_file("cluster1", config=config).site["user"]
    assert load_site_file("cluster1", config=config, account=own).site["user"] == own
    with pytest.raises(ToolError, match=f"no account 'other'; the site has {own}"):
        load_site_file("cluster1", config=config, account="other")


@pytest.mark.parametrize("command", ["[]", '["", "--json"]'])
def test_empty_storage_resolver_command(profile, command):
    path, config = profile
    before = path.read_text().split("[storage]")[0]
    path.write_text(f"{before}[storage]\nresolver = {command}\n")
    with pytest.raises(ToolError, match=r"cluster1\.toml: storage\.resolver") as caught:
        load_site_file("cluster1", config=config)
    assert caught.value.code == "config_invalid"


@pytest.mark.parametrize(("scratch_line", "source"), [("scratch = {}", "site file"), ("", "default")])
def test_effective_settings_includes_empty_scratch_map(profile, scratch_line, source):
    path, config = profile
    original = path.read_text()
    path.write_text(
        original.replace('scratch = { default = "/scratch/$USER/tmp", fast = "/fast/$USER/tmp" }', scratch_line)
    )
    site = load_site_file("cluster1", config=config)
    assert effective_settings(config, site)["storage.scratch"] == Setting({}, source)


def test_bad_encoding_in_site_file_preserves_valid_listing(profile):
    path, config = profile
    bad_path = path.with_name("cluster2.toml")
    bad_text = path.read_text().replace('key = "cluster1"', 'key = "cluster2"')
    bad_text = bad_text.replace("Example University HPC", "Université")
    bad_path.write_bytes(bad_text.encode("cp1252"))

    valid, invalid = list_site_files(config=config)
    assert valid.key == valid.site.key == "cluster1"
    assert valid.error is None
    assert invalid.key == "cluster2"
    assert invalid.path == bad_path
    assert invalid.site is None
    assert invalid.error.code == "config_invalid"
    assert invalid.error.fix == str(bad_path)
    with pytest.raises(ToolError, match=r"cluster2\.toml:.*utf-8") as caught:
        load_site_file("cluster2", config=config)
    assert caught.value.code == invalid.error.code
    assert caught.value.message == invalid.error.message
    assert caught.value.fix == invalid.error.fix
