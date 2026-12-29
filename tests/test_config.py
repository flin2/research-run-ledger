# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Workstation configuration, policy inheritance and source reporting."""

from pathlib import Path

import pytest

from rrun.common.config import Setting
from rrun.common.output import ToolError
from rrun.common.sites import ABSENT
from rrun.sites.config import effective_settings, load_ledger_config, store_config
from rrun.sites.tables import load_site_file

FIXTURES = Path(__file__).parent / "fixtures" / "sites"


@pytest.fixture
def files(tmp_path):
    directory = tmp_path / "rrun"
    (directory / "sites").mkdir(parents=True)
    (directory / "sites" / "cluster1.toml").write_text((FIXTURES / "cluster1.toml").read_text())
    path = directory / "config.toml"
    path.write_text((FIXTURES / "config.toml").read_text())
    return path, {"XDG_CONFIG_HOME": str(tmp_path), "HOME": str(tmp_path)}


def test_sample_and_sources(files):
    _, env = files
    config = load_ledger_config(env)
    assert config.aliases == {"cluster1": "cluster1-gw"}
    assert config.values["store"] == {
        "home": "local",
        "path": "$HOME/.local/share/rrun",
        "ledgers": "$HOME/.local/share/rrun-ledgers",
        "new_projects": "default",
    }
    assert config.values["transfer"]["command"] is ABSENT
    assert config.values["backup"] == {
        "targets": ["dir:/path/to/backup/rrun", "rclone:REMOTE:PATH"],
        "off_disk": [],
        "keep": {"daily": 31, "weekly_months": 6, "monthly": "all"},
        "warn_after_hours": 36,
    }
    assert config.values["retention"] == {"journal_days": 45, "reply_days": 45, "watch_log_days": 90}
    assert config.values["kinds"]["production"] == {
        "expect_required": True,
        "suggest_clean_after_days": 14,
        "record_days": ABSENT,
        "auto_clean_after_days": ABSENT,
        "auto_clean_sites": [],
    }
    assert config.values["observe"]["unknown_poll_days"] == 14
    site = load_site_file("cluster1", config=config)
    values = effective_settings(
        config, site, project={"scheduler": {"poll_min_seconds": 9}}, flags={"scheduler.poll_min_seconds": 3}
    )
    assert values["scheduler.poll_min_seconds"] == Setting(3, "flag")
    assert values["scheduler.driver"] == Setting("slurm", "site file")
    assert values["ssh.alias"] == Setting("cluster1-gw", "config.toml")
    assert values["alias.cluster1"] == Setting("cluster1-gw", "config.toml")
    assert values["storage.scratch.fast"] == Setting("/fast/$USER/tmp", "site file")
    assert "alias" not in values
    assert "storage.scratch" not in values
    assert values["kinds.production.expect_required"] == Setting(True, "config.toml")
    assert values["kinds.validation.expect_required"] == Setting(False, "default")
    assert values["observe.unknown_poll_days"] == Setting(14, "default")
    assert values["store.home"] == Setting("local", "config.toml")
    assert not any(key.startswith("kinds.expect_required") for key in values)


@pytest.mark.parametrize(
    "table",
    [
        "store",
        "transfer",
        "backup",
        "backup.keep",
        "retention",
        "kinds.production",
        "observe",
        "notify",
        "notify.run",
        "notify.cleanup",
        "guard",
    ],
)
def test_unknown_config_keys(files, table):
    path, env = files
    path.write_text(f"[{table}]\nunknown = true\n")
    with pytest.raises(ToolError, match=r"config\.toml:.*unknown"):
        load_ledger_config(env)


@pytest.mark.parametrize(
    "text",
    [
        '[backup]\ntargets = ["bad"]',
        '[backup]\ntargets = ["dir:"]',
        '[backup]\ntargets = ["rclone:remote"]',
        '[backup]\noff_disk = ["rclone:x:y"]',
        '[backup.keep]\nmonthly = "x"',
        '[backup]\nwarn_after_hours = "36"',
        '[kinds."Bad_name"]\nexpect_required = true\nsuggest_clean_after_days = 1',
        '[store]\nnew_projects = "each"',
        '[[actor.tool]]\nname = "codex"\nsession_env = ""',
    ],
)
def test_invalid_values(files, text):
    path, env = files
    path.write_text(text)
    with pytest.raises(ToolError, match="config.toml"):
        load_ledger_config(env)


@pytest.mark.parametrize("value", ["all", "12"])
def test_monthly(files, value):
    path, env = files
    path.write_text(f'[backup.keep]\ndaily = 0\nweekly_months = 0\nmonthly = "{value}"\n')
    assert load_ledger_config(env).values["backup"]["keep"] == {"daily": 0, "weekly_months": 0, "monthly": value}


def test_kinds_override_and_store(files):
    path, env = files
    path.write_text(
        '[kinds.production]\nsuggest_clean_after_days = 5\nauto_clean_sites = ["cluster1"]\n'
        "[kinds.custom]\nexpect_required = true\nsuggest_clean_after_days = 2\nrecord_days = 3\n"
    )
    config = load_ledger_config(env)
    production = config.values["kinds"]["production"]
    assert production["expect_required"] is True
    assert production["auto_clean_sites"] == ["cluster1"]
    store = store_config(config)
    assert store.kinds["production"].suggest_clean_after_days == 5
    assert store.kinds["custom"].record_days == 3
    assert store.kinds["validation"].expect_required is False
    settings = effective_settings(config)
    assert settings["kinds.production.expect_required"].source == "default"
    assert settings["kinds.production.suggest_clean_after_days"].source == "config.toml"


def test_defaults_and_project_precedence(files):
    path, env = files
    path.unlink()
    config = load_ledger_config(env)
    values = effective_settings(config, project={"store.home": "cluster1"})
    assert values["store.home"] == Setting("cluster1", "project")
    assert config.values["guard"]["sites"] == []
    assert config.values["notify"]["run"] == {name: ABSENT for name in ("finished", "failed", "unknown")}
    assert config.values["notify"]["cleanup"]["pending"] is ABSENT
    assert all(value is ABSENT for value in config.values["retention"].values())
    assert config.values["kinds"]["probe"]["suggest_clean_after_days"] == 7


def test_new_kind_requires_policy(files):
    path, env = files
    path.write_text("[kinds.custom]\nexpect_required = true\n")
    with pytest.raises(ToolError, match="kinds.custom.suggest_clean_after_days"):
        load_ledger_config(env)


@pytest.mark.parametrize("key", ["daily", "weekly_months"])
def test_negative_backup_keep_counts(files, key):
    path, env = files
    path.write_text(f"[backup.keep]\n{key} = -1\n")
    with pytest.raises(ToolError, match=rf"config\.toml: backup\.keep\.{key}") as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"


@pytest.mark.parametrize(
    ("table", "key"),
    [
        ("transfer", "command"),
        ("notify", "run.finished"),
        ("notify", "run.failed"),
        ("notify", "run.unknown"),
        ("notify", "cleanup.pending"),
    ],
)
@pytest.mark.parametrize("command", ["[]", '[""]'])
def test_empty_config_commands(files, table, key, command):
    path, env = files
    path.write_text(f"[{table}]\n{key} = {command}\n")
    with pytest.raises(ToolError) as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"
    assert caught.value.message.startswith(f"config.toml: {table}.{key} ")


def test_config_command_allows_empty_arguments(files):
    path, env = files
    path.write_text('[transfer]\ncommand = ["example-transfer", ""]\n')
    assert load_ledger_config(env).values["transfer"]["command"] == ["example-transfer", ""]


@pytest.mark.parametrize("path_value", ["", "ledger", "$HOME-suffix/ledger"])
def test_store_path_must_be_absolute(files, path_value):
    path, env = files
    path.write_text(f'[store]\npath = "{path_value}"\n')
    with pytest.raises(ToolError, match=r"config\.toml: store\.path") as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"


def test_dangling_config_symlink_is_invalid(files):
    path, env = files
    path.unlink()
    path.symlink_to("missing.toml")
    with pytest.raises(ToolError, match=r"config\.toml:") as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"


def test_alias_keys_must_be_site_keys(files):
    path, env = files
    path.write_text('[alias]\n"cluster1 " = "cluster1-gw"\n')
    with pytest.raises(ToolError, match=r"config\.toml: alias\..*invalid site key") as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"


@pytest.mark.parametrize(
    ("table", "setting", "key"),
    [
        ("store", 'home = "alice@storehost"', "home"),
        ("guard", 'sites = ["cluster1", "cluster1 "]', "sites"),
        ("kinds.production", 'auto_clean_sites = ["cluster1/"]', "auto_clean_sites"),
    ],
)
def test_invalid_site_references(files, table, setting, key):
    path, env = files
    path.write_text(f"[{table}]\n{setting}\n")
    with pytest.raises(ToolError) as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"
    assert caught.value.message.startswith(f"config.toml: {table}.{key} ")


def test_site_references_allow_unconfigured_site_keys(files):
    path, env = files
    path.write_text(
        '[store]\nhome = "2nd_cluster-west"\n'
        '[guard]\nsites = ["2nd_cluster-west"]\n'
        '[kinds.production]\nauto_clean_sites = ["2nd_cluster-west"]\n'
    )
    config = load_ledger_config(env)
    assert config.values["store"]["home"] == "2nd_cluster-west"
    assert config.values["guard"]["sites"] == ["2nd_cluster-west"]
    assert config.values["kinds"]["production"]["auto_clean_sites"] == ["2nd_cluster-west"]


@pytest.mark.parametrize(("text", "source"), [("[alias]\n", "config.toml"), ("", "default")])
def test_effective_settings_includes_empty_alias_map(files, text, source):
    path, env = files
    path.write_text(text)
    assert effective_settings(load_ledger_config(env))["alias"] == Setting({}, source)


def test_bad_encoding_in_config_file(files):
    path, env = files
    path.write_bytes('# Université\n[store]\nhome = "local"\n'.encode("cp1252"))
    with pytest.raises(ToolError, match=r"config\.toml:.*utf-8") as caught:
        load_ledger_config(env)
    assert caught.value.code == "config_invalid"
    assert caught.value.fix == str(path)
