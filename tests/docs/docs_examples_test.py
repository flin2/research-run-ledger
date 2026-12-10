# SPDX-License-Identifier: GPL-3.0-or-later
"""Load the public examples through the package's configuration readers."""

from pathlib import Path
import shutil

import pytest

from rrun.common.config import config_dir
from rrun.drivers.base import load_driver
from rrun.model.spec import read_spec
from rrun.sites.config import load_ledger_config
from rrun.sites.tables import load_site_file

EXAMPLES = Path(__file__).resolve().parents[2] / "docs" / "examples"


@pytest.mark.parametrize(
    "key, driver",
    [("example-cluster", "slurm"), ("example-torque", "torque"), ("example-workstation", "direct")],
)
def test_example_site(tool_env, key, driver):
    sites = config_dir(tool_env) / "sites"
    sites.mkdir(parents=True)
    shutil.copyfile(EXAMPLES / "sites" / f"{key}.toml", sites / f"{key}.toml")

    site = load_site_file(key, config=load_ledger_config(tool_env))
    assert load_driver(site.tables["scheduler"]["driver"]).name == driver


@pytest.mark.parametrize(
    "filename, keys, expected",
    [
        ("config.toml", ("store", "home"), "local"),
        ("config-remote.toml", ("store", "home"), "example-workstation"),
        ("config-transfer.toml", ("transfer", "command"), ["hopcopy"]),
        ("config-notify.toml", ("notify", "run", "finished"), ["/home/alice/bin/notify-run"]),
    ],
)
def test_example_config(tool_env, filename, keys, expected):
    directory = config_dir(tool_env)
    directory.mkdir(parents=True)
    shutil.copyfile(EXAMPLES / filename, directory / "config.toml")

    actual = load_ledger_config(tool_env).values
    for key in keys:
        actual = actual[key]
    assert actual == expected


def test_example_spec():
    spec = read_spec(EXAMPLES / "run.toml")
    assert spec["site"] == "example-cluster"
    assert spec["expect"] == ["output/hello.txt"]
