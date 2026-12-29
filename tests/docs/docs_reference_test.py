# SPDX-License-Identifier: GPL-3.0-or-later
"""Compare the reference pages with the code, load their examples and follow every link."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib

import pytest

from rrun.cli import _parser
from rrun.codes import LedgerError
from rrun.commands.payload_check import _Script, _findings
from rrun.commands.submit import _run_record
from rrun.common.config import config_dir
from rrun.common.sites import ABSENT, REQUIRED, ListOf, MapOf, Table, _site_schema
from rrun.drivers.base import load_driver
from rrun.model.spec import _JOB_KEYS, _KEYS, _RESOURCE_KEYS, resolve_spec, resources
from rrun.sites.config import load_ledger_config
from rrun.sites.project import _STORAGE_DEFAULTS
from rrun.sites.tables import SITE_TABLES, load_site_file

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
PAGES = [ROOT / "README.md", ROOT / "CHANGELOG.md", *sorted(DOCS.rglob("*.md"))]


def section(page, heading):
    lines = (DOCS / page).read_text().split("\n")
    body, fenced = [], False
    for line in lines[lines.index(heading) + 1 :]:
        fenced ^= line.startswith("```")
        if not fenced and line.startswith("#"):
            break
        body.append(line)
    return "\n".join(body)


def rows(page, heading):
    """Return the body rows of the first table under a heading, each as a mapping from column title to cell."""
    found = []
    for line in section(page, heading).split("\n"):
        if line.startswith("|"):
            found.append([cell.strip() for cell in line.strip("|").split("|")])
        elif found:
            break
    title, _, *body = found
    return [dict(zip(title, row, strict=True)) for row in body]


def keys(page, heading, column="Key"):
    names = [row[column].strip("`") for row in rows(page, heading)]
    assert len(names) == len(set(names))
    return set(names)


def blocks(page, language):
    text = (DOCS / page).read_text()
    return re.findall(rf"^```{language}\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)


def test_spec_tables():
    assert keys("runs.md", "## Spec keys") == _KEYS
    assert keys("runs.md", "### Jobs and arrays") == _JOB_KEYS
    assert keys("runs.md", "### Resources") == _RESOURCE_KEYS
    assert keys("runs.md", "### Project defaults") == {"site", "retrieval_root", "expect", *_STORAGE_DEFAULTS}


def test_submit_options():
    (commands,) = [a for a in _parser()._actions if isinstance(a, argparse._SubParsersAction)]
    known = {option for action in commands.choices["submit"]._actions for option in action.option_strings}
    named = rows("runs.md", "## Spec keys") + rows("runs.md", "## Submit a spec")
    documented = set(re.findall(r"--[a-z-]+", " ".join(row["Option"] for row in named)))
    assert documented == {option for option in known if option.startswith("--")} - {
        "--help",
        "--json",
        "--actor",
        "--ledger",
        "--dry-run",
    }


@pytest.mark.parametrize("driver", ["slurm", "torque", "direct"])
def test_resource_support(driver):
    module = __import__(load_driver(driver).__module__, fromlist=["render_submit"])
    samples = {"cpus": 2, "nodes": 1, "tasks": 1, "gpus": 1, "memory": "1G", "walltime": "00:01:00"}
    for row in rows("runs.md", "### Resources"):
        key = row["Key"].strip("`")
        job = {"name": "main", "after": {}, "dependency_arrays": {}}
        job["resources"] = resources({key: samples.get(key, "a1")})
        try:
            module.render_submit(job, run_id="{run_id}", run_dir="/run", script="/run/job.main.sh")
        except LedgerError as exc:
            assert exc.code == "resource_unsupported", (driver, key)
            supported = "no"
        else:
            supported = "yes"
        assert row[driver.capitalize()] == supported, (driver, key)


def test_run_record_table():
    run = dict.fromkeys(("run_id", "label", "kind", "site_key", "account", "registered_at", "snapshot_digest"), "x")
    resolved = {"run": run, "project_key": "project", "submission": {"repositories": []}}
    assert keys("runs.md", "### run.json") == set(json.loads(_run_record(resolved, {}, "/snapshot")))


def site_tables():
    schema = _site_schema("example", SITE_TABLES)
    del schema["schema"], schema["env"]
    schema["submit.defaults"] = schema.pop("submit").keys["defaults"]
    schema["seal.job"] = schema["seal"].keys["job"]
    return schema


@pytest.mark.parametrize("name", sorted(site_tables()))
def test_site_table(name):
    table, heading = site_tables()[name], f"### `[{name}]`"
    if isinstance(table, ListOf):
        table, heading = table.table, f"### `[[{name}]]`"
    assert isinstance(table, Table)
    assert keys("sites.md", heading) == set(table.keys)
    for row in rows("sites.md", heading):
        key = table.keys[row["Key"].strip("`")]
        stated = row["Default"]
        default = {} if isinstance(key, (MapOf, Table)) else getattr(key, "default", None)
        if stated == "required":
            assert default is REQUIRED, (name, row)
        elif stated == "none":
            assert default is ABSENT or default == {}, (name, row)
        elif re.fullmatch(r"`[^`]+`", stated):
            assert tomllib.loads("value = " + stated.strip("`"))["value"] == default, (name, row)


def test_every_site_table_has_a_heading():
    text = (DOCS / "sites.md").read_text()
    assert set(re.findall(r"^### `\[{1,2}([a-z._]+)\]{1,2}`$", text, re.MULTILINE)) == {*site_tables(), "env"}


def test_spec_example():
    (block,) = blocks("runs.md", "toml")
    spec = resolve_spec(tomllib.loads(block))
    assert [job["name"] for job in spec["job"]] == ["prepare", "fit"]


def test_site_example(tool_env):
    (block,) = blocks("sites.md", "toml")
    directory = config_dir(tool_env) / "sites"
    directory.mkdir(parents=True)
    (directory / "cluster1.toml").write_text(block)
    assert load_site_file("cluster1", config=load_ledger_config(tool_env)).tables["scheduler"]["driver"] == "slurm"


def test_actor_example(tool_env):
    (block,) = blocks("agents.md", "toml")
    directory = config_dir(tool_env)
    directory.mkdir(parents=True)
    (directory / "config.toml").write_text(block)
    (entry,) = load_ledger_config(tool_env).values["actor"]["tool"]
    assert entry == {"name": "my-agent", "session_env": "MY_AGENT_SESSION_ID"}


def shell(script, **variables):
    subprocess.run(["bash", "-eu", "-c", script], env={**os.environ, **variables}, check=True, timeout=30)


def payload_examples():
    """Return the shell fragments that runs.md gives for a payload, which its own check must accept."""
    temporary, cache = [block for block in blocks("runs.md", "bash") if not block.startswith("rrun ")]
    for block in (cache, temporary):
        assert _findings(_Script("#!/bin/bash\n" + block), "project/run.sh", [], True) == []
    return cache, temporary


def test_cache_example(tmp_path):
    cache, _ = payload_examples()
    place = tmp_path / "cache"
    place.mkdir()
    table = tmp_path / "make-table.sh"
    table.write_text('#!/bin/sh\necho made >> "$0.calls"\necho table\n')
    table.chmod(0o755)
    for _ in range(2):
        shell(cache, DIR_CACHE=str(place), DIR_SNAPSHOT=str(tmp_path))
    assert [path.name for path in place.iterdir()] == ["table-v1.csv"]
    assert (place / "table-v1.csv").read_text() == "table\n"
    assert (tmp_path / "make-table.sh.calls").read_text() == "made\n"
    shell(cache, DIR_CACHE="", DIR_SNAPSHOT=str(tmp_path))
    assert (tmp_path / "make-table.sh.calls").read_text() == "made\n"

    # A generator that fails halfway leaves no entry, also in a script without `set -e`.
    (place / "table-v1.csv").unlink()
    table.write_text("#!/bin/sh\necho half\nexit 1\n")
    with pytest.raises(subprocess.CalledProcessError):
        shell("set +e\n" + cache, DIR_CACHE=str(place), DIR_SNAPSHOT=str(tmp_path))
    assert list(place.iterdir()) == []


def test_temporary_folder_example(tmp_path):
    _, temporary = payload_examples()
    made = tmp_path / "made"
    shell(temporary + 'echo "$TMPDIR" > "$MADE"\ntest -d "$TMPDIR"\n', MADE=str(made))
    assert not Path(made.read_text().strip()).exists()


def anchors(page):
    """Return the anchors that GitHub gives the headings of a page."""
    found, fenced = {}, False
    for line in page.read_text().split("\n"):
        fenced ^= line.startswith("```")
        if fenced or not (match := re.match(r"#{1,6} (.+)", line)):
            continue
        slug = re.sub(r"[^\w\- ]", "", match[1].strip().lower()).replace(" ", "-")
        count = found.get(slug, 0)
        found[slug] = count + 1
    return {slug if i == 0 else f"{slug}-{i}" for slug, count in found.items() for i in range(count)}


@pytest.mark.parametrize("page", PAGES, ids=lambda path: path.relative_to(ROOT).as_posix())
def test_links(page):
    text = re.sub(r"^```.*?^```$", "", page.read_text(), flags=re.MULTILINE | re.DOTALL)
    for target in re.findall(r"\]\(([^)\s]+)\)", text):
        # The README is also read on PyPI, so its links name the files of the public repository in full.
        published = re.match(r"https://github\.com/[^/]+/research-run-ledger/(?:blob|tree)/main/(.+)", target)
        if published:
            base, target = ROOT, published[1]
        elif re.match(r"[a-z]+:", target):
            continue
        else:
            base = page.parent
        path, _, anchor = target.partition("#")
        linked = base / path if path else page
        assert linked.exists(), target
        if anchor:
            assert anchor in anchors(linked), target
