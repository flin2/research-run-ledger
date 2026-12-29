# SPDX-License-Identifier: GPL-3.0-or-later
"""Run the published quick start against the Slurm stand-in."""

import json
import os
from pathlib import Path
import pwd
import re
import shlex
import shutil
import socket
import subprocess
import sys

from docs_examples_test import EXAMPLES
from docs_reference_test import keys, section
from rrun.endpoint.launcher import _JOB_DEVICES, _JOB_PREFIXES


def test_quickstart(tmp_path, scheduler, monkeypatch):
    examples = tmp_path / "examples"
    shutil.copytree(EXAMPLES, examples)
    backup = tmp_path / "backup"
    backup.mkdir()
    root = tmp_path / "site-runs"
    root.mkdir()
    user = pwd.getpwuid(os.getuid()).pw_name
    config = examples / "config.toml"
    config.write_text(config.read_text().replace("/mnt/backup-disk/rrun", str(backup)))
    site = examples / "sites" / "example-cluster.toml"
    edited = site.read_text()
    for placeholder, value in (
        ('"alice"', json.dumps(user)),
        ('"login.example.org"', '"*"'),
        ('alias = "example-cluster"', 'alias = "local"'),
        ('"/usr/bin/python3"', json.dumps(sys.executable)),
        ('"/scratch/$USER/rrun"', json.dumps(str(root))),
    ):
        edited = edited.replace(placeholder, value)
    site.write_text(edited)
    monkeypatch.setenv("RRUN_STANDIN_USER", user)
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    monkeypatch.setenv("GIT_AUTHOR_NAME", "Example")
    monkeypatch.setenv("GIT_AUTHOR_EMAIL", "alice@example.org")
    monkeypatch.setenv("GIT_COMMITTER_NAME", "Example")
    monkeypatch.setenv("GIT_COMMITTER_EMAIL", "alice@example.org")

    # Model a separate filesystem for this backup directory without requiring a mount.
    cli = scheduler.bin / "rrun"
    cli.write_text(
        f"#!{sys.executable}\n"
        "from rrun.store import offdisk\n"
        "from rrun.cli import main\n"
        f"offdisk._directory_on_other_device = lambda connection, location: location == 'dir:' + {str(backup)!r}\n"
        "raise SystemExit(main())\n"
    )
    cli.chmod(0o755)

    markdown = (EXAMPLES.parent / "quickstart.md").read_text()
    blocks = re.findall(r"^```bash\n(.*?)^```$", markdown, re.MULTILINE | re.DOTALL)
    assert blocks
    script = "\n".join(blocks).replace("/path/to/research-run-ledger/docs/examples", shlex.quote(str(examples)))
    result = subprocess.run(["bash", "-eux", "-c", script], cwd=tmp_path, capture_output=True, text=True, timeout=90)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Site check: example-cluster" in result.stdout
    assert f"host={socket.gethostname()}" in result.stdout
    assert "Run: example-project/" in result.stdout
    assert "  Headline:" in result.stdout
    assert "  Next:" in result.stdout

    project = Path(os.environ["HOME"]) / "example-project"
    (output,) = (project / "runs").glob("*/output/hello.txt")
    assert output.read_text() == "Hello from the run\n"
    assert (output.parents[1] / "run-card.json").is_file()
    check_payload_variables(output.parents[1] / "logs")
    store = subprocess.run(
        ["rrun", "--ledger", "default", "show", "./hello", "--json"],
        cwd=project,
        capture_output=True,
        text=True,
        check=True,
    )
    facts = json.loads(store.stdout)["result"]["facts"]
    assert facts["retrieval"]["state"] == "complete"
    assert facts["site_data"] == "cleaned"
    assert not any(path.is_dir() for path in (root / "example-project" / "runs").iterdir())

    ledgers = subprocess.run(
        ["rrun", "ledger", "ls", "--json"], cwd=project, capture_output=True, text=True, check=True
    )
    (managed,) = json.loads(ledgers.stdout)["result"]["items"]
    assert managed["name"] == "example-project"
    assert managed["run_count"] == 0


def check_payload_variables(logs):
    """Compare what the quick start's payload got with what runs.md says a payload gets."""
    (listing,) = logs.glob("*.env")
    got = dict(line.split("=", 1) for line in listing.read_text().splitlines())
    scheduler = {name for name in got if name.startswith(_JOB_PREFIXES) or name in _JOB_DEVICES}
    documented = keys("runs.md", "### Folders", "Variable") | keys("runs.md", "### Other variables", "Variable")
    assert set(got) - scheduler == documented | {"HOME", "USER", "LOGNAME", "SHELL", "PATH"}
    assert json.loads(got["PATH"]) == "/usr/local/bin:/usr/bin:/bin"
    text = section("runs.md", "### Environment")
    for name in (
        *_JOB_DEVICES,
        *(prefix + "*" for prefix in _JOB_PREFIXES),
        "SLURM_JWT",
        "/usr/local/bin:/usr/bin:/bin",
    ):
        assert f"`{name}`" in text, name
