# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Build and exercise release artifacts; the first build may need to fetch hatchling."""

from email.parser import BytesParser
import json
import os
from pathlib import Path
import runpy
import socket
import subprocess
import tarfile
import zipfile

import pytest

from gate.test_r2_loop import shape, site
from submit.test_integration import prepared  # noqa: F401


ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(
    os.environ.get("RRUN_RELEASE_BUILD") != "1", reason="release build is opt-in; the first build may fetch hatchling"
)


def run(*args, cwd=ROOT, env=None):
    result = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def files_under(path):
    return {
        p.relative_to(ROOT).as_posix()
        for p in path.rglob("*")
        if p.is_file() and "__pycache__" not in p.parts and not p.name.endswith((".pyc", ".pyo"))
    }


def test_release_build_and_installed_run(tmp_path, prepared, tool_env, monkeypatch):  # noqa: F811
    repo, _, base = prepared
    dist = tmp_path / "dist"
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    run("uv", "build", "--out-dir", str(dist), env=env)
    (wheel,) = dist.glob("*.whl")
    (sdist,) = dist.glob("*.tar.gz")
    runtime = files_under(ROOT / "src" / "rrun")
    with zipfile.ZipFile(wheel) as archive:
        wheel_names = set(archive.namelist())
        (metadata_path,) = (name for name in wheel_names if name.endswith(".dist-info/METADATA"))
        metadata = BytesParser().parsebytes(archive.read(metadata_path))
    assert metadata["Description-Content-Type"] == "text/markdown"
    assert metadata.get_payload().rstrip() == (ROOT / "README.md").read_text(encoding="utf-8").rstrip()
    public_repo = "https://github.com/flin2/research-run-ledger"
    assert set(metadata.get_all("Project-URL", [])) == {
        f"Homepage, {public_repo}",
        f"Documentation, {public_repo}/tree/main/docs",
        f"Changelog, {public_repo}/blob/main/CHANGELOG.md",
        f"Issues, {public_repo}/issues",
    }
    assert metadata.get_all("Author-email") is None
    assert metadata["Author"] == "Feng Lin"
    assert "Intended Audience :: Science/Research" in metadata.get_all("Classifier", [])
    assert {name.removeprefix("src/") for name in runtime} <= wheel_names
    with tarfile.open(sdist, "r:gz") as archive:
        names = {name.split("/", 1)[1] for name in archive.getnames() if "/" in name}
    assert runtime <= names
    assert files_under(ROOT / "tests") <= names
    assert files_under(ROOT / "docs") <= names
    assert {"README.md", "CHANGELOG.md", "LICENSE"} <= names
    private = runpy.run_path(str(ROOT / "tests" / "public_boundary.py"))["PRIVATE_PATHS"]
    assert not {name for name in names if any(name == p or name.startswith(p + "/") for p in private)}

    venv = tmp_path / "venv"
    run("uv", "venv", str(venv), env=env)
    python = venv / "bin" / "python"
    command = venv / "bin" / "rrun"
    run("uv", "pip", "install", "--offline", "--no-deps", "--python", str(python), str(wheel), env=env)
    version = run(
        str(python), "-c", 'from importlib.metadata import version; print(version("research-run-ledger"))', env=env
    )
    assert version.strip()

    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site(tool_env, base, "slurm", remote_python=str(python))
    shape(repo)
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)

    def cli(*args):
        return json.loads(run(str(command), *args, "--json", cwd=repo, env=env))["result"]

    run_id = cli("submit", "submit.toml")["run_id"]
    assert cli("wait", run_id, "--poll", "0.2", "--deadline", "45s")["verdict"] == "done"
    fetched = cli("fetch", run_id)
    assert (Path(fetched["destination"]) / "output" / "result").read_text() == "joined"
    shown = cli("show", run_id)
    assert shown["run"]["run_id"] == run_id
    assert shown["headline"] == "succeeded"
