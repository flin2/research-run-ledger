# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Submit, seal and retrieve on the local scheduler stand-in."""

import json
import subprocess
from pathlib import Path

from rrun.cli import main
from submit.test_integration import prepared  # noqa: F401
from support.launcher import run_launched
from rrun.store import Store
from rrun.store.schema import format_time
from seal.test_store import request


def test_submit_seal_fetch_through_standin(prepared, capsys, tool_env, monkeypatch):  # noqa: F811
    repo, scheduler, tmp_path = prepared
    (repo / "run.sh").write_text('#!/bin/bash\nprintf alpha > "$DIR_RUN/output/a"\nprintf beta > "$DIR_RUN/output/b"\n')
    subprocess.run(["git", "-C", str(repo), "add", "run.sh"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "write outputs"], check=True)
    assert main(["submit", "submit.toml", "--json"]) == 0
    submitted = json.loads(capsys.readouterr().out)["result"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    run = submitted["run_id"]
    site_file = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    original_site = site_file.read_text()
    site_file.write_text(original_site + "\n[transfer]\ndirect_max_bytes = 1\n")
    assert main(["fetch", run, "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "transfer_needed"
    assert not (repo / "runs").exists()
    site_file.write_text(original_site)
    source = Path(submitted["run_directory"]) / "output/b"
    source.write_text("tampered")
    assert main(["fetch", run, "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "fetch_verification_failed"
    assert not (repo / "runs" / run.split("/")[1]).exists()
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT kind FROM retrievals").fetchone()[0] == "failed"
    source.write_text("beta")
    stopped = run_launched(
        "rrun", ["fetch", run, "--only", "output/a", "--json"], env={"RRUN_TEST": "checkpoint=fetch.copied"}, cwd=repo
    )
    assert stopped.returncode == 86, stopped.stderr
    assert main(["fetch", run, "--only", "output/a", "--json"]) == 6
    partial = json.loads(capsys.readouterr().out)["result"]
    assert (Path(partial["destination"]) / "output/a").read_text() == "alpha"
    assert main(["fetch", run, "--only", "output/a", "--json"]) == 6
    assert json.loads(capsys.readouterr().out)["result"]["files"] == "reused"
    stopped = run_launched("rrun", ["fetch", run, "--json"], env={"RRUN_TEST": "checkpoint=fetch.renamed"}, cwd=repo)
    assert stopped.returncode == 86, stopped.stderr
    assert main(["fetch", run, "--json"]) == 0
    complete = json.loads(capsys.readouterr().out)["result"]
    assert (Path(complete["destination"]) / "output/b").read_text() == "beta"
    with Store(tmp_path / "store") as store:
        seal = dict(store.connection.execute("SELECT * FROM seals WHERE run_id=? AND seal_number=1", (run,)).fetchone())
        args = {
            "run_id": run,
            "digest": seal["manifest_digest"],
            "file_count": seal["file_count"],
            "byte_total": seal["byte_total"],
            "expectations": seal["expectations_result"],
            "unmet_patterns": [],
            "seal_job": None,
            "sealed_at": format_time(),
        }
        assert store.serve(request("seal.record", args))["ok"]
        assert (
            store.connection.execute("SELECT retrieval_state FROM runs WHERE run_id=?", (run,)).fetchone()[0] == "none"
        )
    assert main(["fetch", run, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["seal_number"] == 2
    import rrun.commands.reads as reads

    monkeypatch.setattr(reads, "load_ledger_config", lambda: (_ for _ in ()).throw(AssertionError("store unavailable")))
    assert main(["show", "--card", complete["card_path"], "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["run_id"] == run
