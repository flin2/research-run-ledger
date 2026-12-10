# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise retries on the local scheduler."""

import json
from pathlib import Path

from rrun.cli import main
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401


def test_inline_retry_supersedes_seal(prepared, capsys):  # noqa: F811
    from argparse import Namespace
    from datetime import datetime, timezone

    from rrun.commands.admin import build_client
    from rrun.commands.observe import observe_sites
    from rrun.sites.config import load_ledger_config

    repo, scheduler, tmp = prepared
    (repo / "run.sh").write_text(
        '#!/bin/bash\nif [[ ! -f "$DIR_RUN/output/marker" ]]; then touch "$DIR_RUN/output/marker"; exit 1; fi\nexit 0\n'
    )
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "fail once")
    assert main(["submit", "submit.toml", "--json"]) == 0
    submission = json.loads(capsys.readouterr().out)["result"]
    scheduler.wait("slurm", submission["jobs"][0]["id"], "FAILED")
    run = submission["run_id"]
    assert (Path(submission["run_directory"]) / "state/seal.1.json").exists()
    config = load_ledger_config()
    site = observe_sites(
        build_client(Namespace(actor=None), config), config, ["test"], now=datetime.now(timezone.utc), timeout=10
    )
    assert site["test"]["status"] == "observed", site
    assert main(["resubmit", run, "--failed", "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "resubmit_unsealed"
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    assert main(["resubmit", run, "--failed", "--resource", "queue=unsupported", "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "resource_unsupported"
    with Store(tmp / "store") as store:
        assert store.connection.execute("SELECT count(*) FROM jobs WHERE role='retry'").fetchone()[0] == 0
    assert main(["resubmit", run, "--failed", "--cpus", "2", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["seal_job"] is None
    scheduler.wait("slurm", result["retry_jobs"][0]["id"], "COMPLETED")
    assert main(["wait", run, "--poll", "0.1", "--json"]) == 0
    capsys.readouterr()
    with Store(tmp / "store") as store:
        fact = store.connection.execute(
            "SELECT jobs_state, current_seal_number FROM runs WHERE run_id=?", (run,)
        ).fetchone()
        assert tuple(fact) == ("succeeded", 2)
        assert (
            store.connection.execute(
                "SELECT superseded_by FROM seals WHERE run_id=? AND seal_number=1", (run,)
            ).fetchone()[0]
            == 2
        )


def test_rejected_retry_can_reconcile_and_register_next_batch(prepared, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, tmp = prepared
    monkeypatch.setenv("RRUN_STANDIN_CPU_LIMIT", "4")
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n')
    (repo / "run.sh").write_text(
        '#!/bin/bash\nif [[ "$RUN_TASK_INDEX" == 1 && ! -f "$DIR_RUN/output/marker" ]]; then\n'
        '  touch "$DIR_RUN/output/marker"; exit 1\nfi\n'
    )
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "fail one array task once")
    assert main(["submit", "submit.toml", "--json"]) == 0
    submitted = json.loads(capsys.readouterr().out)["result"]
    run = submitted["run_id"]
    scheduler.wait("slurm", submitted["seal_job"]["id"], "COMPLETED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()

    assert main(["resubmit", run, "--failed", "--cpus", "9", "--json"]) == 1
    rejected = json.loads(capsys.readouterr().out)
    assert rejected["error"]["code"] == "resubmit_rejected"
    assert "CPUs per task exceed the site limit of 4" in rejected["error"]["message"]
    with Store(tmp / "store") as store:
        rows = store.connection.execute(
            "SELECT scheduler_job_id, outcome, evidence_note FROM jobs WHERE ordinal >= 2 ORDER BY ordinal"
        ).fetchall()
        assert len(rows) == 2
        note = rejected["result"]["reason"]
        assert [tuple(row) for row in rows] == [(None, "cancelled", note)] * 2
        assert tuple(store.connection.execute("SELECT jobs_state, outputs_state FROM runs").fetchone()) == (
            "failed",
            "open",
        )
        assert store.connection.execute("SELECT COUNT(*) FROM events WHERE kind='resubmit.rejected'").fetchone()[0] == 1

    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    assert main(["resubmit", run, "--failed", "--cpus", "2", "--json"]) == 0
    retried = json.loads(capsys.readouterr().out)["result"]
    assert retried["resubmit_number"] == 2
    assert retried["retry_jobs"][0]["indices"] == [1]
    scheduler.wait("slurm", retried["seal_job"]["id"], "COMPLETED")
    assert main(["wait", run, "--deadline", "10s", "--poll", "0.1", "--json"]) == 0


def test_slurm_rejection_and_corrected_retry_without_accounting(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, _base = prepared
    scheduler.accounting(False)
    monkeypatch.setenv("RRUN_STANDIN_CPU_LIMIT", "4")
    site = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    site.write_text(site.read_text() + "\n[capabilities]\naccounting=false\n")
    (repo / "run.sh").write_text(
        '#!/bin/bash\nif [[ ! -f "$DIR_RUN/output/marker" ]]; then touch "$DIR_RUN/output/marker"; exit 1; fi\nexit 0\n'
    )
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "fail once")
    assert main(["submit", "submit.toml", "--json"]) == 0
    submitted = json.loads(capsys.readouterr().out)["result"]
    run = submitted["run_id"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()

    assert main(["resubmit", run, "--failed", "--cpus", "9", "--json"]) == 1
    rejected = json.loads(capsys.readouterr().out)
    assert rejected["error"]["code"] == "resubmit_rejected"
    assert "CPUs per task exceed the site limit of 4" in rejected["error"]["message"]
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    assert main(["resubmit", run, "--failed", "--cpus", "2", "--json"]) == 0
    retried = json.loads(capsys.readouterr().out)["result"]
    assert retried["resubmit_number"] == 2
    scheduler.wait("slurm", retried["retry_jobs"][0]["id"], "COMPLETED")
    assert main(["wait", run, "--deadline", "10s", "--poll", "0.1", "--json"]) == 0


def test_array_retry_checkpoint_and_refetch(prepared, capsys):  # noqa: F811
    from support.launcher import run_launched

    repo, scheduler, tmp = prepared
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-3"\n')
    (repo / "run.sh").write_text(
        '#!/bin/bash\n[[ "$RUN_JOB" == map ]] || exit 2\n'
        'if [[ "$RUN_TASK_INDEX" == 1 && ! -f "$DIR_RUN/output/marker" ]]; then '
        'touch "$DIR_RUN/output/marker"; exit 1; fi\nexit 0\n'
    )
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "array fail once")
    assert main(["submit", "submit.toml", "--json"]) == 0
    submission = json.loads(capsys.readouterr().out)["result"]
    scheduler.wait("slurm", submission["seal_job"]["id"], "COMPLETED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    run = submission["run_id"]
    assert main(["fetch", run, "--json"]) == 0
    capsys.readouterr()
    stopped = run_launched(
        "rrun",
        ["resubmit", run, "--failed", "--cpus", "2", "--json"],
        env={"RRUN_TEST": "checkpoint=resubmit.submitted"},
        cwd=repo,
    )
    assert stopped.returncode == 86, (stopped.stdout, stopped.stderr)
    assert main(["resubmit", run, "--failed", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["retry_jobs"][0]["indices"] == [1]
    script = Path(submission["run_directory"]) / "state" / ("resubmit.1." + result["retry_jobs"][0]["name"] + ".sh")
    assert "#SBATCH --cpus-per-task=2" in script.read_text()
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 4
    scheduler.wait("slurm", result["seal_job"]["id"], "COMPLETED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    with Store(tmp / "store") as store:
        fact = store.connection.execute(
            "SELECT jobs_state, current_seal_number, retrieval_state FROM runs WHERE run_id=?", (run,)
        ).fetchone()
        assert tuple(fact) == ("succeeded", 2, "none")
        assert (
            store.connection.execute(
                "SELECT requested_value FROM job_resources WHERE run_id=? AND job_name=? AND canonical_key='cpus'",
                (run, result["retry_jobs"][0]["name"]),
            ).fetchone()[0]
            == "2"
        )
    assert main(["fetch", run, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["seal_number"] == 2


def test_torque_array_retry(prepared, capsys, tool_env):  # noqa: F811
    import sys
    from support.sites import write_site

    repo, scheduler, tmp = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "torque"},
            "storage": {"root": str(tmp / "root"), "scratch": {"default": str(tmp / "scratch")}},
        },
    )
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-3"\n')
    (repo / "run.sh").write_text(
        '#!/bin/bash\n[[ "$RUN_JOB" == map ]] || exit 2\n'
        'if [[ "$RUN_TASK_INDEX" == 1 && ! -f "$DIR_RUN/output/marker" ]]; then '
        'touch "$DIR_RUN/output/marker"; exit 1; fi\nexit 0\n'
    )
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "array fail once")
    assert main(["submit", "submit.toml", "--json"]) == 0
    submission = json.loads(capsys.readouterr().out)["result"]
    scheduler.wait("torque", submission["seal_job"]["id"], "COMPLETED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    run = submission["run_id"]
    assert main(["resubmit", run, "--failed", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["retry_jobs"][0]["indices"] == [1]
    scheduler.wait("torque", result["seal_job"]["id"], "COMPLETED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    with Store(tmp / "store") as store:
        assert tuple(
            store.connection.execute(
                "SELECT jobs_state, current_seal_number FROM runs WHERE run_id=?", (run,)
            ).fetchone()
        ) == ("succeeded", 2)
