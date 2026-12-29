# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise retries on the local scheduler."""

import json
from pathlib import Path
import sys
import tomllib

import pytest

from clean.test_clean_integration import as_written_by_0_2_0
from rrun.cli import main
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401
from support.sites import write_site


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


@pytest.mark.parametrize("schema", [1, 2])
def test_retry_uses_its_own_resources(prepared, capsys, tool_env, schema):  # noqa: F811
    repo, scheduler, tmp = prepared
    storage = {"root": str(tmp / "root"), "scratch": {"default": str(tmp / "scratch")}, "machine": "cluster1"}
    write_site(tool_env, "test", python=sys.executable, tables={"scheduler": {"driver": "slurm"}, "storage": storage})
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\nwalltime="01:00:00"\n'
    )
    (repo / "run.sh").write_text(
        '#!/bin/bash\necho "$RUN_CPUS"\ncat "$DIR_SCRATCH/.scratch-owner.toml" || true\nexit 1\n'
    )
    git(repo, "commit", "-qam", "report resources")
    assert main(["submit", "submit.toml", "--json"]) == 0
    submitted = json.loads(capsys.readouterr().out)["result"]
    run_dir = Path(submitted["run_directory"])
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "FAILED")
    assert main(["reconcile", "--site", "test", "--json"]) == 0
    capsys.readouterr()
    if schema == 1:
        as_written_by_0_2_0(run_dir, launcher=None)
    override = ["--resource", "cpus=8", "--resource", "walltime=10-00:00:00"]
    assert main(["resubmit", submitted["run_id"], "--failed", *override, "--json"]) == 0
    retry = json.loads(capsys.readouterr().out)["result"]["retry_jobs"][0]
    scheduler.wait("slurm", retry["id"], "FAILED")
    first, second = (
        (run_dir / "logs" / f"main.{job['id']}.r0.out").read_text().split("\n", 1)
        for job in (submitted["jobs"][0], retry)
    )
    assert first[0] == "2"
    (script,) = (row["script"] for row in scheduler.rows("slurm") if row["id"] == int(retry["id"]))
    if schema == 1:
        # The script stays the one that 0.2.0 would freeze, so that a batch it left unfinished can be resumed.
        assert second == ["2", ""] and "-X" not in Path(script).read_text()
        return
    assert second[0] == "8"
    for text, days in ((first[1], (7, 8)), (second[1], (17,))):
        record = tomllib.loads(text)
        assert (record["review_on"] - record["created"]).days in days


def test_node_choice_reaches_the_job_and_its_retries(prepared, capsys):  # noqa: F811
    repo, scheduler, _tmp = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[resources]\nexclude_nodes="node-17"\n'
        '[[job]]\nname="map"\narray="0-0"\nresources={only_nodes="node-[01-02]"}\n'
    )
    (repo / "run.sh").write_text('#!/bin/bash\nmkdir "$DIR_RUN/output/1" || mkdir "$DIR_RUN/output/2"\nexit 1\n')
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "fail twice")

    def node_directives(job):
        (row,) = (row for row in scheduler.rows("slurm") if row["id"] == int(job["id"]))
        script = Path(row["script"]).read_text()
        return [line for line in script.splitlines() if "--exclude=" in line or "--nodelist=" in line]

    def finish(seal):
        scheduler.wait("slurm", seal["id"], "COMPLETED")
        assert main(["reconcile", "--site", "test", "--json"]) == 0
        capsys.readouterr()

    assert main(["submit", "submit.toml", "--json"]) == 0
    submitted = json.loads(capsys.readouterr().out)["result"]
    run = submitted["run_id"]
    kept = ["#SBATCH --exclude=node-17", "#SBATCH --nodelist=node-[01-02]"]
    assert node_directives(submitted["jobs"][0]) == kept and node_directives(submitted["seal_job"]) == []
    finish(submitted["seal_job"])
    for override, expected in (
        ([], kept),
        (["--resource", "exclude_nodes=node-18,node-19"], ["#SBATCH --exclude=node-18,node-19", kept[1]]),
    ):
        assert main(["resubmit", run, "--failed", *override, "--json"]) == 0
        retried = json.loads(capsys.readouterr().out)["result"]
        assert node_directives(retried["retry_jobs"][0]) == expected
        assert node_directives(retried["seal_job"]) == []
        finish(retried["seal_job"])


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
