# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Local end-to-end submissions and checkpoint recovery."""

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from rrun.cli import main
from rrun.client import Client, InProcessTransport
from support.sites import write_config, write_site


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def prepared(tmp_path, monkeypatch, tool_env, scheduler):
    import pwd

    monkeypatch.setenv("RRUN_STANDIN_USER", pwd.getpwuid(os.getuid()).pw_name)
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "config", "user.email", "example@example.invalid")
    git(repo, "config", "user.name", "Example")
    (repo / "rrun-project.toml").write_text(
        'schema=1\n[project]\nkey="proj"\nid="' + "a" * 32 + '"\n[defaults]\nsite="test"\n'
    )
    (repo / "run.sh").write_text("#!/bin/bash\nexit 0\n")
    (repo / "run.sh").chmod(0o755)
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n')
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "initial")
    root, scratch = tmp_path / "root", tmp_path / "scratch"
    scratch.mkdir()
    write_config(
        tool_env, aliases={"test": "local"}, values={"store": {"home": "local", "path": str(tmp_path / "store")}}
    )
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={"scheduler": {"driver": "slurm"}, "storage": {"root": str(root), "scratch": {"default": str(scratch)}}},
    )
    client = Client(tmp_path / "client", InProcessTransport(tmp_path / "store"), {"kind": "person", "user": "alice"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "proj"})["ok"]
    monkeypatch.chdir(repo)
    return repo, scheduler, tmp_path


def invoke(capsys, *args):
    code = main(["submit", *args, "--json"])
    captured = capsys.readouterr()
    return code, json.loads(captured.out)


def test_single_job_submits_and_seals_inline(prepared, capsys):
    repo, scheduler, tmp_path = prepared
    code, result = invoke(capsys, "submit.toml")
    assert code == 0, result
    value = result["result"]
    assert len(value["jobs"]) == 1
    assert value["seal_job"] is None
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    run_dir = Path(value["run_directory"])
    launch = json.loads((run_dir / "launch.json").read_text())
    assert launch["inline_seal"] is True
    scheduler.wait("slurm", value["jobs"][0]["id"], "COMPLETED")
    assert list((run_dir / "state").glob("seal.*.json"))
    assert json.loads((run_dir / "launch-record.json").read_text())["run_id"] == value["run_id"]
    code, repeated = invoke(capsys, "--resume", value["run_id"])
    assert code == 0, repeated
    assert repeated["result"] == value
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_two_jobs_one_array_submits_one_seal(prepared, capsys):
    repo, scheduler, tmp_path = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "jobs")
    code, result = invoke(capsys, "submit.toml")
    assert code == 0, result
    value = result["result"]
    assert len(value["jobs"]) == 2
    assert value["seal_job"]["name"] == "seal"
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 3
    scheduler.wait("slurm", value["seal_job"]["id"], "COMPLETED")
    assert list((Path(value["run_directory"]) / "state").glob("seal.*.json"))


def test_failed_array_cancels_afterok_join_and_runs_seal(prepared, capsys):
    repo, scheduler, _ = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n'
        '[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="join"\nafter={map="ok"}\n'
    )
    (repo / "run.sh").write_text('#!/bin/bash\n[[ "$RUN_TASK_INDEX" != 1 ]]\n')
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "fail one predecessor task")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    submitted = reply["result"]
    assert main(["wait", submitted["run_id"], "--deadline", "10s", "--poll", "0.1", "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "wait_failed"
    scheduler.wait("slurm", submitted["jobs"][1]["id"], "CANCELLED")
    scheduler.wait("slurm", submitted["seal_job"]["id"], "COMPLETED")
    assert (Path(submitted["run_directory"]) / "state/seal.1.json").exists()


@pytest.mark.parametrize("accounting", [True, False])
def test_partial_submission_keeps_accepted_job_for_cancel_and_abandon(prepared, capsys, monkeypatch, accounting):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    monkeypatch.setenv("RRUN_STANDIN_CPU_LIMIT", "4")
    scheduler.accounting(accounting)
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n'
        '[[job]]\nname="first"\n[[job]]\nname="second"\nresources={cpus=9}\n[[job]]\nname="third"\n'
    )
    (repo / "run.sh").write_text("#!/bin/bash\nexec sleep 60\n")
    git(repo, "add", "submit.toml", "run.sh")
    git(repo, "commit", "-qm", "reject the second job")
    code, reply = invoke(capsys, "submit.toml")
    assert code == (1 if accounting else 5), reply
    assert reply["error"]["code"] == ("submit_rejected" if accounting else "submit_unknown")
    run_id = reply["result"]["run_id"]
    assert reply["result"]["job"] == "second"
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as db:
        first = db.execute("SELECT scheduler_job_id FROM jobs WHERE job_name='first'").fetchone()[0]
    assert first == "1"
    assert main(["abandon", run_id, "--reason", "partial submission", "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "abandon_jobs_active"
    scheduler.accounting(True)
    assert main(["cancel", run_id, "--reason", "partial submission", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["cancelled"][0]["outcome"] == "cancelled"
    scheduler.wait("slurm", first, "CANCELLED")

    if not accounting:
        code, reply = invoke(capsys, "--resume", run_id)
        assert code == 1, reply
        assert reply["error"]["code"] == "submit_rejected"
    assert "CPUs per task exceed the site limit of 4" in reply["error"]["message"]
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as db:
        assert db.execute("SELECT job_name, outcome, scheduler_job_id FROM jobs ORDER BY ordinal").fetchall() == [
            ("first", "cancelled", first),
            ("second", "cancelled", None),
            ("third", "cancelled", None),
            ("seal", "cancelled", None),
        ]
    assert main(["abandon", run_id, "--reason", "scheduler refused the plan", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["abandoned"]
    assert {row["id"] for row in scheduler.rows("slurm")} == {int(first)}


@pytest.mark.parametrize(
    "checkpoint",
    [
        "submit.registered",
        "submit.rundir",
        "submit.intent",
        "ep.token_claimed",
        "ep.scheduler_returned",
        "submit.job_ids",
    ],
)
def test_checkpoint_resume_never_duplicates(prepared, checkpoint):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "jobs")
    interrupted = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=" + checkpoint}, cwd=repo
    )
    assert interrupted.returncode == 86, (interrupted.stdout, interrupted.stderr)
    # Two payload jobs and the seal job are planned; no case may ever exceed three.
    counts = [len({row["id"] for row in scheduler.rows("slurm")})]
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 0, (resumed.stdout, resumed.stderr)
    result = json.loads(resumed.stdout)["result"]
    assert len(result["jobs"]) == 2 and result["seal_job"] is not None
    counts.append(len({row["id"] for row in scheduler.rows("slurm")}))
    again = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert again.returncode == 0, (again.stdout, again.stderr)
    assert json.loads(again.stdout)["result"]["jobs"] == result["jobs"]
    counts.append(len({row["id"] for row in scheduler.rows("slurm")}))
    assert counts[0] <= 3 and counts[1:] == [3, 3]


def test_lost_reply_resume_records_existing_jobs(prepared, capsys, monkeypatch):
    from rrun.common.output import ToolError
    from rrun.drivers.slurm import SlurmDriver

    repo, scheduler, tmp_path = prepared
    original = SlurmDriver.submit

    def cut_reply(self, session, *, request):
        original(self, session, request=request)
        raise ToolError("scheduler_down", "submit reply was lost", exit_class="unreachable")

    monkeypatch.setattr(SlurmDriver, "submit", cut_reply)
    code, failed = invoke(capsys, "submit.toml")
    assert code != 0, failed
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    monkeypatch.setattr(SlurmDriver, "submit", original)
    code, recovered = invoke(capsys, "--resume", "@last")
    assert code == 0, recovered
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    assert recovered["result"]["jobs"][0]["id"] == "1"


def test_resume_from_refuses_cleaned_source(prepared, capsys):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    code, source = invoke(capsys, "submit.toml")
    assert code == 0, source
    source_id = source["result"]["run_id"]
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as connection:
        connection.execute("UPDATE runs SET site_data_state = 'cleaned' WHERE run_id = ?", (source_id,))
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\nresume_from="' + source_id + '"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resume source")
    code, failed = invoke(capsys, "submit.toml")
    assert code == 3, failed
    assert failed["error"]["code"] == "checkpoint_unavailable"
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_claimed_token_started_without_job_is_unknown(prepared):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=ep.token_claimed"}, cwd=repo
    )
    assert stopped.returncode == 86
    marker = next((tmp_path / "root").glob("proj/runs/*/state")) / "submit.main.started"
    marker.write_text("started\n")
    scheduler.accounting(False)
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 5, (resumed.stdout, resumed.stderr)
    result = json.loads(resumed.stdout)
    assert result["error"]["code"] == "submit_unknown"
    assert result["result"]["job"] == "main"
    assert not scheduler.rows("slurm")


def test_resume_from_freezes_source_checkpoint(prepared, capsys):
    repo, scheduler, tmp_path = prepared
    code, source = invoke(capsys, "submit.toml")
    assert code == 0, source
    source_id = source["result"]["run_id"]
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\nresume_from="' + source_id + '"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resume source")
    code, successor = invoke(capsys, "submit.toml")
    assert code == 0, successor
    launch = json.loads((Path(successor["result"]["run_directory"]) / "launch.json").read_text())
    assert launch["dir_resume_checkpoint"] == str(Path(source["result"]["run_directory"]) / "checkpoint")
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 2


def test_registered_resume_rebuilds_frozen_commit_after_head_moves(prepared):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.registered"}, cwd=repo
    )
    assert stopped.returncode == 86
    (repo / "run.sh").write_text("#!/bin/bash\nexit 42\n")
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "later commit")
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 0, (resumed.stdout, resumed.stderr)
    result = json.loads(resumed.stdout)["result"]
    scheduler.wait("slurm", result["jobs"][0]["id"], "COMPLETED")
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_torque_array_dependencies_and_seal(prepared, capsys, tool_env):
    repo, scheduler, tmp_path = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "torque"},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "jobs")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["id"] == "1[].server"
    scheduler.wait("torque", result["seal_job"]["id"], "COMPLETED")
    assert len({row["id"] for row in scheduler.rows("torque")}) == 3


def test_resume_refuses_changed_driver_after_run_directory(prepared, tool_env):
    from support.launcher import run_launched

    repo, scheduler, tmp_path = prepared
    stopped = run_launched(
        "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.rundir"}, cwd=repo
    )
    assert stopped.returncode == 86
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "torque"},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    resumed = run_launched("rrun", ["submit", "--resume", "@last", "--json"], cwd=repo)
    assert resumed.returncode == 3, (resumed.stdout, resumed.stderr)
    assert json.loads(resumed.stdout)["error"]["code"] == "submit_driver_changed"
    assert not scheduler.rows("slurm") and not scheduler.rows("torque")


@pytest.mark.parametrize(
    ("driver", "overrides", "term_wait"),
    [
        ("slurm", {"CPUs/Task": "3", "NumCPUs": "3", "MinMemoryNode": "3G", "TimeLimit": "02:30:00"}, 25),
        (
            "torque",
            {"Resource_List.nodes": "1:ppn=3", "Resource_List.mem": "3gb", "Resource_List.walltime": "02:30:00"},
            1,
        ),
    ],
)
def test_scheduler_allocation_is_frozen_beside_request(
    prepared, capsys, tool_env, monkeypatch, driver, overrides, term_wait
):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": driver},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    monkeypatch.setenv("RRUN_STANDIN_ACCEPTED_JSON", json.dumps(overrides))
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\nmemory="1G"\nwalltime="01:00:00"\n'
    )
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resources")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["allocation"] == {"cpus": 3, "memory": 3072, "walltime": 9000}
    launch = json.loads((Path(result["run_directory"]) / "launch.json").read_text())
    assert launch["term_wait_seconds"] == term_wait
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as conn:
        rows = conn.execute(
            "SELECT canonical_key, requested_value, accepted_value FROM job_resources "
            "WHERE run_id = ? ORDER BY canonical_key",
            (result["run_id"],),
        ).fetchall()
    assert rows == [("cpus", "2", "3"), ("memory", "1024", "3072"), ("walltime", "3600", "9000")]
    status = main(["job", result["run_id"], "--json"])
    observed = json.loads(capsys.readouterr().out)
    assert status == 0, observed
    visible = {
        entry["canonical_key"]: (entry["requested_value"], entry["accepted_value"])
        for entry in observed["result"]["jobs"][0]["resources"]
    }
    assert visible == {"cpus": ("2", "3"), "memory": ("1024", "3072"), "walltime": ("3600", "9000")}
    code, repeated = invoke(capsys, "--resume", result["run_id"])
    assert code == 0 and repeated["result"] == result
    assert len({row["id"] for row in scheduler.rows(driver)}) == 1


def test_allocation_missing_is_null_in_store_and_result(prepared, capsys, monkeypatch):
    import sqlite3

    repo, scheduler, tmp_path = prepared
    monkeypatch.setenv(
        "RRUN_STANDIN_ACCEPTED_JSON", json.dumps({"CPUs/Task": None, "NumCPUs": None, "MinMemoryNode": None})
    )
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\nmemory="1G"\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resources")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["allocation"] == {"cpus": None, "memory": None}
    with sqlite3.connect(tmp_path / "store" / "store.sqlite3") as conn:
        rows = conn.execute(
            "SELECT requested_value, accepted_value FROM job_resources WHERE run_id = ? ORDER BY canonical_key",
            (result["run_id"],),
        ).fetchall()
    assert rows == [("2", None), ("1024", None)]
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1


def test_direct_launch_freezes_eighty_second_term_wait(prepared, capsys, tool_env, monkeypatch):
    from rrun.drivers.direct import DirectDriver

    repo, scheduler, tmp_path = prepared
    write_site(
        tool_env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "direct"},
            "storage": {"root": str(tmp_path / "root"), "scratch": {"default": str(tmp_path / "scratch")}},
        },
    )
    monkeypatch.setattr(
        DirectDriver,
        "submit",
        lambda self, session, *, request: {
            "status": "submitted",
            "ids": {"main": "direct-0123456789ab"},
            "allocations": {"main": {}},
        },
    )
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    launch = json.loads((Path(reply["result"]["run_directory"]) / "launch.json").read_text())
    assert launch["term_wait_seconds"] == 80


def test_failed_scheduler_allocation_read_records_null_without_resubmitting(prepared, capsys, monkeypatch):
    from rrun.endpoint import submit

    repo, scheduler, tmp_path = prepared
    (repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\n')
    git(repo, "add", "submit.toml")
    git(repo, "commit", "-qm", "resources")
    original = submit._run
    monkeypatch.setattr(
        submit, "_run", lambda argv: (1, "", "query failed") if argv[0] == "scontrol" else original(argv)
    )
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    assert result["jobs"][0]["allocation"] == {"cpus": None}
    code, repeated = invoke(capsys, "--resume", result["run_id"])
    assert code == 0 and repeated["result"] == result
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
