# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import subprocess

import pytest

from rrun.cli import main
from rrun.client import InProcessTransport
from support.sites import write_config, write_site


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def project(tmp_path, monkeypatch, tool_env):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "config", "user.email", "a@example.invalid")
    git(repo, "config", "user.name", "Example")
    (repo / "rrun-project.toml").write_text(
        'schema=1\n[project]\nkey="proj"\nid="' + "a" * 32 + '"\n[defaults]\nsite="test"\n'
    )
    (repo / "run.sh").write_text("#!/bin/bash\necho ready\n")
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\n[resources]\ncpus=2\nmemory="1G"\nwalltime="01:00:00"\n'
    )
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "initial")
    write_config(tool_env, values={"store": {"home": "local", "path": str(tmp_path / "store")}})
    write_site(
        tool_env,
        "test",
        tables={
            "scheduler": {"driver": "slurm"},
            "storage": {"root": "/site/runs", "scratch": {"fast": "/site/scratch"}},
            "submit": {"defaults": {"nodes": 1}},
        },
    )
    monkeypatch.chdir(repo)
    return repo


def invoke(capsys, *args):
    status = main(["submit", *args, "--json"])
    output = capsys.readouterr()
    return status, json.loads(output.out)


def test_dry_run_no_site_session_and_no_registration(project, monkeypatch, capsys):
    import rrun.common.session
    import sqlite3

    def fail(*args, **kwargs):
        raise AssertionError("site session opened")

    monkeypatch.setattr(rrun.common.session, "open_site_session", fail)
    status, output = invoke(capsys, "submit.toml", "--dry-run", "--cpus", "4", "--expect", "output/*.csv")
    assert status == 0, output
    result = output["result"]
    assert result["spec"]["job"][0]["resources"] == {"cpus": 4, "memory": 1024, "walltime": 3600, "nodes": 1}
    assert result["kind_policy"]["kind"] == "validation"
    assert result["findings"] == []
    assert result["storage"]["root"] == "/site/runs"
    assert result["spec_text"] == json.dumps(result["spec"], sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    with sqlite3.connect(project.parent / "store/store.sqlite3") as conn:
        assert conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 0


def test_pins_file_gives_the_spec_of_the_same_table(project, capsys):
    built = '[pins.environment]\nname="env"\nbuilt=2026-12-01T10:00:00Z\n'
    inputs = '[[pins.input]]\nname="loans"\nidentity="v1"\nrows=3\n'
    spec = project / "submit.toml"
    spec.write_text(spec.read_text() + built + inputs)
    git(project, "commit", "-qam", "pins")
    status, output = invoke(capsys, "submit.toml", "--dry-run")
    assert status == 0, output
    expected = output["result"]["spec_text"]
    pins = {
        "environment": {"name": "env", "built": "2026-12-01T10:00:00+00:00"},
        "input": [{"name": "loans", "identity": "v1", "rows": 3}],
    }
    assert output["result"]["spec"]["pins"] == pins

    # The files lie outside the project and are not committed.
    files = {"pins.toml": (built + inputs).replace("pins.", ""), "pins.json": json.dumps(pins), "none.json": "{}"}
    for name, content in files.items():
        (project.parent / name).write_text(content)
        status, output = invoke(capsys, "submit.toml", "--dry-run", "--pins", str(project.parent / name))
        assert status == 0, output
        if name == "none.json":
            # The file takes the place of the spec's table, and an empty table is left out.
            assert "pins" not in output["result"]["spec"]
        else:
            assert output["result"]["spec_text"] == expected
    status, output = invoke(capsys, "submit.toml", "--dry-run", "--pins", str(project.parent / "pins.yaml"))
    assert status == 2 and ".toml or .json" in output["error"]["message"]


def test_submit_without_spec_leaves_store_absent(project, capsys):
    store = project.parent / "store"
    assert not store.exists()
    status, output = invoke(capsys)
    assert status == 2, output
    assert output["error"]["code"] == "spec_invalid"
    assert not store.exists()


def test_fresh_submit_checks_store_version_before_building_snapshot(project, monkeypatch, capsys):
    from rrun.mover import snapshot

    original_send = InProcessTransport.send
    operations = []

    def send(self, request):
        operations.append(request["op"])
        reply = original_send(self, request)
        if request["op"] == "store.hello":
            for entry in reply["result"]["operations"]:
                if entry["name"] == "run.register":
                    entry["version"] = 1
        return reply

    def unexpected_snapshot(*args, **kwargs):
        pytest.fail("submission built a snapshot before checking store capabilities")

    monkeypatch.setattr(InProcessTransport, "send", send)
    monkeypatch.setattr(snapshot, "build_snapshot", unexpected_snapshot)
    status, output = invoke(capsys, "submit.toml")
    assert status == 3, output
    assert output["error"]["code"] == "store_too_old"
    assert output["error"]["fix"] == "upgrade rrun on this machine"
    assert operations == ["store.hello"]


def test_kind_required(project, capsys):
    status, output = invoke(capsys, "submit.toml", "--dry-run", "--kind", "production")
    assert status == 3
    assert output["error"]["code"] == "expect_required"
    assert "--expect" in output["error"]["message"]


def test_uncommitted_change_is_refused(project, capsys):
    (project / "run.sh").write_text("echo changed\n")
    status, output = invoke(capsys, "submit.toml", "--dry-run")
    assert status == 3
    assert output["error"]["code"] == "repository_unclean"


def test_text_output(project, capsys):
    assert main(["submit", "submit.toml", "--dry-run"]) == 0
    output = capsys.readouterr().out
    assert "Job: main" in output
    assert "#SBATCH --cpus-per-task=2" in output
    assert "Submit: sbatch" in output


def test_findings_block_and_waiver_is_carried(project, capsys):
    (project / "run.sh").write_text("#!/bin/bash\ntouch /tmp/stray\n")
    git(project, "add", "run.sh")
    git(project, "commit", "-qm", "exercise check")
    status, output = invoke(capsys, "submit.toml", "--dry-run")
    assert status == 3
    assert output["error"]["code"] == "payload_findings"
    assert output["result"]["findings"][0]["check_name"] == "write_outside"
    status, output = invoke(capsys, "submit.toml", "--dry-run", "--waive", "write_outside:proj/run.sh=fixture")
    assert status == 0, output
    finding = output["result"]["findings"][0]
    assert finding["waived"] and finding["waiver_reason"] == "fixture" and finding["waiver_actor"]


@pytest.mark.parametrize(
    "places,words",
    [
        ({"fast": "/site/fast", "big": "/site/big"}, ("among fast, big", "--scratch", "'default'")),
        ({}, ("no scratch place and no node scratch", "capabilities.node_scratch")),
    ],
    ids=["two-places", "no-place"],
)
def test_run_without_a_scratch_to_use_is_refused_before_registration(
    project, monkeypatch, capsys, tool_env, places, words
):
    import rrun.common.session

    def fail(*args, **kwargs):
        raise AssertionError("site session opened")

    monkeypatch.setattr(rrun.common.session, "open_site_session", fail)
    storage = {"root": "/site/runs", "scratch": places}
    write_site(tool_env, "test", tables={"scheduler": {"driver": "slurm"}, "storage": storage})
    for flags in (["--dry-run"], []):
        status, output = invoke(capsys, "submit.toml", *flags)
        assert status != 0 and output["error"]["code"] == "spec_invalid", output
        assert all(word in output["error"]["message"] for word in words), output
    assert not (project.parent / "store/store.sqlite3").exists()


def test_storage_resolver_not_run(project, capsys, tool_env):
    write_site(
        tool_env,
        "test",
        tables={"scheduler": {"driver": "slurm"}, "storage": {"resolver": ["this-command-must-not-run"]}},
    )
    status, output = invoke(capsys, "submit.toml", "--dry-run")
    assert status == 0, output
    assert output["result"]["storage"] == {"status": "unresolved", "root": None, "scratch": None}


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_three_job_plan_commands_are_accepted(project, capsys, tool_env, scheduler, driver):
    storage = {"root": "/site/runs", "scratch": {"fast": "/site/scratch"}}
    write_site(tool_env, "test", tables={"scheduler": {"driver": driver}, "storage": storage})
    (project / "submit.toml").write_text("""kind="validation"
entrypoint="run.sh"
[resources]
cpus=2
memory="1G"
walltime="01:00:00"
[[job]]
name="compose"
array="0-2%2"
[[job]]
name="join"
after={compose="ok"}
[[job]]
name="summarize"
after={compose="any", join="ok"}
""")
    git(project, "add", "submit.toml")
    git(project, "commit", "-qm", "three jobs")
    status, output = invoke(capsys, "submit.toml", "--dry-run")
    assert status == 0, output
    plan = output["result"]
    run_dir = project.parent / "site-run"
    (run_dir / "state").mkdir(parents=True)
    ids = {}
    for job in plan["jobs"]:
        script = run_dir / f"job.{job['name']}.sh"
        script.write_text("#!/bin/bash\n" + "\n".join(job["directives"]) + "\nexit 0\n")
        script.chmod(0o755)
        argv = []
        for item in job["argv"]:
            item = (
                item.replace("{run_dir}", str(run_dir))
                .replace("{run_id}", "proj/20261206T0000Z-1a2b3c")
                .replace("RRUNID", "1a2b3c")
            )
            for predecessor, job_id in ids.items():
                item = item.replace("{" + predecessor + "}", job_id)
            argv.append(item)
        ids[job["name"]] = scheduler.command(*argv).stdout.strip()
    scheduler.wait(driver, ids["summarize"], "COMPLETED")
    rows = scheduler.rows(driver)
    assert len(rows) == 5
    assert len([r for r in rows if r["index"] is not None]) == 3
    assert all(job in ids for job in ("compose", "join", "summarize"))
    if driver == "torque":
        compose = [row for row in rows if row["index"] is not None]
        assert all(
            row["variables"] == {"RRUN_RUN_ID": "proj/20261206T0000Z-1a2b3c", "RRUN_JOB": "compose"} for row in compose
        )
        assert len(list((run_dir / "state").glob("r1a2b3c-compose.o*"))) == 3
        assert len(list((run_dir / "state").glob("r1a2b3c-compose.e*"))) == 3
        assert (
            "RRUN_RUN_ID=proj/20261206T0000Z-1a2b3c,RRUN_JOB=compose" in scheduler.command("qstat", "-x", "-t").stdout
        )
        assert "afterokarray:{compose}" in plan["jobs"][1]["argv"][-2]
        assert "afteranyarray:{compose}" in plan["jobs"][2]["argv"][-2]
        assert "afterok:{join}" in plan["jobs"][2]["argv"][-2]


def test_remote_store_is_read_and_no_site_contacted(project, capsys, tool_env, monkeypatch):
    import rrun.client.transport
    import rrun.common.session

    write_config(tool_env, values={"store": {"home": "storehost", "path": "/srv/ledger"}})
    write_site(tool_env, "storehost", tables={"scheduler": {"driver": "direct"}, "storage": {"root": "/srv/runs"}})
    operations = []

    def send(self, request):
        operations.append(request["op"])
        policy = {"kind": "validation", "expect_required": False, "suggested_cleanup_days": None}
        return {"ok": True, "result": policy}

    def no_site(*args, **kwargs):
        raise AssertionError("job site contacted")

    monkeypatch.setattr(rrun.client.transport.SSHStoreTransport, "send", send)
    monkeypatch.setattr(rrun.common.session.Session, "open", no_site)
    status, output = invoke(capsys, "submit.toml", "--dry-run")
    assert status == 0, output
    assert operations == ["kinds.effective"]
