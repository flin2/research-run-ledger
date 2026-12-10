# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise inspection through a local endpoint and the scheduler stand-in."""

import importlib.util
import json
import os
from pathlib import Path
import pwd
import sys

import pytest

from rrun.cli import main
from rrun.client.client import Client
from rrun.client.transport import InProcessTransport
from rrun.commands import inspect, observe
from rrun.common.session import open_site_session
from rrun.common.transport import LocalProcessTransport
from rrun.sites.config import load_ledger_config
from rrun.store import Store


@pytest.fixture
def setup(tmp_path, scheduler, monkeypatch):
    spec = importlib.util.spec_from_file_location("seed_runs", "tests/observe/support_runs.py")
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    config_dir = tmp_path / "config" / "rrun" / "sites"
    config_dir.mkdir(parents=True)
    user = pwd.getpwuid(os.getuid()).pw_name
    monkeypatch.setenv("RRUN_STANDIN_USER", user)
    source = Path("tests/fixtures/sites/cluster1.toml").read_text()
    source = source.replace('user = "alice"', f'user = "{user}"')
    source = source.replace('hostnames = ["login*.cluster1.example.edu"]', 'hostnames = ["*"]')
    (config_dir / "cluster1.toml").write_text(source)
    config = load_ledger_config({"XDG_CONFIG_HOME": str(tmp_path / "config"), "HOME": str(tmp_path)})
    store_path = tmp_path / "store"
    with Store(store_path):
        pass
    client = Client(tmp_path / "client", InProcessTransport(store_path), {"kind": "script"})
    release = tmp_path / "release"
    script = tmp_path / "job.sh"
    script.write_text(f"#!/bin/sh\nwhile [ ! -f '{release}' ]; do sleep 0.1; done\nexit 0\n")
    script.chmod(0o755)
    tracked = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    bare = scheduler.command("sbatch", "--parsable", str(script)).stdout.strip()
    scheduler.wait("slurm", tracked, "RUNNING")
    scheduler.wait("slurm", bare, "RUNNING")
    with Store(store_path) as store:
        run, directory = helper.seed(store, tmp_path / "runs", job_id=tracked)
        store.connection.execute("INSERT INTO job_resources VALUES (?, 'payload', 'memory', '4G', '4G')", (run,))
    (directory / "logs").mkdir()
    (directory / "logs" / "payload.log").write_text("begin\nerror example\nprogress 50%\n")
    (directory / "state" / "scheduler.log").write_text("scheduler line\n")
    (directory / "output" / "nested").mkdir(parents=True)
    (directory / "output" / "nested" / "result.txt").write_text("42\n")
    (directory / "large").write_bytes(b"a" * (inspect.MAX_BYTES + 1))
    local = LocalProcessTransport(sys.executable, cwd=tmp_path, env=scheduler.env)

    def session(site, config, **kwargs):
        return open_site_session(site, config, transport=local, **kwargs)

    monkeypatch.setattr(inspect, "load_ledger_config", lambda: config)
    monkeypatch.setattr(inspect, "build_client", lambda *args: client)
    monkeypatch.setattr(inspect, "open_site_session", session)
    monkeypatch.setattr(observe, "open_site_session", session)
    return {
        "client": client,
        "store": store_path,
        "run": run,
        "directory": directory,
        "tracked": tracked,
        "bare": bare,
        "release": release,
    }


def call(capsys, *arguments, json_output=True):
    code = main((["--json"] if json_output else []) + list(arguments))
    out = capsys.readouterr()
    return code, (json.loads(out.out) if json_output else out.out), out.err


def test_observation_commands_text_and_json(setup, scheduler, capsys):
    run, bare = setup["run"], setup["bare"]
    for argv in (
        ("queue", "cluster1"),
        ("queue",),
        ("job", run),
        ("job", "cluster1:" + bare),
        ("usage", run),
        ("usage", run, "--by", "step"),
        ("tasks", run, "--failed"),
        ("logs", run),
        ("logs", run, "--scheduler"),
        ("files", run),
        ("files", run, "**/*.txt"),
        ("files", run, "--markers"),
        ("cat", run, "output/nested/result.txt"),
        ("capacity", "cluster1"),
    ):
        code, result, error = call(capsys, *argv)
        assert code == 0, (argv, result, error)
        assert result["result"]["observed_at"].endswith("Z")
        code, text, error = call(capsys, *argv, json_output=False)
        assert code == 0, (argv, text, error)
        assert "observed_at:" in text
    _, envelope, _ = call(capsys, "queue", "cluster1")
    records = envelope["result"]["items"]
    assert any(r["job_id"] == setup["tracked"] and not r["unowned"] for r in records)
    assert any(r["job_id"] == bare and r["unowned"] for r in records)
    _, envelope, _ = call(capsys, "job", "cluster1:" + bare)
    assert envelope["result"]["jobs"][0]["executions"][0]["state"] == "running"
    _, envelope, _ = call(capsys, "files", run, "**/*.txt")
    assert [r["path"] for r in envelope["result"]["items"]] == ["output/nested/result.txt"]
    _, envelope, _ = call(capsys, "logs", run, "--grep", "errors")
    assert envelope["result"]["text"] == "error example\n"


def test_refusals_and_site_check(setup, capsys):
    run = setup["run"]
    for path, error in (("../outside", "path_outside_run"), ("large", "file_too_large")):
        code, envelope, _ = call(capsys, "cat", run, path)
        assert code == 3
        assert envelope["error"]["code"] == error
    code, envelope, _ = call(capsys, "site", "check", "cluster1")
    assert code in (4, 6)
    failed = [r for r in envelope["result"]["checks"] if not r["ok"]]
    assert failed and all(r["fix"] for r in failed)
    assert envelope["result"]["observed_at"].endswith("Z")


def test_follow_ends_in_envelope(setup, scheduler, capsys):
    setup["release"].touch()
    scheduler.wait("slurm", setup["tracked"], "COMPLETED")
    code = main(["--json", "logs", setup["run"], "--follow"])
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert code == 0
    assert lines[0]["event"] == "log.line"
    assert lines[-1]["ok"] is True
    assert lines[-1]["result"]["observed_at"].endswith("Z")


def test_bare_unreachable_does_not_write(setup, monkeypatch, capsys):
    with Store(setup["store"]) as store:
        before = store.connection.execute("SELECT count(*) FROM requests").fetchone()[0]

    def offline(*args, **kwargs):
        raise OSError("offline")

    monkeypatch.setattr(observe, "open_site_session", offline)
    code, envelope, _ = call(capsys, "job", "cluster1:" + setup["bare"])
    assert code == 4
    assert envelope["error"]["code"] == "unreachable"
    with Store(setup["store"]) as store:
        assert store.connection.execute("SELECT count(*) FROM requests").fetchone()[0] == before


def test_array_restarts_and_receipts(setup, scheduler, tmp_path, capsys):
    script = tmp_path / "array.sh"
    script.write_text('#!/bin/sh\nif [ "$SLURM_ARRAY_TASK_ID" = 2 ]; then exit 3; fi\nexit 0\n')
    script.chmod(0o755)
    job = scheduler.command("sbatch", "--parsable", "--array=1-3", str(script)).stdout.strip()
    scheduler.wait("slurm", job, "COMPLETED", index=1)
    scheduler.wait("slurm", job, "FAILED", index=2)
    scheduler.wait("slurm", job, "COMPLETED", index=3)
    scheduler.command("scontrol", "requeue", job + "_2")
    scheduler.wait("slurm", job, "FAILED", index=2, restart=1)
    with Store(setup["store"]) as store:
        store.connection.execute("UPDATE jobs SET scheduler_job_id=? WHERE run_id=?", (job, setup["run"]))
    (setup["directory"] / "state" / f"exit_status.{job}.2.r1").write_text("3\n")
    (setup["directory"] / "logs" / "payload.2.log").write_text("task two\n")
    code, envelope, _ = call(capsys, "tasks", setup["run"], "--failed")
    assert code == 0
    assert envelope["result"]["counts"] == {"succeeded": 2, "failed": 1}
    assert envelope["result"]["failed"] == [
        {"job_name": "payload", "index": 2, "restart": 1, "state": "failed", "source": "observation"}
    ]
    assert envelope["result"]["indices"] == [2]
    _, envelope, _ = call(capsys, "job", setup["run"])
    attempt = next(x for x in envelope["result"]["jobs"][0]["executions"] if x["index"] == 2 and x["restart"] == 1)
    assert attempt["exit_evidence"] == {"scheduler_state": True, "accounting_row": True, "exit_receipt": True}
    _, envelope, _ = call(capsys, "logs", setup["run"], "--task", "2")
    assert envelope["result"]["text"] == "task two\n"
    _, envelope, _ = call(capsys, "files", setup["run"], "--markers")
    assert [x["name"] for x in envelope["result"]["items"]] == [f"exit_status.{job}.2.r1"]


def test_usage_rich_accounting(setup, capsys):
    code, envelope, _ = call(capsys, "usage", setup["run"], "--by", "step")
    assert code == 0
    rows = envelope["result"]["items"]
    assert len(rows) == 1 and rows[0]["cpu_time"] == "00:00:00" and rows[0]["peak_memory"] == "0K"
    assert envelope["result"]["requests"][0]["resources"][0]["requested_value"] == "4G"


def test_live_usage_step_parser():
    from datetime import datetime, timezone
    from rrun.drivers.base import Accounting, Execution, Observation
    from rrun.drivers.slurm import SlurmDriver
    from rrun.model.evidence import JobEvidence

    class Session:
        def request(self, op, args, timeout):
            assert args["commands"][0]["argv"] == ["sstat", "-n", "-P", "-j", "37.batch", "-o", "JobID,AveCPU,MaxRSS"]
            return {"commands": [{"status": 0, "stdout": "37.batch|00:06:00|3G\n"}]}

    observation = Observation(
        "site",
        "slurm",
        datetime.now(timezone.utc),
        True,
        {("37", None, 0): Execution(JobEvidence(), "running")},
        Accounting("available"),
    )
    rows = inspect._live_usage(Session(), SlurmDriver("site"), observation, {"jobs": [{"scheduler_job_id": "37"}]})
    assert rows == [{"job_id": "37.batch", "average_cpu_time": "00:06:00", "peak_memory": "3G"}]


def test_follow_streams_appended_lines(setup, scheduler, capsys):
    import threading
    import time

    def append_then_finish():
        time.sleep(0.25)
        with (setup["directory"] / "logs" / "payload.log").open("a") as stream:
            stream.write("new error while running\n")
        time.sleep(1.5)
        setup["release"].touch()

    writer = threading.Thread(target=append_then_finish)
    writer.start()
    code = main(["--json", "logs", setup["run"], "--follow", "--grep", "errors"])
    writer.join()
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert code == 0
    assert any(x.get("text") == "new error while running" for x in lines)
    assert lines[-1]["ok"]


def test_queue_without_active_jobs_is_usage(setup, capsys):
    with Store(setup["store"]) as store:
        store.connection.execute("UPDATE jobs SET outcome='succeeded'")
    code, envelope, _ = call(capsys, "queue")
    assert code == 2 and "queue SITE" in envelope["error"]["message"]


def test_torque_resources_and_capacity(setup, scheduler, tmp_path, capsys):
    config_path = tmp_path / "config" / "rrun" / "sites" / "cluster1.toml"
    config_path.write_text(config_path.read_text().replace('driver = "slurm"', 'driver = "torque"'))
    script = tmp_path / "torque.sh"
    script.write_text("#!/bin/sh\nsleep 10\n")
    script.chmod(0o755)
    tracked = scheduler.command("qsub", str(script)).stdout.strip()
    bare = scheduler.command("qsub", str(script)).stdout.strip()
    scheduler.wait("torque", tracked, "RUNNING")
    scheduler.wait("torque", bare, "RUNNING")
    with Store(setup["store"]) as store:
        store.connection.execute("UPDATE jobs SET scheduler_job_id=? WHERE run_id=?", (tracked, setup["run"]))
    for argv in (
        ("queue", "cluster1"),
        ("job", setup["run"]),
        ("job", "cluster1:" + bare),
        ("usage", setup["run"]),
        ("capacity", "cluster1"),
    ):
        code, envelope, err = call(capsys, *argv)
        assert code == 0, (argv, envelope, err)
    _, envelope, _ = call(capsys, "usage", setup["run"])
    row = envelope["result"]["items"][0]
    assert row["cpu_time"] == "00:00:00" and row["peak_memory"] == "0kb" and row["elapsed"] is not None
    _, envelope, _ = call(capsys, "queue", "cluster1")
    assert {r["job_id"] for r in envelope["result"]["items"]} >= {tracked, bare}
    _, envelope, _ = call(capsys, "job", "cluster1:" + bare)
    assert envelope["result"]["jobs"][0]["executions"][0]["exit_evidence"]["accounting_row"]


def test_missing_log_and_disabled_accounting(setup, monkeypatch, capsys):
    (setup["directory"] / "logs" / "payload.log").unlink()
    _, envelope, _ = call(capsys, "job", setup["run"])
    assert envelope["result"]["jobs"][0]["log_missing"] is True
    code, envelope, _ = call(capsys, "logs", setup["run"])
    assert code == 3 and envelope["error"]["code"] == "log_missing"
    config_file = Path(inspect.load_ledger_config().config_dir) / "sites" / "cluster1.toml"
    config_file.write_text(config_file.read_text().replace("accounting = true", "accounting = false"))
    code, envelope, _ = call(capsys, "usage", setup["run"])
    assert code == 3 and envelope["error"]["code"] == "driver_capability_missing"


def test_bare_success_does_not_write(setup, capsys):
    with Store(setup["store"]) as store:
        before = store.connection.execute("SELECT count(*) FROM requests").fetchone()[0]
    code, envelope, _ = call(capsys, "job", "cluster1:" + setup["bare"])
    assert code == 0 and envelope["result"]["jobs"][0]["executions"]
    with Store(setup["store"]) as store:
        assert store.connection.execute("SELECT count(*) FROM requests").fetchone()[0] == before


def test_observer_direct_session_bare_job(setup, scheduler, tmp_path, capsys):
    config_path = tmp_path / "config" / "rrun" / "sites" / "cluster1.toml"
    config_path.write_text(config_path.read_text().replace('driver = "slurm"', 'driver = "direct"'))
    jid = "direct-012345abcdef"
    unit = "rrun-" + jid + ".service"
    systemctl = scheduler.bin / "systemctl"
    systemctl.write_text(
        f"#!{sys.executable}\nimport sys\n"
        f"unit = {unit!r}\n"
        "if 'list-units' in sys.argv:\n"
        "    print(unit + ' loaded active running test')\n"
        "else:\n"
        "    print('Id=' + unit + '\\nActiveState=active\\nSubState=running\\nResult=success\\n'"
        "          'ExecMainCode=exited\\nExecMainStatus=0\\nExecMainStartTimestamp=100\\n'"
        "          'ExecMainExitTimestamp=\\nLoadState=loaded')\n"
    )
    systemctl.chmod(0o755)
    before = None
    with Store(setup["store"]) as store:
        before = store.connection.execute("SELECT count(*) FROM requests").fetchone()[0]
    code, envelope, _ = call(capsys, "job", "cluster1:" + jid)
    assert code == 0, envelope
    assert envelope["result"]["jobs"][0]["executions"][0]["state"] == "running"
    code, envelope, _ = call(capsys, "queue", "cluster1")
    assert code == 0 and any(row["job_id"] == jid for row in envelope["result"]["items"])
    with Store(setup["store"]) as store:
        assert store.connection.execute("SELECT count(*) FROM requests").fetchone()[0] == before


def test_unknown_bare_job_and_invalid_identifier(setup, capsys):
    code, envelope, _ = call(capsys, "job", "cluster1:999999")
    assert code == 0
    row = envelope["result"]["jobs"][0]["executions"][0]
    assert row["state"] == "unknown" and not any(row["exit_evidence"].values())
    code, envelope, _ = call(capsys, "job", "cluster1:not-a-slurm-id")
    assert code == 2 and envelope["result"]["observed_at"].endswith("Z")


def test_purged_torque_failure_keeps_saved_task(setup, scheduler, tmp_path, capsys):
    from rrun.commands import wait

    config_path = tmp_path / "config" / "rrun" / "sites" / "cluster1.toml"
    config_path.write_text(config_path.read_text().replace('driver = "slurm"', 'driver = "torque"'))
    script = tmp_path / "failed-array.sh"
    script.write_text("#!/bin/sh\nexit 3\n")
    script.chmod(0o755)
    job = scheduler.command("qsub", "-t", "1-1", str(script)).stdout.strip()
    scheduler.wait("torque", job, "FAILED", index=1)
    with Store(setup["store"]) as store:
        store.connection.execute("UPDATE jobs SET scheduler_job_id=? WHERE run_id=?", (job, setup["run"]))
    result = wait._poll(setup["client"], inspect.load_ledger_config(), {"items": [setup["run"]]}, 10)
    assert result[0]["verdict"] == "failed"
    scheduler.purge_after("torque", 0)
    code, envelope, _ = call(capsys, "tasks", setup["run"], "--failed")
    assert code == 0
    assert envelope["result"]["indices"] == [1]
    assert envelope["result"]["failed"][0]["source"] == "store"
    code, envelope, _ = call(capsys, "job", setup["run"])
    assert code == 0
    execution = envelope["result"]["jobs"][0]["executions"][0]
    assert execution["state"] == "failed" and execution["source"] == "store"


def test_wait_show_and_job_resolve_last_store_wide(setup, monkeypatch, capsys):
    from rrun.commands import reads, wait
    from rrun.commands.admin import _result

    run = "other/20260101T0000Z-123456"
    with Store(setup["store"]) as store:
        db = store.connection
        original = db.execute("SELECT * FROM runs WHERE run_id=?", (setup["run"],)).fetchone()
        columns = list(original.keys())
        values = list(original)
        project = "b" * 32
        at = "9999-01-01T00:00:00.000000Z"
        db.execute("INSERT INTO projects VALUES (?, 'other', ?, ?)", (project, at, original["submitted_by"]))
        for key, value in {
            "run_id": run,
            "project_id": project,
            "runname": run.split("/")[1],
            "registered_at": at,
        }.items():
            values[columns.index(key)] = value
        db.execute(
            "INSERT INTO runs (" + ",".join(columns) + ") VALUES (" + ",".join("?" for _ in columns) + ")", values
        )
        db.execute(
            "INSERT INTO jobs (run_id,job_name,ordinal,role,scheduler_job_id) VALUES (?,'payload',0,'payload',?)",
            (run, setup["tracked"]),
        )
    monkeypatch.setattr(
        reads, "_query", lambda args, op, values, config=None: _result(setup["client"].query(op, values))
    )
    from types import SimpleNamespace

    monkeypatch.setattr(wait, "find_project", lambda path: SimpleNamespace(id="a" * 32), raising=False)
    monkeypatch.setattr(wait, "load_ledger_config", inspect.load_ledger_config)
    monkeypatch.setattr(wait, "build_client", lambda *args: setup["client"])
    monkeypatch.setattr(
        wait, "_owner", lambda record, *args: {"verdict": "done", "result": {"items": record["request"]["items"]}}
    )
    assert call(capsys, "show", "@last")[1]["result"]["run"]["run_id"] == run
    assert call(capsys, "job", "@last")[1]["result"]["run_id"] == run
    assert call(capsys, "wait", "@last")[1]["result"]["items"] == [run]


def test_snapshot_overlay_ignores_older_restart_and_retains_terminal():
    from rrun.model.evidence import JobEvidence

    at = "2026-12-06T12:00:00.000000Z"
    task = {
        "task_index": 2,
        "outcome": "failed",
        "state_word": "F",
        "restart_number": 2,
        "exit_status": 1,
        "exit_signal": 0,
        "exit_receipt": None,
        "deleted": 0,
        "started_at": None,
        "ended_at": at,
        "observed_at": at,
        "evidence_note": None,
    }
    job = {"scheduler_job_id": "37.server", "tasks": [task]}
    snap = {"observed_at": at, "executions": []}
    assert inspect._run_executions("torque", job, snap)[0]["state"] == "failed"
    snap["executions"] = [
        {
            "job_id": "37",
            "index": 2,
            "restart": 1,
            "state": "running",
            "evidence": inspect._json(JobEvidence(scheduler_state="R", restart=1)),
            "reason": None,
            "node_list": None,
        }
    ]
    row = inspect._run_executions("torque", job, snap)[0]
    assert (row["restart"], row["state"], row["source"]) == (2, "failed", "store")
    task.update(outcome="running", state_word="R")
    snap["executions"] = []
    snap["observed_at"] = "2026-12-06T13:00:00.000000Z"
    row = inspect._run_executions("torque", job, snap)[0]
    assert (row["state"], row["source"]) == ("unknown", "observation")


def test_saved_failure_with_another_active_run_and_offline_site(setup, monkeypatch):
    from rrun.commands import wait

    failed = "example/20260101T0000Z-123456"
    with Store(setup["store"]) as store:
        db = store.connection
        original = db.execute("SELECT * FROM runs WHERE run_id=?", (setup["run"],)).fetchone()
        columns = list(original.keys())
        values = list(original)
        for key, value in {"run_id": failed, "runname": failed.split("/")[1], "jobs_state": "failed"}.items():
            values[columns.index(key)] = value
        db.execute(
            "INSERT INTO runs (" + ",".join(columns) + ") VALUES (" + ",".join("?" for _ in columns) + ")", values
        )

    def offline(*args, **kwargs):
        raise OSError("offline")

    monkeypatch.setattr(observe, "open_site_session", offline)
    result = wait._poll(setup["client"], inspect.load_ledger_config(), {"items": [failed]}, 1)
    assert result[0]["verdict"] == "failed" and not result[0]["reachable"]
