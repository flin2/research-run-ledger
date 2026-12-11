# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run the release trials with pytest --run-site tests/site/site_runs_test.py.

- RRUN_SITE_CONFIG is an XDG config root with rrun/config.toml and rrun/sites/*.toml.
- RRUN_SITE_KEYS is a comma-separated list of site keys.
- RRUN_SITE_REPORT is a private directory for JSON reports, projects and fresh client state.
- RRUN_SITE_DEADLINE overrides the wait deadline of 2h.
- RRUN_SITE_OLD_JOB takes KEY:JOBID for an owned Slurm job that ended before the previous midnight and left the queue.

Use a trial store, run roots, scratch places and a qualifying off-disk backup.

For a local direct site, use driver = "direct", an alias of "local" and a working systemd user session.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

import pytest

from rrun.model.ids import suggest_project_key


# Let the CLI deadline govern the real trial even when the suite uses a shorter pytest timeout.
pytestmark = [pytest.mark.site, pytest.mark.timeout(0)]

# Collection runs before isolate_user_environment replaces HOME.
_OPERATOR_ENV = {"HOME": str(Path.home())}
if "SSH_AUTH_SOCK" in os.environ:
    _OPERATOR_ENV["SSH_AUTH_SOCK"] = os.environ["SSH_AUTH_SOCK"]

_DEADLINE = os.environ.get("RRUN_SITE_DEADLINE", "2h")
_KEYS = tuple(dict.fromkeys(key.strip() for key in os.environ.get("RRUN_SITE_KEYS", "").split(",") if key.strip()))
_OUTPUT = "Release trial output"
_LOG = "Release trial log"


def _workspace():
    config_root = os.environ.get("RRUN_SITE_CONFIG")
    if not config_root:
        pytest.fail("--run-site requires RRUN_SITE_CONFIG (an XDG configuration root with rrun/config.toml)")
    config = Path(config_root).resolve()
    if not (config / "rrun" / "config.toml").is_file():
        pytest.fail(f"RRUN_SITE_CONFIG must contain rrun/config.toml: {config}")
    report_root = os.environ.get("RRUN_SITE_REPORT")
    if not report_root:
        pytest.fail("--run-site requires RRUN_SITE_REPORT (a directory for trial evidence)")
    report = Path(report_root).resolve()
    report.mkdir(mode=0o700, parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="site-run-", dir=report))
    state = work / "state"
    state.mkdir()
    env = {
        **os.environ,
        **_OPERATOR_ENV,
        "XDG_CONFIG_HOME": str(config),
        "XDG_STATE_HOME": str(state),
    }
    return work, env


def _rrun(cwd, env, *args, accepted=(0,)):
    reply = subprocess.run(["rrun", *args, "--json"], cwd=cwd, env=env, capture_output=True, text=True, check=False)
    diagnostic = f"rrun {' '.join(args)} in {cwd} exited {reply.returncode}\n{reply.stdout}{reply.stderr}"
    if reply.returncode not in accepted:
        pytest.fail(diagnostic, pytrace=False)
    try:
        envelope = json.loads(reply.stdout)
    except json.JSONDecodeError:
        pytest.fail(diagnostic, pytrace=False)
    if envelope["ok"] != (reply.returncode == 0):
        pytest.fail(diagnostic, pytrace=False)
    return envelope["result"]


def _settings(cwd, env, key):
    result = _rrun(cwd, env, "config", "show", "--site", key)
    return {item["key"]: item["value"] for item in result["settings"]}


@pytest.mark.parametrize("key", _KEYS or (None,))
def test_site_run(key):
    work, env = _workspace()
    if key is None:
        pytest.fail("--run-site requires RRUN_SITE_KEYS (comma-separated site keys)")
    repo = work / "project"
    repo.mkdir()
    timings = {}
    start = time.monotonic()
    date = datetime.now(timezone.utc).date().isoformat()

    def call(step, *args):
        started = time.monotonic()
        result = _rrun(repo, env, *args)
        timings[step] = time.monotonic() - started
        return result

    checked = call("site_check", "site", "check", key)
    checks = {check["name"]: check["value"] for check in checked["checks"]}
    driver = checks["scheduler"]
    scheduler_version = checks["scheduler_version"]
    python_version = checks["interpreter"]["version"]
    assert scheduler_version and python_version, checks

    subprocess.run(["git", "init", "-q"], cwd=repo, env=env, check=True)
    call("project_init", "project", "init", "--key", suggest_project_key(work.name), "--site", key)
    settings = _settings(repo, env, key)
    script = repo / "run.sh"
    script.write_text(
        "#!/bin/bash\nset -eu\nsleep 3\n"
        f'printf "%s\\n" "{_OUTPUT}" > "$DIR_RUN/output/result.txt"\n'
        f'printf "%s\\n" "{_LOG}"\n',
        encoding="utf-8",
    )
    script.chmod(0o755)
    (repo / "run.toml").write_text(
        'kind = "production"\nentrypoint = "run.sh"\nexpect = ["output/result.txt"]\n'
        '[resources]\ncpus = 1\nmemory = "256M"\nwalltime = "00:05:00"\n',
        encoding="utf-8",
    )
    subprocess.run(["git", "add", ".rrun/project.toml", "run.sh", "run.toml"], cwd=repo, env=env, check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=Release Trial",
            "-c",
            "user.email=trial@example.invalid",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "core.hooksPath=/dev/null",
            "commit",
            "-qm",
            "Add release trial",
        ],
        cwd=repo,
        env=env,
        check=True,
    )
    submitted = call("submit", "submit", "run.toml")
    run = submitted["run_id"]
    jobs = [job["id"] for job in submitted["jobs"]]
    if submitted["seal_job"] is not None:
        jobs.append(submitted["seal_job"]["id"])
    assert jobs and all(jobs), submitted
    poll = str(max(1, settings["scheduler.poll_min_seconds"]))
    waited = call("wait", "wait", run, "--poll", poll, "--deadline", _DEADLINE)
    assert waited["verdict"] == "done", waited

    fetched = call("fetch", "fetch", run)
    destination = Path(fetched["destination"])
    card = json.loads(Path(fetched["card_path"]).read_text(encoding="utf-8"))
    assert card["run_id"] == run and card["headline"] == "succeeded", card
    assert card["retrieval"]["kind"] == "complete" and card["facts"]["retrieval"]["state"] == "complete", card
    assert card["seal"]["digest"] == fetched["seal_digest"], card
    assert (destination / "output" / "result.txt").read_text(encoding="utf-8") == _OUTPUT + "\n"
    assert any(log.read_text(encoding="utf-8") == _LOG + "\n" for log in (destination / "logs").glob("*.out"))
    shown = call("show", "show", run)
    assert shown["headline"] == "succeeded", shown
    assert shown["facts"]["retrieval"] == {"state": "complete", "seal_digest": fetched["seal_digest"]}, shown

    call("backup_create", "backup", "create")
    attestation = ()
    if settings["capabilities.attest_writers_stopped"]:
        attestation = (
            "--attest-stopped",
            "Wait confirmed the foreground trial finished; it starts no background writers",
        )
    cleaned = call("clean", "clean", run, *attestation)
    assert cleaned["runs"][0]["cleaned"], cleaned
    final = call("final_show", "show", run)
    assert final["facts"]["site_data"] == "cleaned", final

    timings["total"] = time.monotonic() - start
    record = {
        "site_key": key,
        "driver": driver,
        "scheduler_name": "systemd" if driver == "direct" else driver,
        "scheduler_version": scheduler_version,
        "python_version": python_version,
        "date": date,
        "run_id": run,
        "job_ids": jobs,
        "timings_seconds": timings,
        "show": final,
    }
    (work.parent / f"{key}-{work.name}.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")


def test_site_old_slurm_job():
    item = os.environ.get("RRUN_SITE_OLD_JOB")
    if not item:
        pytest.skip("RRUN_SITE_OLD_JOB is unset")
    key, separator, job = item.partition(":")
    if not (key and separator and job) or ":" in job:
        pytest.fail("RRUN_SITE_OLD_JOB must have the form KEY:JOBID")
    work, env = _workspace()
    settings = _settings(work, env, key)
    if settings["scheduler.driver"] != "slurm":
        pytest.skip("RRUN_SITE_OLD_JOB requires a Slurm site")
    result = _rrun(work, env, "wait", item, "--deadline", _DEADLINE, accepted=(0, 1))
    assert result["verdict"] in {"done", "failed"}, result
    (observed,) = result["items"]
    assert observed["id"] == item and observed["basis"] == "scheduler alone", result
    assert observed["state"] in {"succeeded", "failed", "cancelled"}, result
