# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the copied launcher under Python 3.8 without a scheduler."""

import json
import os
from pathlib import Path
import pwd
import shutil
import signal
import stat
import subprocess
import sys
import time

import pytest

from rrun.codes import LedgerError
from rrun.drivers._scheduler import parse_receipts
from rrun.endpoint import launcher
from rrun.launcher.headers import header
from rrun.launcher.launchjson import validate, write
from rrun.model.parsers.direct import parse_direct_receipts


@pytest.fixture
def setup(tmp_path, python38):
    run = tmp_path / "run"
    run.mkdir()
    for name in ("state", "logs", "output", "checkpoint", "snapshot", "scratch", "scratch/tmp"):
        (run / name).mkdir()
    place = tmp_path / "place"
    place.mkdir()
    shutil.copyfile(Path(launcher.__file__), run / "launcher.py")
    data = {
        "schema": 2,
        "run_id": "project/20261206T0000Z-123456",
        "driver": "slurm",
        "dir_run": str(run),
        "dir_snapshot": str(run / "snapshot"),
        "dir_output": str(run / "output"),
        "dir_checkpoint": str(run / "checkpoint"),
        "dir_resume_checkpoint": None,
        "env": {},
        "scratch": {
            "kind": "place",
            "place": str(place),
            "parent": str(place),
            "min_free_bytes": None,
            "quota_free_command": None,
            "owner": None,
        },
        "dir_cache": None,
        "shared_group": False,
        "process_tracking": "none",
        "term_wait_seconds": 0.3,
        "inline_seal": False,
        "expect": [],
        "jobs": {"main": {"entrypoint": "payload", "args": [], "cpus": 2, "array": False}},
    }
    return run, data, python38


def payload(run, python38, text):
    path = run / "snapshot" / "payload"
    path.write_text("#!" + python38 + "\n" + text)
    path.chmod(0o755)


def read_env(path):
    """Read a launcher's record of a payload's variables, one per line and sorted by name."""
    pairs = [line.split("=", 1) for line in path.read_text(encoding="ascii").splitlines()]
    assert [name for name, _ in pairs] == sorted(name for name, _ in pairs)
    return {name: json.loads(value) for name, value in pairs}


def launch(run, python38, env):
    return subprocess.Popen(
        [python38, str(run / "launcher.py"), str(run), "main"], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )


@pytest.mark.parametrize(
    ("driver", "variables", "stem"),
    [
        ("slurm", {"SLURM_JOB_ID": "123"}, "123.r0"),
        ("torque", {"PBS_JOBID": "123.server"}, "123.r0"),
        ("direct", {"RRUN_DIRECT_JOB_ID": "direct-abcdef123456"}, "direct-abcdef123456.r0"),
    ],
)
def test_environment_and_receipts(setup, driver, variables, stem):
    run, data, python38 = setup
    data["driver"] = driver
    data["env"] = {"PATH": "$HOME/bin:/usr/bin", "MARK": "${USER}@${HOME}\nsecond", "ROCR_VISIBLE_DEVICES": "set"}
    write(run / "launch.json", data)
    payload(
        run,
        python38,
        "import os, json\nopen(os.environ['DIR_OUTPUT'] + '/env', 'w').write(json.dumps(dict(os.environ)))\n",
    )
    scheduled = {"CUDA_VISIBLE_DEVICES": "1", "ZE_AFFINITY_MASK": "0", "SLURM_NOTE": "a\udcffb\nc"}
    others = {
        "LC_ALL": "C",
        "TZ": "UTC",
        "LANG": "C",
        "PATH": "/submitter",
        "HOME": "/submitter",
        "OTHER": "1",
        "SLURM_JWT": "token",
    }
    proc = launch(run, python38, {**others, **scheduled, "ROCR_VISIBLE_DEVICES": "2", **variables})
    out, err = proc.communicate(timeout=5)
    assert proc.returncode == 0, (out, err)
    actual = json.loads((run / "output/env").read_text())
    # macOS adds this to every process's environment; it is not the launcher's.
    actual.pop("__CF_USER_TEXT_ENCODING", None)
    cleanup = json.loads((run / "state" / ("cleanup." + stem)).read_text())
    assert cleanup["state"] == "pending"
    account = pwd.getpwuid(os.getuid())
    # A direct job has no scheduler, so nothing of the session that started it reaches the payload.
    expected = {} if driver == "direct" else {**scheduled, **variables}
    expected.update(
        {
            "HOME": account.pw_dir,
            "USER": account.pw_name,
            "LOGNAME": account.pw_name,
            "SHELL": account.pw_shell,
            "PATH": account.pw_dir + "/bin:/usr/bin",
            "MARK": account.pw_name + "@" + account.pw_dir + "\nsecond",
            "ROCR_VISIBLE_DEVICES": "set",
        }
    )
    expected.update(
        {
            "DIR_RUN": str(run),
            "DIR_SNAPSHOT": str(run / "snapshot"),
            "DIR_OUTPUT": str(run / "output"),
            "DIR_SCRATCH": cleanup["scratch_path"],
            "TMPDIR": cleanup["scratch_path"],
            "DIR_CACHE": "",
            "DIR_CHECKPOINT": str(run / "checkpoint"),
            "DIR_RESUME_CHECKPOINT": "",
            "RUN_ID": data["run_id"],
            "RUN_JOB": "main",
            "RUN_TASK_INDEX": "",
            "RUN_CPUS": "2",
        }
    )
    assert os.readlink(run / "scratch/tmp" / stem) == cleanup["scratch_path"]
    assert read_env(run / "logs" / ("main." + stem + ".env")) == expected
    # A Python payload adds LC_CTYPE itself where no locale is set.
    actual.pop("LC_CTYPE", None)
    assert actual == expected
    paths = list((run / "state").glob("*.*"))
    files = {p.name: p.read_text() for p in paths if p.name.startswith(("exit_status.", "attempt_started."))}
    if driver == "direct":
        attempts = parse_direct_receipts(variables["RRUN_DIRECT_JOB_ID"], files)
    else:
        attempts = parse_receipts(
            [{"job_id": "123", "path": name, "present": True, "content": value} for name, value in files.items()]
        )["123"]
    assert attempts[0].code == 0
    assert attempts[0].started_at is not None


def test_term_and_restart(setup):
    run, data, python38 = setup
    write(run / "launch.json", data)
    payload(
        run,
        python38,
        "import time\nfrom pathlib import Path\nimport os\n"
        "Path(os.environ['DIR_OUTPUT']+'/started').touch()\ntime.sleep(30)\n",
    )
    first = launch(run, python38, {"SLURM_JOB_ID": "10"})
    for _ in range(200):
        if (run / "output/started").exists():
            break
        time.sleep(0.01)
    first.send_signal(signal.SIGTERM)
    first.communicate(timeout=3)
    assert (run / "state/exit_status.10.r0").read_text() == "143\n"
    first_cleanup = json.loads((run / "state/cleanup.10.r0").read_text())
    payload(run, python38, "pass\n")
    second = launch(run, python38, {"SLURM_JOB_ID": "10", "SLURM_RESTART_COUNT": "1"})
    second.communicate(timeout=3)
    second_cleanup = json.loads((run / "state/cleanup.10.r1").read_text())
    assert first_cleanup["scratch_path"] != second_cleanup["scratch_path"]
    assert Path(first_cleanup["scratch_path"]).is_dir()
    assert (run / "state/exit_status.10.r0").read_text() == "143\n"


def test_launch_schemas(setup):
    _, data, _ = setup
    scratch = data["scratch"]
    owner = {name: "x" for name in ("machine", "account", "owner", "project", "purpose")}
    owner["review_after_seconds"] = 60
    # Schema 2 as new runs write it, with the forms later stages fill in, and schema 1 as earlier runs keep it.
    later = dict(scratch, kind="run", parent=scratch["place"] + "/project", min_free_bytes=1)
    later.update(quota_free_command=["quota", ""], owner=owner)
    earlier = {k: v for k, v in data.items() if k not in ("env", "scratch", "dir_cache", "shared_group")}
    earlier.update(schema=1, scratch_place=scratch["place"], node_scratch=None)
    validate(data)
    validate(dict(data, scratch=later, dir_cache="/cache", shared_group=True, env={"A": "$USER"}))
    validate(earlier)
    assert launcher.scratch_location(earlier) == launcher.scratch_location(data) == ("place", scratch["place"])
    earlier.update(scratch_place=None, node_scratch="/node")
    assert launcher.scratch_location(earlier) == ("node", "/node")
    for wrong in (
        dict(data, unexpected=True),
        dict(data, dir_output="relative"),
        dict(earlier, env={}),
        {k: v for k, v in data.items() if k != "dir_cache"},
        dict(data, env={"TMPDIR": "/x"}),
        dict(data, shared_group=None),
        dict(data, dir_cache="relative"),
        dict(data, scratch=dict(scratch, extra=None)),
        dict(data, scratch=dict(scratch, kind="other")),
        dict(data, scratch=dict(scratch, parent=str(Path(scratch["place"]).parent))),
        dict(data, scratch=dict(scratch, parent=scratch["place"] + "/../elsewhere")),
        dict(data, scratch=dict(scratch, min_free_bytes=0)),
        dict(data, scratch=dict(scratch, quota_free_command=[""])),
        dict(data, scratch=dict(scratch, owner=dict(owner, review_after_seconds=0))),
    ):
        with pytest.raises(LedgerError):
            validate(wrong)


def test_invalid_and_header_failure(setup):
    run, data, python38 = setup
    script = header("slurm", python="/missing/python", run_dir=str(run), job_name="main", directives=[])
    proc = subprocess.run(["bash"], input=script, text=True, env={"SLURM_JOB_ID": "123"}, timeout=3)
    assert proc.returncode == 127
    assert (run / "state/exit_status.123.r0").read_text() == "127\n"
    write(run / "launch.json", data)
    with pytest.raises(FileExistsError):
        write(run / "launch.json", data)
    # The payload does not start without the record of its variables.
    payload(run, python38, "import os\nopen(os.environ['DIR_OUTPUT'] + '/started', 'w').close()\n")
    (run / "logs/main.124.r0.env").write_text("earlier\n")
    proc = launch(run, python38, {"SLURM_JOB_ID": "124"})
    proc.communicate(timeout=4)
    assert proc.returncode == 1 and not (run / "output/started").exists()
    assert (run / "state/exit_status.124.r0").read_text() == "1\n"


def test_payload_that_cannot_start_says_why_in_its_log(setup):
    run, data, python38 = setup
    write(run / "launch.json", data)
    payload(run, "/missing/interpreter", "")
    proc = launch(run, python38, {"SLURM_JOB_ID": "123"})
    proc.communicate(timeout=5)
    assert proc.returncode == 1
    text = (run / "logs/main.123.r0.err").read_text()
    assert text.startswith("launcher error: ") and "No such file or directory" in text


def test_cleanup_symlink_and_owner(setup, monkeypatch):
    run, _, _ = setup
    scratch = run / "scratch/attempt"
    scratch.mkdir()
    outside = run / "output/keep"
    outside.write_text("safe")
    (scratch / "link").symlink_to(outside)
    owner = {"scratch_path": str(scratch)}
    (scratch / ".rrun-owner.json").write_text(json.dumps(owner))
    owner_path = run / "state/owner"
    owner_path.write_text(json.dumps(owner))
    monkeypatch.setattr(launcher, "_cgroup_evidence", lambda: {"mechanism": "cgroup"})
    if not sys.platform.startswith("linux"):
        pytest.skip("scratch removal needs /proc and cgroups, which only Linux has")
    owner_path.write_text(json.dumps({"scratch_path": "other"}))
    assert launcher._cleanup(str(scratch), owner_path, owner, "cgroup")["state"] == "pending"
    owner_path.write_text(json.dumps(owner))
    assert launcher._cleanup(str(scratch), owner_path, owner, "cgroup")["state"] == "removed"
    assert outside.read_text() == "safe"


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")
def test_launcher_removes_scratch_below_symlinked_ancestor(setup, monkeypatch):
    run, data, python38 = setup
    alias = run / "alias"
    alias.symlink_to(run.parent, target_is_directory=True)
    root = alias / "place"
    data["scratch"].update(place=str(root), parent=str(root))
    data["process_tracking"] = "cgroup"
    write(run / "launch.json", data)
    # The folder is read-only, like a copy from the snapshot.
    payload(
        run,
        python38,
        "import os\nos.chdir(os.environ['DIR_SCRATCH'])\nos.mkdir('copy')\n"
        "open('copy/data', 'w').write('scratch')\nos.chmod('copy', 0o555)\n",
    )
    monkeypatch.setenv("SLURM_JOB_ID", "123")
    monkeypatch.setattr(launcher, "_cgroup_evidence", lambda: {"mechanism": "cgroup"})
    mounts_inside = launcher._mounts_inside

    def check_mounts(path):
        assert Path(path).parent == root.resolve()
        return mounts_inside(path)

    monkeypatch.setattr(launcher, "_mounts_inside", check_mounts)
    assert launcher.run(str(run), "main") == 0
    state = run / "state"
    receipt = json.loads((state / "cleanup.123.r0").read_text())
    assert receipt["state"] == "removed", receipt
    assert Path(receipt["scratch_path"]).parent == root
    assert not list(root.iterdir())
    assert not (state / "scratch_owner.123.r0.json").exists()


@pytest.mark.parametrize(
    ("driver", "env", "stem", "index"),
    [
        (
            "slurm",
            {"SLURM_JOB_ID": "900", "SLURM_ARRAY_JOB_ID": "10", "SLURM_ARRAY_TASK_ID": "4", "SLURM_RESTART_COUNT": "2"},
            "10.4.r2",
            "4",
        ),
        ("torque", {"PBS_JOBID": "10[4].server", "PBS_RESTART_COUNT": "2"}, "10.4.r2", "4"),
        (
            "direct",
            {"RRUN_DIRECT_JOB_ID": "direct-abcdef123456_4", "RRUN_DIRECT_RESTART_COUNT": "2"},
            "direct-abcdef123456_4.r2",
            "4",
        ),
    ],
)
def test_array_failure(setup, driver, env, stem, index):
    run, data, python38 = setup
    data["driver"] = driver
    data["jobs"]["main"]["array"] = True
    write(run / "launch.json", data)
    payload(run, python38, "import os, sys\nassert os.environ['RUN_TASK_INDEX'] == '4'\nsys.exit(7)\n")
    proc = launch(run, python38, env)
    proc.communicate(timeout=4)
    assert proc.returncode == 7
    assert (run / "state" / ("exit_status." + stem)).read_text() == "7\n"
    duplicate = launch(run, python38, env)
    stdout, _ = duplicate.communicate(timeout=4)
    assert duplicate.returncode == 1 and b"launcher error" in stdout
    assert (run / "state" / ("exit_status." + stem)).read_text() == "7\n"


def test_background_writer_and_killed_restart(setup):
    run, data, python38 = setup
    write(run / "launch.json", data)
    payload(
        run,
        python38,
        "import os, subprocess\nfrom pathlib import Path\n"
        "p=subprocess.Popen(['/bin/sleep', '30'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        "Path(os.environ['DIR_OUTPUT']+'/pid').write_text(str(p.pid))\n",
    )
    proc = launch(run, python38, {"SLURM_JOB_ID": "99"})
    proc.communicate(timeout=4)
    pid = int((run / "output/pid").read_text())
    try:
        record = json.loads((run / "state/cleanup.99.r0").read_text())
        assert record["state"] == "pending" and Path(record["scratch_path"]).is_dir()
        payload(
            run,
            python38,
            "import os, time\nfrom pathlib import Path\n"
            "Path(os.environ['DIR_OUTPUT']+'/restart').write_text(str(os.getpid()))\ntime.sleep(30)\n",
        )
        restart = launch(run, python38, {"SLURM_JOB_ID": "99", "SLURM_RESTART_COUNT": "1"})
        for _ in range(200):
            if (run / "output/restart").exists():
                break
            time.sleep(0.01)
        restart.kill()
        restart.communicate(timeout=4)
        assert not (run / "state/exit_status.99.r1").exists()
        new = json.loads((run / "state/cleanup.99.r1").read_text())
        assert new["state"] == "pending" and Path(new["scratch_path"]).is_dir()
        assert record["scratch_path"] != new["scratch_path"]
    finally:
        os.kill(pid, signal.SIGKILL)
        # The payload is a separate process group, so kill it after its supervisor dies.
        try:
            os.killpg(int((run / "output/restart").read_text()), signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.mark.parametrize(
    ("driver", "env", "stem"),
    [
        ("torque", {"PBS_JOBID": "123.server"}, "123.r0"),
        ("torque", {"PBS_JOBID": "123[4].server"}, "123.4.r0"),
        ("direct", {"RRUN_DIRECT_JOB_ID": "direct-abcdef123456_4"}, "direct-abcdef123456_4.r0"),
    ],
)
def test_other_header_failure_identities(setup, driver, env, stem):
    run, _, _ = setup
    script = header(driver, python="/missing/python", run_dir=str(run), job_name="main", directives=[])
    result = subprocess.run(["bash"], input=script, text=True, env=env, timeout=3)
    assert result.returncode == 127
    assert (run / "state" / ("exit_status." + stem)).read_text() == "127\n"


def test_descendant_cannot_keep_logs_open(setup):
    run, data, python38 = setup
    write(run / "launch.json", data)
    payload(
        run,
        python38,
        "import subprocess, sys\n"
        "code = \"import os,time\\ntime.sleep(.4)\\ntry:\\n os.write(1,b'late')\\nexcept BrokenPipeError:\\n "
        "open(os.environ['DIR_OUTPUT']+'/closed','w').write('yes')\"\n"
        "subprocess.Popen([sys.executable, '-c', code])\nprint('leader')\n",
    )
    proc = launch(run, python38, {"SLURM_JOB_ID": "42"})
    proc.communicate(timeout=4)
    assert proc.returncode == 0
    for _ in range(200):
        if (run / "output/closed").exists():
            break
        time.sleep(0.01)
    assert (run / "output/closed").read_text() == "yes"
    assert (run / "logs/main.42.r0.out").read_text() == "leader\n"


def test_term_kills_unresponsive_payload(setup):
    run, data, python38 = setup
    write(run / "launch.json", data)
    payload(
        run,
        python38,
        "import os,signal,time\nfrom pathlib import Path\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "Path(os.environ['DIR_OUTPUT']+'/ready').touch()\ntime.sleep(30)\n",
    )
    proc = launch(run, python38, {"SLURM_JOB_ID": "88"})
    for _ in range(200):
        if (run / "output/ready").exists():
            break
        time.sleep(0.01)
    start = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    proc.communicate(timeout=3)
    assert time.monotonic() - start < 1.5
    assert (run / "state/exit_status.88.r0").read_text() == "137\n"
    assert json.loads((run / "state/cleanup.88.r0").read_text())["state"] == "pending"


@pytest.mark.parametrize("array", [False, True])
def test_standin_torque_qrerun_has_distinct_receipts(setup, scheduler, monkeypatch, array):
    run, data, python38 = setup
    monkeypatch.delenv("PBS_RESTART_COUNT", raising=False)
    data["driver"] = "torque"
    data["jobs"]["main"]["array"] = array
    write(run / "launch.json", data)
    payload(
        run,
        python38,
        "import os, sys\nfrom pathlib import Path\n"
        "p = Path(os.environ['DIR_OUTPUT']) / 'first'\n"
        "if not p.exists():\n p.touch()\n sys.exit(7)\n",
    )
    script = run / "job.sh"
    script.write_text(header("torque", python=python38, run_dir=str(run), job_name="main", directives=[]))
    script.chmod(0o755)
    args = ["qsub"] + (["-t", "4-4"] if array else []) + [str(script)]
    job = scheduler.command(*args).stdout.strip()
    scheduler.wait("torque", job, "FAILED", index=4 if array else None, restart=0)
    scheduler.command("qrerun", job)
    scheduler.wait("torque", job, "COMPLETED", index=4 if array else None, restart=1)
    base = job.split("[")[0].split(".")[0]
    stem = base + (".4" if array else "")
    files = [p for p in (run / "state").iterdir() if p.name.startswith(("exit_status.", "attempt_started."))]
    attempts = parse_receipts(
        [{"job_id": job, "path": str(p), "present": True, "content": p.read_text()} for p in files]
    )[job]
    assert {(r.restart, r.code, r.index) for r in attempts} == {
        (0, 7, 4 if array else None),
        (1, 0, 4 if array else None),
    }
    assert (run / "state" / ("attempt_started." + stem + ".r0")).is_file()
    assert (run / "state" / ("attempt_started." + stem + ".r1")).is_file()
    log = (run / "state" / ("launcher." + stem + ".log")).read_text()
    assert "launcher: attempt " + stem + ".r0" in log and "launcher: attempt " + stem + ".r1" in log


def test_standin_torque_header_failure_rerun(setup, scheduler, monkeypatch):
    run, _, _ = setup
    monkeypatch.delenv("PBS_RESTART_COUNT", raising=False)
    script = run / "job.sh"
    script.write_text(header("torque", python="/missing/python", run_dir=str(run), job_name="main", directives=[]))
    script.chmod(0o755)
    job = scheduler.command("qsub", str(script)).stdout.strip()
    scheduler.wait("torque", job, "FAILED", restart=0)
    scheduler.command("qrerun", job)
    scheduler.wait("torque", job, "FAILED", restart=1)
    number = job.split(".")[0]
    for restart in (0, 1):
        assert (run / "state" / f"attempt_started.{number}.r{restart}").is_file()
        assert (run / "state" / f"exit_status.{number}.r{restart}").read_text() == "127\n"


def test_torque_claim_scans_both_receipts_and_is_index_scoped(setup):
    run, data, python38 = setup
    data["driver"] = "torque"
    data["jobs"]["main"]["array"] = True
    write(run / "launch.json", data)
    payload(run, python38, "pass\n")
    (run / "state/exit_status.44.3.r7").write_text("1\n")
    (run / "state/attempt_started.44.4.r90").write_text("1\n")
    proc = launch(run, python38, {"PBS_JOBID": "44[3].server"})
    proc.communicate(timeout=4)
    assert proc.returncode == 0
    assert (run / "state/exit_status.44.3.r8").read_text() == "0\n"


def test_torque_claim_collision_retries_without_overwriting(setup, monkeypatch):
    run, _, _ = setup
    real_open = os.open
    raced = []

    def colliding_open(path, flags, *args, **kwargs):
        if str(path).endswith("attempt_started.55.r0") and not raced:
            raced.append(True)
            Path(path).write_text("123\n")
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(launcher.os, "open", colliding_open)
    assert launcher._claim_attempt(run / "state", "55.r0", True) == "55.r1"
    assert (run / "state/attempt_started.55.r0").read_text() == "123\n"
    with pytest.raises(FileExistsError):
        launcher._claim_attempt(run / "state", "55.r0", False)
    assert not (run / "state/exit_status.55.r0").exists()


def test_failed_claim_write_records_failure_only_after_claim(setup, monkeypatch):
    run, _, _ = setup

    def fail_write(fd, data):
        raise OSError("simulated full filesystem")

    monkeypatch.setattr(launcher.os, "write", fail_write)
    with pytest.raises(OSError, match="simulated full filesystem"):
        launcher._claim_attempt(run / "state", "66.r0", False)
    assert (run / "state/attempt_started.66.r0").exists()
    assert (run / "state/exit_status.66.r0").read_text() == "1\n"


def test_torque_header_uses_highest_exit_and_scopes_index(setup):
    run, _, _ = setup
    (run / "state/exit_status.77.2.r3").write_text("9\n")
    (run / "state/attempt_started.77.3.r30").write_text("1\n")
    script = header("torque", python="/missing/python", run_dir=str(run), job_name="main", directives=[])
    result = subprocess.run(["bash"], input=script, text=True, env={"PBS_JOBID": "77[2].server"}, timeout=3)
    assert result.returncode == 127
    assert (run / "state/exit_status.77.2.r4").read_text() == "127\n"
    assert (run / "state/exit_status.77.2.r3").read_text() == "9\n"


def test_torque_header_concurrent_claims_and_explicit_collision(setup):
    run, _, _ = setup
    script = header("torque", python="/missing/python", run_dir=str(run), job_name="main", directives=[])
    procs = [subprocess.Popen(["bash"], stdin=subprocess.PIPE, env={"PBS_JOBID": "78.server"}) for _ in range(6)]
    for proc in procs:
        proc.stdin.write(script.encode())
        proc.stdin.close()
    for proc in procs:
        assert proc.wait(timeout=4) == 127
    for restart in range(6):
        assert (run / "state" / f"exit_status.78.r{restart}").read_text() == "127\n"
    explicit = subprocess.run(
        ["bash"], input=script, text=True, env={"PBS_JOBID": "78.server", "PBS_RESTART_COUNT": "0"}, timeout=3
    )
    assert explicit.returncode == 1
    assert (run / "state/exit_status.78.r0").read_text() == "127\n"
    assert not (run / "state/exit_status.78.r6").exists()


def test_inline_seal_precedes_exit(setup, monkeypatch):
    from rrun.endpoint import seal as seal_module

    run, data, python38 = setup
    data["inline_seal"] = True
    data["expect"] = ["output/result"]
    write(run / "launch.json", data)
    payload(run, python38, "import os\nopen(os.environ['DIR_OUTPUT'] + '/result', 'w').write('ok')\n")
    monkeypatch.setenv("SLURM_JOB_ID", "101")
    original = seal_module.seal

    def checked(*args, **kwargs):
        assert not (run / "state/exit_status.101.r0").exists()
        return original(*args, **kwargs)

    monkeypatch.setattr(seal_module, "seal", checked)
    assert launcher.run(str(run), "main") == 0
    assert json.loads((run / "state/seal.1.json").read_text())["expectations"] == "met"
    assert (run / "state/exit_status.101.r0").read_text() == "0\n"


@pytest.mark.parametrize("driver", ["slurm", "torque", "direct"])
def test_seal_header_runs_copied_module(setup, driver):
    from rrun.endpoint import manifest, seal
    from rrun.launcher.headers import seal_header

    run, data, python38 = setup
    write(run / "launch.json", data)
    for module in (seal, manifest):
        shutil.copyfile(module.__file__, run / Path(module.__file__).name)
    script = seal_header(driver, python=python38, run_dir=str(run), job_name="seal-job", directives=[])
    result = subprocess.run(["bash"], input=script, text=True, capture_output=True, timeout=5)
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads((run / "state/seal.1.json").read_text())["seal_job"] == "seal-job"


def test_inline_seal_failure_preserves_payload_status(setup, monkeypatch):
    from rrun.endpoint import seal as seal_module

    run, data, python38 = setup
    data["inline_seal"] = True
    write(run / "launch.json", data)
    payload(run, python38, "import sys\nsys.exit(7)\n")
    monkeypatch.setenv("SLURM_JOB_ID", "102")

    def fail(*args, **kwargs):
        raise seal_module.SealError("seal_tree_changed", "late writer")

    monkeypatch.setattr(seal_module, "seal", fail)
    assert launcher.run(str(run), "main") == 7
    assert (run / "state/exit_status.102.r0").read_text() == "7\n"
    assert not (run / "state/seal.1.json").exists()


def test_expect_validation_and_inline_restrictions(setup):
    run, data, python38 = setup
    for patterns in (None, ["./"], ["/output/x"], ["output/../x"], [2]):
        with pytest.raises(Exception):
            validate(dict(data, expect=patterns))
    validate(dict(data, expect=["./output/**/*.csv"]))
    job = dict(data["jobs"]["main"], array=True)
    with pytest.raises(Exception):
        validate(dict(data, inline_seal=True, jobs={"main": job}))
    with pytest.raises(Exception):
        validate(dict(data, inline_seal=True, jobs={"main": data["jobs"]["main"], "other": job}))


def test_copied_launcher_inline_seal(setup):
    from rrun.endpoint import manifest, seal

    run, data, python38 = setup
    data["inline_seal"] = True
    data["expect"] = ["output/result"]
    write(run / "launch.json", data)
    payload(run, python38, "import os\nopen(os.environ['DIR_OUTPUT'] + '/result', 'w').write('ok')\n")
    for module in (seal, manifest):
        shutil.copyfile(module.__file__, run / Path(module.__file__).name)
    proc = launch(run, python38, {"SLURM_JOB_ID": "103"})
    out, err = proc.communicate(timeout=5)
    assert proc.returncode == 0, (out, err)
    assert json.loads((run / "state/seal.1.json").read_text())["expectations"] == "met"
    assert (run / "state/exit_status.103.r0").read_text() == "0\n"


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")
@pytest.mark.parametrize("kind", ["run", "place", "node"])
def test_mount_inside_scratch_stops_removal_at_job_end(setup, tmp_path, monkeypatch, kind):
    run, data, python38 = setup
    if kind == "run":
        place = parent = run / "scratch" / "tmp"
    else:
        place = tmp_path / ("place" if kind == "place" else "node/scratch")
        parent = place / "project"
    data["scratch"].update(kind=kind, place=str(place), parent=str(parent))
    data["process_tracking"] = "cgroup"
    write(run / "launch.json", data)
    payload(run, python38, "pass\n")
    monkeypatch.setenv("SLURM_JOB_ID", "123")
    monkeypatch.setattr(launcher, "_cgroup_evidence", lambda: {"mechanism": "cgroup"})
    monkeypatch.setattr(launcher, "_mounts_inside", lambda path: True)
    assert launcher.run(str(run), "main") == 0
    receipt = json.loads((run / "state/cleanup.123.r0").read_text())
    scratch = Path(receipt["scratch_path"])
    assert receipt["state"] == "pending" and scratch.parent == parent and scratch.is_dir()
    link = run / "scratch/tmp/123.r0"
    assert link.resolve() == scratch.resolve()
    assert link.is_symlink() == (kind != "run")
    if kind == "node":
        # The folders that the launcher made for the node's place are private.
        assert {stat.S_IMODE(folder.stat().st_mode) for folder in (place.parent, place, parent)} == {0o700}


@pytest.mark.parametrize("kind", ["run", "place", "node"])
def test_payload_handles_scratch_as_a_folder(setup, tmp_path, kind):
    run, data, python38 = setup
    if kind != "run":
        place = tmp_path / ("place" if kind == "place" else "node/scratch")
        data["scratch"].update(kind=kind, place=str(place), parent=str(place / "project"))
    else:
        data["scratch"].update(kind=kind, place=str(run / "scratch/tmp"), parent=str(run / "scratch/tmp"))
    write(run / "launch.json", data)
    path = run / "snapshot" / "payload"
    path.write_text(
        '#!/bin/bash\nset -e\necho result > "$DIR_SCRATCH/result.csv"\n'
        'find "$DIR_SCRATCH" -name "*.csv" -exec cp {} "$DIR_OUTPUT/" \\;\n'
        'tar -cPf "$DIR_CHECKPOINT/work.tar" "$DIR_SCRATCH"\n'
        'tar -tPf "$DIR_CHECKPOINT/work.tar" > "$DIR_OUTPUT/listing"\n'
        'mv "$DIR_SCRATCH" "$DIR_OUTPUT/work"\n'
    )
    path.chmod(0o755)
    proc = launch(run, python38, {"SLURM_JOB_ID": "123"})
    out, err = proc.communicate(timeout=10)
    assert proc.returncode == 0, (out, err)
    output = run / "output"
    assert (output / "result.csv").read_text() == "result\n"
    assert any(line.endswith("/result.csv") for line in (output / "listing").read_text().splitlines())
    assert not (output / "work").is_symlink() and (output / "work/result.csv").read_text() == "result\n"


@pytest.mark.parametrize("case", ["place", "node", "linked"])
def test_scratch_that_cannot_be_made_is_not_created(setup, tmp_path, case):
    run, data, python38 = setup
    (tmp_path / "file").write_text("not a folder")
    if case == "place":
        # A shared place must exist already.
        place = tmp_path / "absent"
    elif case == "node":
        place = tmp_path / "file" / "scratch"
    else:
        # A node's place may be a link only when root owns the link.
        place = tmp_path / "linked"
        place.symlink_to(tmp_path / "place", target_is_directory=True)
    data["scratch"].update(kind="place" if case == "place" else "node", place=str(place), parent=str(place / "project"))
    write(run / "launch.json", data)
    payload(run, python38, "import os\nopen(os.environ['DIR_OUTPUT'] + '/started', 'w').close()\n")
    proc = launch(run, python38, {"SLURM_JOB_ID": "123"})
    out, _ = proc.communicate(timeout=5)
    if case == "linked" and os.geteuid() == 0:
        pytest.skip("root owns the link")
    assert proc.returncode == 1 and not (run / "output/started").exists() and b"launcher error" in out
    receipt = json.loads((run / "state/cleanup.123.r0").read_text())
    assert receipt["state"] == "not_created" and receipt["scratch_path"] is None
    assert str(place) in receipt["reason"]
    assert receipt["reason"] in (run / "logs/main.123.r0.err").read_text()
    assert (run / "state/exit_status.123.r0").read_text() == "1\n"


@pytest.mark.parametrize(
    ("needed", "quota", "reason"),
    [
        (1 << 80, None, "no_space: "),
        (1, "print(0)", "no_space: "),
        (1, "print('unlimited')", None),
        (1, "import sys; print(10**18 if sys.argv[1] else 0)", None),
        (1, "raise SystemExit(3)", "quota command failed with status 3"),
        (1, "print('about 5G')", "quota command failed with status 0"),
    ],
)
def test_floor_and_quota_command(setup, needed, quota, reason):
    run, data, python38 = setup
    command = None if quota is None else [sys.executable, "-c", quota]
    data["scratch"].update(min_free_bytes=needed, quota_free_command=command)
    write(run / "launch.json", data)
    payload(run, python38, "pass\n")
    proc = launch(run, python38, {"SLURM_JOB_ID": "123"})
    proc.communicate(timeout=10)
    receipt = json.loads((run / "state/cleanup.123.r0").read_text())
    if reason is None:
        assert proc.returncode == 0 and receipt["state"] == "pending"
    else:
        assert proc.returncode == 1 and receipt["state"] == "not_created" and reason in receipt["reason"]
        assert not list((run / "logs").glob("*.out"))
        assert reason in (run / "logs/main.123.r0.err").read_text()
