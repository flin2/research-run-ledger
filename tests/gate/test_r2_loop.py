# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R2 submission-to-cleanup gate through the CLI.

Direct has no arrays or dependencies, so it runs one payload with expectations and an inline seal.
A Torque site without process tracking requires a writer-stopped attestation for cleanup by design (rule 9).
"""

import json
import os
from pathlib import Path
import shlex
import shutil
import socket
import sqlite3
import sys
import tomllib
from uuid import uuid4

import pytest

from rrun.cli import main
from rrun.client.machine import host_identity
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import patch_launcher, run_launched
from support.sites import write_config, write_site


def call(capsys, expected, *args):
    status = main([*args, "--json"])
    output = capsys.readouterr()
    assert status == expected, output.out + output.err
    return json.loads(output.out)


def site(tool_env, base, driver, *, remote_python=None, storage=None, capabilities=None):
    write_site(
        tool_env,
        "test",
        python=remote_python or sys.executable,
        fresh_login=True,
        login_shell=False,
        tables={
            "scheduler": {"driver": driver, "poll_min_seconds": 0},
            "storage": storage or {"root": str(base / "root"), "scratch": {"default": str(base / "scratch")}},
            "capabilities": {"attest_writers_stopped": driver == "torque", **(capabilities or {})},
        },
    )


def shape(repo, direct=False, extra=""):
    (repo / "run.sh").write_text(
        "#!/bin/bash\nset -eu\n"
        'if [ "$RUN_JOB" = map ]; then\n'
        '  printf map > "$DIR_RUN/output/map-${RUN_TASK_INDEX}"\n'
        'elif [ "$RUN_JOB" = combine ]; then\n'
        '  test -f "$DIR_RUN/output/map-0" && test -f "$DIR_RUN/output/map-1"\n'
        '  printf joined > "$DIR_RUN/output/result"\n'
        'else\n  printf joined > "$DIR_RUN/output/result"\nfi\n' + extra
    )
    spec = 'kind="production"\nentrypoint="run.sh"\nexpect=["output/result"]\n'
    if not direct:
        spec += '[[job]]\nname="map"\narray="0-1"\n[[job]]\nname="combine"\nafter={map="ok"}\n'
    (repo / "submit.toml").write_text(spec)
    git(repo, "add", "run.sh", "submit.toml")
    git(repo, "commit", "-qm", "production run")


def fetch(repo, run, identity, state, *, ssh=False):
    result = run_launched(
        "gate.test_r2_loop:ssh_cli" if ssh else "rrun",
        ["fetch", run, "--json"],
        env={"RRUN_TEST_HOST_ID": identity, "XDG_STATE_HOME": str(state)},
        cwd=repo,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)["result"]


def ssh_cli(args):
    from rrun.common.transport import SSHTransport

    SSHTransport.session_directory = lambda self: None
    return main(args)


def facts(store, run):
    with sqlite3.connect(store / "store.sqlite3") as db:
        return db.execute(
            "SELECT jobs_state, outputs_state, expectations_state, retrieval_state, site_data_state, "
            "run_root, run_directory "
            "FROM runs WHERE run_id=?",
            (run,),
        ).fetchone()


def record_seal_end(scheduler, capsys, driver, submitted):
    """Let the ledger see the seal job end, which `clean` needs and the first `wait` does not wait for.

    A second `wait` records it and, unlike `reconcile`, leaves the scratch for `clean` to remove.
    """
    scheduler.wait(driver, submitted["seal_job"]["id"], "COMPLETED", timeout=30)
    call(capsys, 0, "wait", submitted["run_id"], "--poll", "0.5", "--deadline", "45s")


def loop(
    environment,
    capsys,
    monkeypatch,
    *,
    driver,
    same_host=False,
    ssh=False,
    store=None,
    root=None,
    submit=None,
    extra="",
    scratch="scratch_place",
):
    repo, scheduler, base = environment
    store = base / "store" if store is None else store
    root = base / "root" if root is None else root
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    shape(repo, direct=driver == "direct", extra=extra)
    result = submit() if submit else call(capsys, 0, "submit", "submit.toml")["result"]
    run = result["run_id"]
    run_dir = Path(result["run_directory"])
    assert run_dir == root / "proj" / "runs" / run.split("/")[1]
    if driver != "direct":
        assert len(result["jobs"]) == 2 and result["seal_job"]["name"] == "seal"
        assert len({row["id"] for row in scheduler.rows(driver)}) == 3
    else:
        assert len(result["jobs"]) == 1 and result["seal_job"] is None
    snapshots = list((root / "proj" / "snapshots").iterdir())
    assert len(snapshots) == 1
    waited = call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")
    assert waited["result"]["verdict"] == "done"
    assert facts(store, run)[:3] == ("succeeded", "sealed", "met")
    if driver != "direct":
        record_seal_end(scheduler, capsys, driver, result)
    if same_host:
        fetch(repo, run, host_identity(), base / "same-host")
        denied = call(capsys, 3, "clean", run)["result"]["runs"][0]
        assert "clean_manifest_on_store" in {item["code"] for item in denied["blockers"]}
    fetched = fetch(repo, run, "other-host", base / "other-host", ssh=ssh)
    assert (Path(fetched["destination"]) / "output" / "result").read_text() == "joined"
    assert facts(store, run)[3] == "complete"
    attestation = ("--attest-stopped", "stand-in scheduler confirmed all jobs stopped") if driver == "torque" else ()
    plan = call(capsys, 0, "clean", run, "--plan", *attestation)["result"]["runs"][0]
    assert not plan["blockers"]
    targets = {item["kind"]: Path(item["path"]) for item in plan["targets"]}
    assert {"run_directory", scratch, "snapshot"} <= targets.keys()
    assert targets["run_directory"] == run_dir and targets["snapshot"] == snapshots[0]
    cleaned = call(capsys, 0, "clean", run, *attestation)["result"]["runs"][0]
    assert cleaned["cleaned"] and all(t["state"] == "verified" for t in cleaned["targets"])
    assert facts(store, run)[4:] == ("cleaned", str(root), str(run_dir))
    assert all(not path.exists() for path in targets.values())
    return Path(fetched["destination"])


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="scratch removal needs Linux /proc")
@pytest.mark.parametrize("driver", ["slurm", "torque"])
@pytest.mark.parametrize("kind", ["run", "place", "node"])
def test_loop_with_each_scratch(prepared, capsys, monkeypatch, tool_env, driver, kind):  # noqa: F811
    repo, scheduler, base = prepared
    storage = {"root": str(base / "root"), "machine": "cluster1", "cache": {"default": str(base / "cache")}}
    capabilities = {"process_tracking": "cgroup"}
    if kind == "node":
        capabilities["node_scratch"] = str(base / "node")
    else:
        storage["scratch"] = {"default": "$DIR_RUN/scratch/tmp" if kind == "run" else str(base / "scratch")}
    site(tool_env, base, driver, storage=storage, capabilities=capabilities)
    (base / "cache").mkdir()
    outside = base / "outside"
    outside.mkdir()
    (outside / "keep").write_text("keep")
    # Every job leaves links that lead out of its scratch; only the last writes the cache, so only a later run finds it.
    extra = (
        'cp "$DIR_SCRATCH/.scratch-owner.toml" "$DIR_RUN/output/owner-$RUN_JOB-$RUN_TASK_INDEX"\n'
        f'ln -s {outside} "$DIR_SCRATCH/folder"\nln -s {outside}/keep "$DIR_SCRATCH/file"\n'
        'if [ -e "$DIR_CACHE/first" ]; then printf found > "$DIR_RUN/output/found"\n'
        'elif [ "$RUN_JOB" = combine ]; then : > "$DIR_CACHE/first"; fi\n'
    )

    def submit():
        stopped = run_launched(
            "rrun", ["submit", "submit.toml", "--json"], env={"RRUN_TEST": "checkpoint=submit.rundir"}, cwd=repo
        )
        assert stopped.returncode == 86, stopped.stdout + stopped.stderr
        (copied,) = base.glob("root/proj/runs/*/launcher.py")
        # The stand-in has no cgroups: the run's own launcher is told that nothing else is left in its job's.
        patch_launcher(copied, '_cgroup_evidence = lambda: {"mechanism": "cgroup"}')
        return call(capsys, 0, "submit", "--resume", "@last")["result"]

    fetched = loop(
        prepared,
        capsys,
        monkeypatch,
        driver=driver,
        submit=submit,
        extra=extra,
        scratch="node_local_scratch" if kind == "node" else "scratch_place",
    )
    place = base / ("node" if kind == "node" else "scratch")
    assert [path.relative_to(place) for path in place.rglob("*")] == ([] if kind == "run" else [Path("proj")])
    assert (outside / "keep").read_text() == "keep"
    records = [tomllib.loads(path.read_text()) for path in (fetched / "output").glob("owner-*")]
    assert len(records) == 3 and len({record["unit_id"] for record in records}) == 3
    for record in records:
        assert record["project"] == "proj" and record["unit"] == "production" and record["schema"] == 2
        assert record["machine"] == "cluster1" and record["account"] and ":" in record["owner"]
        assert record["purpose"].startswith("rrun proj/") and record["targets"] == record["holds"] == []
        assert record["keep"] == record["writers"] == []
        assert (record["review_on"] - record["created"]).days in (7, 8)
        parent = Path(record["dir"]).parent
        if kind == "run":
            assert parent.name == "tmp" and parent.parent.name == "scratch"
        else:
            assert parent == place / "proj"

    second = submit()
    assert (
        call(capsys, 0, "wait", second["run_id"], "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
    )
    assert (Path(second["run_directory"]) / "output" / "found").read_text() == "found"


@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_local_loop(prepared, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    site(tool_env, prepared[2], driver)
    loop(prepared, capsys, monkeypatch, driver=driver, same_host=driver == "slurm")


@pytest.mark.sshd
@pytest.mark.parametrize("driver", ["slurm", "torque"])
def test_ssh_loop(prepared, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    from rrun.common.transport import SSHTransport
    from support.sshd import PrivateSSHServer

    monkeypatch.setattr(SSHTransport, "session_directory", lambda self: None)
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())

    repo, scheduler, base = prepared
    with PrivateSSHServer(base / "sshd") as server:
        python = base / "remote-python"
        python.write_text(
            "#!/bin/sh\n"
            + "".join(
                f"export {key}={shlex.quote(scheduler.env[key])}\n"
                for key in ("PATH", "RRUN_STANDIN_STATE", "RRUN_STANDIN_USER", "RRUN_STANDIN_NODE", "TMPDIR")
                # GitHub's hosted Linux runner leaves TMPDIR unset.
                if key in scheduler.env
            )
            + f'exec {shlex.quote(sys.executable)} "$@"\n'
        )
        python.chmod(0o755)
        ssh = base / "ssh-bin"
        ssh.mkdir()
        wrapper = ssh / "ssh"
        wrapper.write_text(
            f'#!/bin/sh\nexec {shlex.quote(shutil.which("ssh"))} -F {shlex.quote(str(server.ssh_config))} "$@"\n'
        )
        wrapper.chmod(0o755)
        monkeypatch.setenv("PATH", str(ssh) + os.pathsep + os.environ["PATH"])
        write_config(
            tool_env, aliases={"test": server.alias}, values={"store": {"home": "local", "path": str(base / "store")}}
        )
        site(tool_env, base, driver, remote_python=str(python))
        loop(prepared, capsys, monkeypatch, driver=driver, ssh=True)
        assert server.accepted_connections() >= 2


@pytest.mark.systemd
def test_direct_loop(prepared, capsys, monkeypatch, tool_env):  # noqa: F811
    site(tool_env, prepared[2], "direct")
    loop(prepared, capsys, monkeypatch, driver="direct")


@pytest.fixture
def managed_stores(prepared, tool_env):  # noqa: F811
    _, _, base = prepared
    managed = base / "ledgers"
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={"store": {"path": str(base / "store"), "ledgers": str(managed)}},
    )
    return managed


def bind_project(repo, managed, capsys):
    staging = managed / "staging"
    with Store(staging) as store:
        store_id = store.store_id
    path = managed / f"shared-{store_id}"
    staging.rename(path)
    git(repo, "rm", "-q", "rrun-project.toml")
    binding = repo / ".rrun" / "project.toml"
    binding.parent.mkdir()
    binding.write_text(
        f'schema=2\n[project]\nkey="proj"\nid="{uuid4().hex}"\n'
        f'[defaults]\nsite="test"\n[ledger]\nname="shared"\nid="{store_id}"\n'
    )
    git(repo, "add", ".rrun/project.toml")
    git(repo, "-c", "user.email=example@example.invalid", "-c", "user.name=Example", "commit", "-qm", "bind ledger")
    call(capsys, 0, "project", "init")
    return path, store_id


@pytest.mark.parametrize("driver", ["slurm", "torque", pytest.param("direct", marks=pytest.mark.systemd)])
def test_project_ledger_loop(prepared, managed_stores, capsys, monkeypatch, tool_env, driver):  # noqa: F811
    repo, _, base = prepared
    store, store_id = bind_project(repo, managed_stores, capsys)
    root = base / "root" / "_ledgers" / store.name
    resolved = json.dumps({"root": str(base / "unused" / ".." / "root"), "scratch": {"default": str(base / "scratch")}})
    site(tool_env, base, driver, storage={"resolver": [sys.executable, "-c", f"print({resolved!r})"]})
    plan = call(capsys, 0, "submit", "submit.toml", "--dry-run")["result"]
    assert plan["storage"] == {"status": "unresolved", "root": None, "scratch": None}
    loop(prepared, capsys, monkeypatch, driver=driver, store=store, root=root)
    assert json.loads((root / ".rrun-root").read_text()) == {"schema": 1, "store_id": store_id}
    assert not (base / "root" / ".rrun-root").exists()
    with sqlite3.connect(base / "store" / "store.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM runs").fetchone() == (0,)


def test_project_ledger_isolation(prepared, managed_stores, capsys, monkeypatch, tool_env):  # noqa: F811
    repo, scheduler, base = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())
    site(tool_env, base, "slurm")
    shape(repo, direct=True)
    default = call(capsys, 0, "submit", "submit.toml")["result"]
    with Store(base / "store") as store:
        default_store_id = store.store_id
    roots = {base / "root": (default, default_store_id)}
    for number in range(2):
        checkout = base / f"project-{number}"
        git(repo, "clone", "-q", str(repo), str(checkout))
        monkeypatch.chdir(checkout)
        store, store_id = bind_project(checkout, managed_stores, capsys)
        project_root = base / "root" / "_ledgers" / store.name
        plan = call(capsys, 0, "submit", "submit.toml", "--dry-run")["result"]
        assert plan["storage"]["root"] == str(project_root)
        roots[project_root] = (call(capsys, 0, "submit", "submit.toml")["result"], store_id)

    paths = {}
    for root, (result, store_id) in roots.items():
        run_dir = Path(result["run_directory"])
        assert run_dir.parent == root / "proj" / "runs"
        assert json.loads((root / ".rrun-root").read_text())["store_id"] == store_id
        snapshot = Path(json.loads((run_dir / "launch-record.json").read_text())["snapshot_directory"])
        assert snapshot.parent == root / "proj" / "snapshots"
        assert json.loads((run_dir / "launch.json").read_text())["scratch"]["parent"] == str(base / "scratch" / "proj")
        paths[root] = (run_dir, snapshot)
        scheduler.wait("slurm", result["jobs"][0]["id"], "COMPLETED")

    refused = call(capsys, 3, "submit", "submit.toml", "--resume-from", default["run_id"])
    assert refused["error"]["code"] == "checkpoint_unavailable"

    monkeypatch.chdir(repo)
    scratch = {"default": str(base / "scratch")}
    site(tool_env, base, "slurm", storage={"root": str(project_root), "scratch": scratch})
    assert call(capsys, 3, "submit", "submit.toml")["error"]["code"] == "root_claimed"
    assert len(scheduler.rows("slurm")) == 3

    site(tool_env, base, "slurm", storage={"root": str(base / "unused"), "scratch": scratch})
    run = default["run_id"]
    assert call(capsys, 0, "wait", run, "--poll", "0.5", "--deadline", "45s")["result"]["verdict"] == "done"
    fetch(repo, run, "other-host", base / "other-host")
    assert call(capsys, 0, "clean", run)["result"]["runs"][0]["cleaned"]
    for root, (run_dir, snapshot) in paths.items():
        retained = root != base / "root"
        assert run_dir.exists() == retained
        assert snapshot.exists() == retained


def test_cut_submit_reply_resume_once(prepared, capsys, monkeypatch):  # noqa: F811
    from rrun.common.session import Session
    from rrun.drivers.slurm import SlurmDriver
    from support.scripted import ScriptedTransport

    repo, scheduler, _base = prepared
    original = SlurmDriver.submit

    def cut(self, real_session, *, request):
        transport = ScriptedTransport(
            cut_reply=True,
            replies={"submit_run": lambda frame: real_session.request("submit_run", frame["args"])},
        )
        with Session.open(
            transport, user="alice", hostnames=["node.example"], package="rrun.endpoint", modules={}, ops=["submit"]
        ) as scripted:
            return original(self, scripted, request=request)

    monkeypatch.setattr(SlurmDriver, "submit", cut)
    status = main(["submit", "submit.toml", "--json"])
    output = capsys.readouterr()
    assert status != 0, output.out + output.err
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    monkeypatch.setattr(SlurmDriver, "submit", original)
    resumed = call(capsys, 0, "submit", "--resume", "@last")["result"]
    assert len({row["id"] for row in scheduler.rows("slurm")}) == 1
    assert resumed["jobs"][0]["id"] == "1"
