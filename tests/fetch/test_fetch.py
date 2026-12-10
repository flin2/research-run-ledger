# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Verified retrieval integration over a local site."""

import base64
import contextlib
import json
from types import SimpleNamespace

import pytest

from observe.support_runs import seed
from seal.test_store import request
from rrun.codes import LedgerError
from rrun.commands.fetch import fetch
from rrun.common.sites import ABSENT
from rrun.endpoint import manifest
from rrun.store import Store
from rrun.store.schema import format_time


@pytest.fixture
def setup_fetch(tmp_path, monkeypatch):
    import rrun.commands.admin as admin
    import rrun.common.session as sessions
    import rrun.sites.config as configs
    import rrun.sites.project as projects
    import rrun.sites.tables as tables

    with Store(tmp_path / "store") as store:
        run, directory = seed(store, tmp_path / "site")
        (directory / "output").mkdir()
        (directory / "logs").mkdir()
        (directory / "output" / "a").write_text("alpha")
        (directory / "output" / "b").write_text("beta")
        entries = [e for e in manifest.build_manifest(directory) if e["path"].split("/")[0] in ("output", "logs")]
        digest = manifest.manifest_digest(entries)
        assert store.serve(
            request(
                "manifest.put",
                {
                    "digest": digest,
                    "file_count": len(entries),
                    "byte_total": 9,
                    "role": "seal",
                    "manifest_b64": base64.b64encode(manifest.encode_manifest(entries)).decode(),
                },
            )
        )["ok"]
        store.connection.execute("UPDATE jobs SET outcome='succeeded' WHERE run_id=?", (run,))
        seal = {
            "run_id": run,
            "digest": digest,
            "file_count": len(entries),
            "byte_total": 9,
            "expectations": "none",
            "unmet_patterns": [],
            "seal_job": None,
            "sealed_at": format_time(),
        }
        assert store.serve(request("seal.record", seal))["ok"]

        class Client:
            def query(self, op, args):
                return store.serve(request(op, args))

            def write(self, op, args):
                return store.serve(request(op, args))

        site = SimpleNamespace(
            key="cluster1",
            ssh={"alias": "local"},
            sources={"ssh.alias": "site file"},
            tables={"transfer": {"direct_max_bytes": ABSENT}},
        )
        config = SimpleNamespace(aliases={}, values={"transfer": {"command": ABSENT}})
        project = SimpleNamespace(id="a" * 32, root=tmp_path, retrieval_root="retrieved")
        monkeypatch.setattr(admin, "build_client", lambda *a: Client())
        monkeypatch.setattr(configs, "load_ledger_config", lambda: config)
        monkeypatch.setattr(projects, "find_project", lambda *a: project)
        monkeypatch.setattr(tables, "load_site_file", lambda *a, **k: site)
        monkeypatch.setattr(
            sessions,
            "open_site_session",
            lambda *a, **k: contextlib.nullcontext(SimpleNamespace(hello={"user": "test", "host": "test"})),
        )
        args = SimpleNamespace(run=run, actor=None, only=None, rest=None)
        yield SimpleNamespace(store=store, args=args, run=run, directory=directory, seal=seal, site=site, tmp=tmp_path)


def test_partial_full_and_repeat(setup_fetch):
    t = setup_fetch
    t.args.only = ["output/a"]
    with pytest.raises(LedgerError) as partial:
        fetch(t.args)
    assert partial.value.code == "fetch_partial"
    partial_result = partial.value.details["result"]
    assert (t.tmp / "retrieved" / partial_result["destination"].split("/")[-1] / "output" / "a").read_text() == "alpha"
    with pytest.raises(LedgerError) as repeated:
        fetch(t.args)
    assert repeated.value.details["result"]["files"] == "reused"
    assert t.store.connection.execute("SELECT count(*) FROM retrievals").fetchone()[0] == 1
    t.args.only = None
    full = fetch(t.args)
    assert full["files"] == 2
    assert json.loads((t.tmp / "retrieved" / t.run.split("/")[1] / "run-card.json").read_text())["run_id"] == t.run
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "complete"
    with pytest.raises(LedgerError):
        t.args.only = ["output/a"]
        fetch(t.args)
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "complete"
    assert t.store.serve(request("seal.record", t.seal))["ok"]
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "none"
    t.args.only = None
    assert fetch(t.args)["seal_number"] == 2
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "complete"


def test_tamper_and_size_gate(setup_fetch):
    t = setup_fetch
    t.site.tables["transfer"]["direct_max_bytes"] = 4
    with pytest.raises(LedgerError) as limited:
        fetch(t.args)
    assert limited.value.code == "transfer_needed"
    assert not (t.tmp / "retrieved").exists()
    t.site.tables["transfer"]["direct_max_bytes"] = ABSENT
    (t.directory / "output" / "a").write_text("tampered")
    with pytest.raises(LedgerError) as failed:
        fetch(t.args)
    assert failed.value.code == "fetch_verification_failed"
    assert not (t.tmp / "retrieved" / t.run.split("/")[1]).exists()
    assert t.store.connection.execute("SELECT kind FROM retrievals").fetchone()[0] == "failed"
    assert t.store.connection.execute("SELECT path, problem FROM retrieval_problems").fetchone()[:] == (
        "output/a",
        "mismatched",
    )
    assert t.store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "none"


@pytest.mark.parametrize("name", ["fetch.copied", "fetch.renamed"])
def test_checkpoint_repeat(setup_fetch, monkeypatch, name):
    import rrun.mover.builtin as mover

    t = setup_fetch

    def checkpoint(value):
        if value == name:
            raise RuntimeError("checkpoint")

    monkeypatch.setattr(mover, "checkpoint", checkpoint)
    with pytest.raises(RuntimeError, match="checkpoint"):
        fetch(t.args)
    assert t.store.connection.execute("SELECT count(*) FROM retrievals").fetchone()[0] == 0
    monkeypatch.setattr(mover, "checkpoint", lambda name: None)
    assert fetch(t.args)["kind"] == "complete"
    assert t.store.connection.execute("SELECT count(*) FROM retrievals").fetchone()[0] == 1


def test_open_run_is_refused_without_copy(setup_fetch):
    t = setup_fetch
    t.store.connection.execute(
        "UPDATE runs SET outputs_state='open', current_seal_number=NULL, current_seal_digest=NULL, "
        "expectations_state=NULL, retrieval_seal_number=NULL, retrieval_seal_digest=NULL"
    )
    with pytest.raises(LedgerError) as refusal:
        fetch(t.args)
    assert refusal.value.code == "fetch_not_sealed"
    assert "rrun wait" in refusal.value.message
    assert not (t.tmp / "retrieved").exists()


def test_recovers_after_manifest_written_before_card(setup_fetch):
    t = setup_fetch
    fetch(t.args)
    root = t.tmp / "retrieved" / t.run.split("/")[1]
    (root / "run-card.json").unlink()
    assert fetch(t.args)["files"] == "reused"
    assert (root / "run-card.json").is_file()


def test_local_transport_and_partial_exit(setup_fetch, monkeypatch, capsys):
    import getpass
    import rrun.endpoint as endpoint
    import rrun.common.session as sessions
    from rrun.cli import main
    from rrun.common.session import Session, endpoint_modules
    from rrun.common.transport import InProcessTransport

    t = setup_fetch
    monkeypatch.setattr(
        sessions,
        "open_site_session",
        lambda *a, **k: Session.open(
            InProcessTransport(),
            user=getpass.getuser(),
            hostnames=["*"],
            package=endpoint.__name__,
            modules=endpoint_modules(endpoint),
            ops=["stage"],
        ),
    )
    assert main(["fetch", t.run, "--only", "output/a", "--json"]) == 6
    result = json.loads(capsys.readouterr().out)
    assert result["result"]["kind"] == "partial"
    assert main(["fetch", t.run, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["kind"] == "complete"


def test_wrong_project_is_refused(setup_fetch, monkeypatch):
    import rrun.sites.project as projects

    t = setup_fetch
    monkeypatch.setattr(
        projects, "find_project", lambda *a: SimpleNamespace(id="b" * 32, root=t.tmp, retrieval_root="runs")
    )
    with pytest.raises(LedgerError) as exc:
        fetch(t.args)
    assert exc.value.code == "fetch_wrong_project"
    assert not (t.tmp / "retrieved").exists()


def test_checkout_uses_its_own_project_root(setup_fetch, monkeypatch):
    import subprocess
    import rrun.sites.project as projects

    t = setup_fetch
    repo = t.tmp / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "initial",
        ],
        check=True,
    )
    worktree = t.tmp / "checkout"
    subprocess.run(["git", "-C", str(repo), "worktree", "add", "-qb", "checkout", str(worktree)], check=True)
    (worktree / "rrun-project.toml").write_text(
        'schema = 1\n[project]\nkey = "example"\nid = "' + "a" * 32 + '"\n[defaults]\nretrieval_root = "saved"\n'
    )
    monkeypatch.setattr(projects, "find_project", projects.read_project)
    monkeypatch.chdir(worktree)
    result = fetch(t.args)
    assert result["destination"] == str(worktree / "saved" / t.run.split("/")[1])
    assert not (repo / "saved").exists()


def test_mover_exposes_mismatch_paths(setup_fetch):
    from rrun.mover.builtin import retrieve

    t = setup_fetch
    sealed = [e for e in manifest.build_manifest(t.directory) if e["path"].split("/")[0] in ("output", "logs")]
    (t.directory / "output" / "a").write_text("corrupt")
    config = SimpleNamespace(aliases={}, values={"transfer": {"command": ABSENT}})
    dest = t.tmp / "damaged"
    with pytest.raises(LedgerError) as error:
        retrieve(
            site=t.site,
            config=config,
            session=None,
            run_directory=str(t.directory),
            sealed_manifest=sealed,
            destination=dest,
        )
    assert error.value.code == "retrieval_mismatch"
    assert error.value.details["mismatched"] == ["output/a"]
    assert error.value.details["omitted"] == {"missing": 0, "extra": 0, "mismatched": 0}
    assert not dest.exists()


@pytest.mark.parametrize("checkpoint", ["fetch.copied", "fetch.renamed"])
def test_checkpoint_exits_process_and_repeats(tmp_path, checkpoint):
    import os
    import subprocess
    import sys

    source = tmp_path / "run"
    (source / "output").mkdir(parents=True)
    (source / "output" / "file").write_text("saved")
    destination = tmp_path / "retrieved"
    script = """
import sys
from types import SimpleNamespace
from rrun.common.checkpoints import install_test_hook
from rrun.common.sites import ABSENT
from rrun.endpoint.manifest import build_manifest
from rrun.mover.builtin import retrieve
install_test_hook()
site = SimpleNamespace(key="local", ssh={"alias": "local"},
                       sources={"ssh.alias": "site file"}, tables={"transfer": {"direct_max_bytes": ABSENT}})
config = SimpleNamespace(aliases={}, values={"transfer": {"command": ABSENT}})
retrieve(site=site, config=config, session=None, run_directory=sys.argv[1],
         sealed_manifest=build_manifest(sys.argv[1]), destination=sys.argv[2])
"""
    env = os.environ.copy()
    env["RRUN_TEST"] = "checkpoint=" + checkpoint
    args = [sys.executable, "-c", script, str(source), str(destination)]
    assert subprocess.run(args, env=env, check=False).returncode == 86
    assert destination.exists() == (checkpoint == "fetch.renamed")
    env.pop("RRUN_TEST")
    assert subprocess.run(args, env=env, check=False).returncode == 0
    assert (destination / "output" / "file").read_text() == "saved"
