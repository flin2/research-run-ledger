# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Built-in copy integration tests."""

from types import SimpleNamespace
import getpass
import os
import re
import shutil
import subprocess
import sys
import time

import pytest

from rrun.codes import LedgerError
from rrun.common.sites import ABSENT
from rrun.common.session import Session
from rrun.common.session import endpoint_modules
from rrun.common.transport import InProcessTransport, SSHTransport
from rrun.endpoint import manifest, stage
import rrun.endpoint as endpoint_package
import rrun.mover.builtin as builtin
from rrun.mover.builtin import place_snapshot, retrieve
from support.sshd import PrivateSSHServer
from test_stage import Context


class LocalSession:
    def request(self, operation, args):
        return stage.OPS[operation](args, Context())


def inputs(tmp_path, limit=ABSENT):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_text("source")
    entries = manifest.build_manifest(source)
    snapshot = SimpleNamespace(
        root=source,
        manifest=entries,
        directory_name="a" * 12 + "-" + manifest.manifest_digest(entries)[:12],
        byte_total=6,
    )
    site = SimpleNamespace(
        key="example",
        ssh={"alias": "local"},
        sources={"ssh.alias": "site file"},
        tables={"transfer": {"direct_max_bytes": limit}},
    )
    config = SimpleNamespace(aliases={}, values={"transfer": {"command": ABSENT}})
    kwargs = dict(
        site=site,
        config=config,
        session=LocalSession(),
        root=str(tmp_path / "root"),
        store_id="a" * 32,
        project="example",
        token="1" * 32,
    )
    return snapshot, kwargs


def test_local_placement_and_reuse(tmp_path):
    snapshot, kwargs = inputs(tmp_path)
    result = place_snapshot(snapshot, **kwargs)
    assert result["status"] == "published"
    assert manifest.build_manifest(result["path"]) == snapshot.manifest
    assert place_snapshot(snapshot, **kwargs)["status"] == "reused"


def test_root_claim_refusal_has_class_three_without_session_mapping(tmp_path):
    snapshot, kwargs = inputs(tmp_path)
    with Session.open(
        InProcessTransport(),
        user=getpass.getuser(),
        hostnames=["*"],
        package="rrun.endpoint",
        modules={},
        ops=["stage"],
    ) as session:
        kwargs["session"] = session
        assert place_snapshot(snapshot, **kwargs)["status"] == "published"
        kwargs["store_id"] = "b" * 32
        with pytest.raises(LedgerError) as exc:
            place_snapshot(snapshot, **kwargs)
        assert exc.value.code == "root_claimed"
        assert exc.value.exit_class == 3


def test_limit_refused_before_root_creation(tmp_path):
    snapshot, kwargs = inputs(tmp_path, 5)
    with pytest.raises(LedgerError) as exc:
        place_snapshot(snapshot, **kwargs)
    assert exc.value.code == "transfer_needed"
    assert not (tmp_path / "root").exists()


def test_local_copy_does_not_write_to_concurrent_winner(tmp_path, monkeypatch):
    snapshot, kwargs = inputs(tmp_path)
    staging = tmp_path / "staging"
    staging.mkdir()
    winner = tmp_path / "winner"

    class RaceSession:
        def request(self, operation, args):
            if operation == "stage_prepare":
                return {"status": "staging", "path": str(staging)}
            if operation == "stage_reset":
                return {"status": "reused", "path": str(winner)}
            raise AssertionError(operation)

    def no_copy(*args, **kwargs):
        raise AssertionError("must not copy over the published snapshot")

    monkeypatch.setattr(builtin.shutil, "copytree", no_copy)
    kwargs["session"] = RaceSession()
    assert place_snapshot(snapshot, **kwargs) == {"status": "reused", "path": str(winner)}


def test_stream_over_second_channel(tmp_path):
    snapshot, kwargs = inputs(tmp_path)
    kwargs["site"].ssh["alias"] = "remote"
    with Session.open(
        InProcessTransport(),
        user=getpass.getuser(),
        hostnames=["*"],
        package="rrun.endpoint",
        modules={},
        ops=["stage"],
    ) as session:
        kwargs["session"] = session
        result = place_snapshot(snapshot, **kwargs)
    assert result["status"] == "published"
    assert manifest.build_manifest(result["path"]) == snapshot.manifest


@pytest.mark.parametrize("transport", ["local", "stream"])
def test_retrieve_verified_never_overwrites(tmp_path, transport):
    _snapshot, kwargs = inputs(tmp_path)
    run = tmp_path / "run"
    (run / "output").mkdir(parents=True)
    (run / "logs").mkdir()
    (run / "output" / "one").write_text("data")
    (run / "output" / "two").write_text("data2")
    (run / "logs" / "job").write_text("log")
    sealed = manifest.build_manifest(run)
    dest = tmp_path / "fetched"
    if transport == "stream":
        kwargs["site"].ssh["alias"] = "remote"
    with Session.open(
        InProcessTransport(),
        user=getpass.getuser(),
        hostnames=["*"],
        package="rrun.endpoint",
        modules={},
        ops=["stage"],
    ) as session:
        args = dict(
            site=kwargs["site"],
            config=kwargs["config"],
            session=session,
            run_directory=str(run),
            sealed_manifest=sealed,
            destination=dest,
            selected=["output/one"],
        )
        assert retrieve(**args)["status"] == "retrieved"
        assert retrieve(**args)["status"] == "reused"
        assert not (dest / "output/two").exists()
        (dest / "output/one").write_text("damaged")
        with pytest.raises(LedgerError) as exc:
            retrieve(**args)
        assert exc.value.code == "destination_exists"
        assert (dest / "output/one").read_text() == "damaged"


def test_retrieve_corrupt_source_leaves_no_destination(tmp_path):
    _snapshot, kwargs = inputs(tmp_path)
    run = tmp_path / "run"
    (run / "output").mkdir(parents=True)
    (run / "output" / "file").write_text("original")
    sealed = manifest.build_manifest(run)
    (run / "output" / "file").write_text("changed")
    dest = tmp_path / "fetched"
    with pytest.raises(LedgerError) as exc:
        retrieve(
            site=kwargs["site"],
            config=kwargs["config"],
            session=None,
            run_directory=str(run),
            sealed_manifest=sealed,
            destination=dest,
        )
    assert exc.value.code == "retrieval_mismatch"
    assert not dest.exists()


def test_fallback_retrieval_refuses_destination_created_before_rename(tmp_path, monkeypatch):
    _snapshot, kwargs = inputs(tmp_path)
    run = tmp_path / "run"
    (run / "output").mkdir(parents=True)
    (run / "output" / "file").write_text("sealed")
    destination = tmp_path / "retrieved"
    rename = stage._rename_no_replace
    monkeypatch.setattr(stage.ctypes, "CDLL", lambda *args, **kwargs: SimpleNamespace())

    def concurrent_destination(source, target):
        if target == str(destination):
            destination.mkdir()
            (destination / "keep").write_text("existing")
        return rename(source, target)

    monkeypatch.setattr(stage, "_rename_no_replace", concurrent_destination)
    with pytest.raises(LedgerError) as exc:
        retrieve(
            site=kwargs["site"],
            config=kwargs["config"],
            session=None,
            run_directory=str(run),
            sealed_manifest=manifest.build_manifest(run),
            destination=destination,
        )
    assert exc.value.code == "destination_exists"
    assert (destination / "keep").read_text() == "existing"


@pytest.mark.parametrize(
    "version,remote_present,expected",
    [
        ("rsync  version 2.6.9  protocol version 29", True, False),
        ("openrsync: protocol version 29; rsync version 3.2.3", True, False),
        ("rsync  version 3.2.3  protocol version 31", True, True),
        ("rsync  version 3.2.3  protocol version 31", False, False),
        ("unknown implementation", True, False),
    ],
)
def test_rsync_version_selection(tmp_path, monkeypatch, version, remote_present, expected):
    executable = tmp_path / "rsync"
    executable.write_text("#!/bin/sh\nprintf '%s\\n' " + repr(version) + "\n")
    executable.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    transport = SSHTransport("example", fresh_login=False, login_shell=False, python="python3")
    session = SimpleNamespace(transport=transport, request=lambda op, args: {"rsync": remote_present})
    assert builtin._use_rsync(session) is expected


@pytest.mark.sshd
@pytest.mark.rsync
def test_rsync_interrupted_resume_and_retrieval(tmp_path, monkeypatch):
    # The built-in copy uses rsync only at version 3 or newer (macOS ships 2.6.9 or openrsync).
    version = subprocess.run(["rsync", "--version"], capture_output=True, text=True, check=False).stdout
    if "openrsync" in version.lower() or not re.search(r"version (?:[3-9]|[1-9][0-9])\.", version):
        pytest.skip("requires rsync 3 or newer")
    snapshot, kwargs = inputs(tmp_path)
    (snapshot.root / "file").write_bytes(os.urandom(512 * 1024))
    snapshot.manifest = manifest.build_manifest(snapshot.root)
    snapshot.directory_name = "a" * 12 + "-" + manifest.manifest_digest(snapshot.manifest)[:12]
    snapshot.byte_total = 512 * 1024
    kwargs["site"].ssh["alias"] = "remote"
    with PrivateSSHServer(tmp_path / "sshd") as server:
        transport = SSHTransport(
            server.alias, fresh_login=False, login_shell=False, python=sys.executable, ssh_config=server.ssh_config
        )
        monkeypatch.setattr(transport, "session_directory", lambda: None)
        with Session.open(
            transport,
            user=getpass.getuser(),
            hostnames=["*"],
            package="rrun.endpoint",
            modules=endpoint_modules(endpoint_package),
            ops=["stage"],
        ) as session:
            kwargs["session"] = session
            actual = builtin._rsync

            def interrupt(current, source, destination):
                shell, env = builtin._rsync_options(current)
                remote = current.transport.alias + ":" + destination + "/"
                proc = subprocess.Popen(
                    [
                        "rsync",
                        "-a",
                        "--partial",
                        "--bwlimit=64",
                        "--protect-args",
                        "-e",
                        shell,
                        str(source) + "/",
                        remote,
                    ],
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                time.sleep(0.5)
                proc.terminate()
                proc.wait(timeout=10)
                raise InterruptedError("copy interrupted")

            monkeypatch.setattr(builtin, "_rsync", interrupt)
            with pytest.raises(InterruptedError):
                place_snapshot(snapshot, **kwargs)
            monkeypatch.setattr(builtin, "_rsync", actual)
            assert place_snapshot(snapshot, **kwargs)["status"] == "published"
            run = tmp_path / "remote-run"
            (run / "output").mkdir(parents=True)
            shutil.copyfile(snapshot.root / "file", run / "output/file")
            result = retrieve(
                site=kwargs["site"],
                config=kwargs["config"],
                session=session,
                run_directory=str(run),
                sealed_manifest=manifest.build_manifest(run),
                destination=tmp_path / "retrieved",
            )
            assert result["status"] == "retrieved"
            assert (tmp_path / "retrieved/output/file").read_bytes() == (run / "output/file").read_bytes()


@pytest.mark.sshd
def test_ssh_stream_placement_and_retrieval(tmp_path, monkeypatch):
    snapshot, kwargs = inputs(tmp_path)
    kwargs["site"].ssh["alias"] = "remote"
    monkeypatch.setattr(builtin, "_use_rsync", lambda session: False)
    with PrivateSSHServer(tmp_path / "sshd") as server:
        transport = SSHTransport(
            server.alias, fresh_login=False, login_shell=False, python=sys.executable, ssh_config=server.ssh_config
        )
        monkeypatch.setattr(transport, "session_directory", lambda: None)
        with Session.open(
            transport,
            user=getpass.getuser(),
            hostnames=["*"],
            package="rrun.endpoint",
            modules=endpoint_modules(endpoint_package),
            ops=["stage"],
        ) as session:
            kwargs["session"] = session
            result = place_snapshot(snapshot, **kwargs)
            assert result["status"] == "published"
            assert manifest.build_manifest(result["path"]) == snapshot.manifest
            run = tmp_path / "remote-run"
            (run / "logs").mkdir(parents=True)
            (run / "logs/file").write_text("streamed")
            result = retrieve(
                site=kwargs["site"],
                config=kwargs["config"],
                session=session,
                run_directory=str(run),
                sealed_manifest=manifest.build_manifest(run),
                destination=tmp_path / "retrieved",
            )
            assert result["status"] == "retrieved"
            assert (tmp_path / "retrieved/logs/file").read_text() == "streamed"


@pytest.mark.parametrize("checkpoint", ["ep.stage.copied", "ep.stage.published"])
def test_checkpoint_process_exit_and_repeat(tmp_path, checkpoint):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_text("checkpoint data")
    script = """
import getpass
import sys
from types import SimpleNamespace
from rrun.common.checkpoints import install_test_hook
from rrun.common.session import Session
from rrun.common.sites import ABSENT
from rrun.common.transport import InProcessTransport
from rrun.endpoint.manifest import build_manifest, manifest_digest
from rrun.mover.builtin import place_snapshot
install_test_hook()
source, root = sys.argv[1:]
entries = build_manifest(source)
snapshot = SimpleNamespace(root=source, manifest=entries, byte_total=15,
                           directory_name='a' * 12 + '-' + manifest_digest(entries)[:12])
site = SimpleNamespace(key='site', sources={'ssh.alias': 'site file'}, ssh={'alias': 'local'},
                       tables={'transfer': {'direct_max_bytes': ABSENT}})
config = SimpleNamespace(aliases={}, values={'transfer': {'command': ABSENT}})
with Session.open(InProcessTransport(), user=getpass.getuser(), hostnames=['*'], package='rrun.endpoint',
                  modules={}, ops=['stage']) as session:
    place_snapshot(snapshot, site=site, config=config, session=session, root=root, store_id='a' * 32,
                   project='example', token='1' * 32)
"""
    env = os.environ.copy()
    env["RRUN_TEST"] = "checkpoint=" + checkpoint
    first = subprocess.run([sys.executable, "-c", script, str(source), str(tmp_path / "root")], env=env)
    assert first.returncode == 86
    if checkpoint == "ep.stage.copied":
        staging = tmp_path / "root/example/snapshots" / (".staging-tree-" + "1" * 32)
        assert staging.stat().st_mode & 0o077 == 0
    del env["RRUN_TEST"]
    repeat = subprocess.run([sys.executable, "-c", script, str(source), str(tmp_path / "root")], env=env)
    assert repeat.returncode == 0
    name = "a" * 12 + "-" + manifest.manifest_digest(manifest.build_manifest(source))[:12]
    assert (tmp_path / "root/example/snapshots" / name / "file").read_text() == "checkpoint data"
