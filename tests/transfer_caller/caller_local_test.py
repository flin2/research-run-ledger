# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the caller, store, and local HopCopy stand-in together."""

from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from rrun.client.client import Client
from rrun.client.transport import InProcessTransport, Unreachable
from rrun.codes import LedgerError
from rrun.common.checkpoints import TEST_EXIT
from rrun.common.output import ToolError
from rrun.common.runner import run
from rrun.mover.transfer import Transfer
from rrun.sites.config import load_ledger_config
from rrun.sites.tables import load_site_file
from rrun.store import Store
from rrun.store.schema import format_time


_ACTOR = {"kind": "person", "user": "tester"}
_RUN = {"run_id": "alpha/run", "project": "alpha", "purpose": "snapshot"}
_STANDIN = Path(__file__).resolve().parents[1] / "standins/hopcopy/hopcopy"


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    for key in os.environ:
        if key.startswith("RRUN_HOPCOPY_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("RRUN_HOPCOPY_MODE", "local")
    monkeypatch.setenv("RRUN_HOPCOPY_STATE_DIR", str(tmp_path / "hop-state"))
    monkeypatch.setenv("RRUN_HOPCOPY_ACCOUNT", "tester")
    monkeypatch.setenv("RRUN_HOPCOPY_HOST", "example-host")
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: "host-one")

    wrapper = tmp_path / "transfer.py"
    wrapper.write_text(
        "import json, os, subprocess, sys\nfrom pathlib import Path\n"
        f"with Path({str(tmp_path / 'calls')!r}).open('a') as log:\n"
        "    log.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        f"argv = [sys.executable, {str(_STANDIN)!r}, *sys.argv[1:]]\n"
        "if sys.argv[1] == 'copy' and os.environ.get('DROP_COPY_REPLY') == '1':\n"
        "    sys.exit(subprocess.run(argv, stdout=subprocess.PIPE, check=False).returncode)\n"
        "os.execv(sys.executable, argv)\n",
        encoding="utf-8",
    )
    config_dir = tmp_path / "_isolated/config/rrun"
    sites = config_dir / "sites"
    sites.mkdir(parents=True)
    (config_dir / "config.toml").write_text(
        f"[transfer]\ncommand = {json.dumps([sys.executable, str(wrapper)])}\n", encoding="utf-8"
    )

    def site(name, transfer=""):
        (sites / f"{name}.toml").write_text(
            f'schema = 1\n[site]\nkey = "{name}"\nuser = "tester"\nhostnames = ["example-host"]\n'
            f'[storage]\nroot = {json.dumps(str(tmp_path))}\n[scheduler]\ndriver = "direct"\n' + transfer,
            encoding="utf-8",
        )

    site("cluster", '[transfer]\nsite = "copy-cluster"\n')
    site("plain")
    source = tmp_path / "source"
    source.mkdir()
    (source / "payload").write_bytes(b"example payload")
    client = Client(tmp_path / "client", InProcessTransport(tmp_path / "store"), _ACTOR)
    assert client.register("project.register", {"project_id": "a" * 32, "key": "alpha"})["ok"]
    with Store(tmp_path / "store") as store:
        connection = store.connection
        actor = connection.execute("SELECT registered_by FROM projects").fetchone()[0]
        at = format_time()
        connection.execute(
            "INSERT INTO runs (run_id, project_id, runname, kind, registered_at, submitted_by, "
            "launch_changed_at, jobs_changed_at, outputs_changed_at, retrieval_changed_at, site_data_changed_at) "
            "VALUES (?, ?, ?, 'validation', ?, ?, ?, ?, ?, ?, ?)",
            ("alpha/run", "a" * 32, "run", at, actor, at, at, at, at, at),
        )
        digest = "a" * 64
        connection.execute("INSERT INTO manifests VALUES (?, 0, 0, 0, ?)", (digest, at))
        connection.execute(
            "INSERT INTO seals (run_id, seal_number, manifest_digest, sealed_at, file_count, byte_total, "
            "expectations_result) VALUES (?, 1, ?, ?, 0, 0, 'none')",
            ("alpha/run", digest, at),
        )
    return Transfer(client, load_ledger_config())


def _calls(root):
    path = root / "calls"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def _requests(root):
    with Store(root / "store") as store:
        return [dict(row) for row in store.connection.execute("SELECT * FROM transfer_requests ORDER BY rowid")]


def _record(root):
    (path,) = (root / "hop-state").glob("*.json")
    return json.loads(path.read_text())["result"]


def _snapshot(workspace, root, **extra):
    return workspace.copy(root / "source", root / "destination", **_RUN, **extra)


def _request_id(argv):
    return argv[argv.index("--request-id") + 1]


def test_snapshot_and_receipt(workspace, tmp_path):
    config = load_ledger_config()
    site = load_site_file("cluster", config=config)
    result = _snapshot(workspace, tmp_path, destination_site=site, yes_large=True)
    receipt, files = workspace.receipt(result["attempt"])
    assert receipt["read_only"] is True
    assert receipt["destination"]["site"] == "copy-cluster"
    assert {entry["path"] for entry in files} == {".", "payload"}
    version, copy, read = _calls(tmp_path)
    assert version == ["version", "--json"]
    assert copy[:3] == ["copy", str(tmp_path / "source"), f"copy-cluster:{tmp_path / 'destination'}"]
    assert copy[copy.index("--run") + 1] == _RUN["run_id"]
    assert copy[copy.index("--project") + 1] == _RUN["project"]
    assert copy[-4:] == ["--yes-large", "--if-exists", "same", "--read-only"]
    assert read == ["receipt", result["attempt"], "--files", "--json"]
    (request,) = _requests(tmp_path)
    assert (request["attempt_id"], request["outcome"]) == (result["attempt"], "published")
    assert request["final_at"] and request["transfer_request_id"] == _request_id(copy)


def test_retrieval_selection(workspace, tmp_path):
    source = tmp_path / "source"
    (source / "omit").write_text("unselected", encoding="utf-8")
    (source / "empty").mkdir()
    site = load_site_file("plain", config=load_ledger_config())
    result = workspace.copy(
        source,
        tmp_path / "destination",
        run_id=_RUN["run_id"],
        project=_RUN["project"],
        purpose="retrieval",
        source_site=site,
        seal_number=1,
        selection_digest="b" * 64,
        files=["payload", "empty"],
    )
    receipt, files = workspace.receipt(result["attempt"])
    assert receipt["read_only"] is False
    assert {entry["path"] for entry in files} == {".", "payload", "empty"}
    copy = _calls(tmp_path)[1]
    assert copy[1] == f"plain:{source}"
    assert "--files-from" in copy
    assert not Path(copy[copy.index("--files-from") + 1]).exists()
    assert "--yes-large" not in copy and "--read-only" not in copy and "--if-exists" not in copy


@pytest.mark.parametrize("name", ["two\nlines", "two\rlines"])
def test_retrieval_refuses_file_list_delimiters(workspace, tmp_path, name):
    with pytest.raises(LedgerError) as error:
        workspace.copy(
            tmp_path / "source",
            tmp_path / "destination",
            run_id=_RUN["run_id"],
            project=_RUN["project"],
            purpose="retrieval",
            seal_number=1,
            files=[name],
        )
    assert error.value.code == "transfer_selection_unsupported"
    assert error.value.exit_class == 3
    assert repr(name) in str(error.value) and "cannot carry" in str(error.value)
    assert _requests(tmp_path) == _calls(tmp_path) == []


def test_lost_reply_repeats_request_without_copying(workspace, tmp_path, monkeypatch):
    monkeypatch.setenv("DROP_COPY_REPLY", "1")
    with pytest.raises(LedgerError) as error:
        _snapshot(workspace, tmp_path)
    assert error.value.exit_class == 5
    (request,) = _requests(tmp_path)
    assert request["attempt_id"] is None and request["final_at"] is None
    attempt = _record(tmp_path)["attempt"]
    destination = tmp_path / "destination/payload"
    original = destination.stat()
    (tmp_path / "source/payload").unlink()
    monkeypatch.delenv("DROP_COPY_REPLY")
    assert _snapshot(workspace, tmp_path)["attempt"] == attempt
    version, first, second = _calls(tmp_path)
    assert version[0] == "version" and first == second
    assert _request_id(second) == request["transfer_request_id"]
    assert (destination.stat().st_ino, destination.stat().st_mtime_ns) == (original.st_ino, original.st_mtime_ns)
    assert destination.read_bytes() == b"example payload"


def test_interrupted_copy_resumes_its_attempt(workspace, tmp_path, monkeypatch):
    monkeypatch.setenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "4")
    output = StringIO()
    assert run(lambda: _snapshot(workspace, tmp_path), json_output=True, stdout=output) == 130
    (request,) = _requests(tmp_path)
    assert request["final_at"] is None and request["attempt_id"] == _record(tmp_path)["attempt"]
    assert not (tmp_path / "destination").exists()
    assert _snapshot(workspace, tmp_path)["attempt"] == request["attempt_id"]
    assert _calls(tmp_path)[-1] == ["resume", request["attempt_id"], "--json"]
    assert _requests(tmp_path)[0]["outcome"] == "published"


@pytest.mark.parametrize("exit_code", [5, 6])
def test_unknown_and_cleanup_pending(workspace, tmp_path, monkeypatch, exit_code):
    from rrun.common.output import ToolError

    monkeypatch.setenv("RRUN_HOPCOPY_POST_PUBLISH_EXIT", str(exit_code))
    if exit_code == 5:
        with pytest.raises(ToolError) as error:
            _snapshot(workspace, tmp_path)
        (request,) = _requests(tmp_path)
        assert request["final_at"] is None
        assert error.value.exit_class == "unknown"
        assert error.value.fix == f"hopcopy resume {request['attempt_id']}"
        assert _snapshot(workspace, tmp_path)["attempt"] == request["attempt_id"]
        assert _calls(tmp_path)[-1] == ["resume", request["attempt_id"], "--json"]
    else:
        result = _snapshot(workspace, tmp_path)
        assert result["cleanup_error"]["code"] == "cleanup_pending"
        assert result["cleanup_error"]["fix"] == f"hopcopy cleanup {result['attempt']}"
        assert workspace.receipt(result["attempt"])[0] is not None
    assert _requests(tmp_path)[0]["outcome"] == "published"


def test_unacknowledged_request_runs_no_transfer_command(workspace, tmp_path):
    class Offline:
        def send(self, request):
            raise Unreachable("offline")

    workspace.client.transport = Offline()
    with pytest.raises(LedgerError) as error:
        _snapshot(workspace, tmp_path)
    assert error.value.code == "store_unreachable"
    assert workspace.client.spool.pending() == []
    assert _calls(tmp_path) == []


@pytest.mark.parametrize("checkpoint", ["transfer.requested", "transfer.started"])
def test_checkpoint_restart_uses_one_attempt(workspace, tmp_path, monkeypatch, checkpoint):
    program = """
from pathlib import Path
import sys
from rrun.client.client import Client
from rrun.client.machine import _set_test_identity
from rrun.client.transport import InProcessTransport
from rrun.common.checkpoints import install_test_hook
from rrun.mover.transfer import Transfer
from rrun.sites.config import load_ledger_config
root = Path(sys.argv[1])
_set_test_identity("host-one")
install_test_hook()
client = Client(root / "client", InProcessTransport(root / "store"), {"kind": "person", "user": "tester"})
Transfer(client, load_ledger_config()).copy(
    root / "source", root / "destination", **{"run_id": "alpha/run", "project": "alpha", "purpose": "snapshot"}
)
"""
    if checkpoint == "transfer.started":
        monkeypatch.setenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "4")
    crashed = subprocess.run(
        [sys.executable, "-c", program, str(tmp_path)],
        env={**os.environ, "RRUN_TEST": f"checkpoint={checkpoint}"},
        capture_output=True,
        check=False,
        timeout=20,
    )
    assert crashed.returncode == TEST_EXIT, crashed.stderr.decode()
    (request,) = _requests(tmp_path)
    assert request["attempt_id"] is None and request["final_at"] is None
    if checkpoint == "transfer.requested":
        assert _calls(tmp_path) == []
    else:
        assert [argv[0] for argv in _calls(tmp_path)] == ["version", "copy"]
        assert _record(tmp_path)["request_id"] == request["transfer_request_id"]
    result = _snapshot(workspace, tmp_path)
    assert result["attempt"] == _record(tmp_path)["attempt"]
    copies = [argv for argv in _calls(tmp_path) if argv[0] == "copy"]
    assert [_request_id(argv) for argv in copies] == [request["transfer_request_id"]] * len(copies)
    assert len(copies) == (1 if checkpoint == "transfer.requested" else 2)
    if checkpoint == "transfer.started":
        assert _calls(tmp_path)[-1] == ["resume", result["attempt"], "--json"]


@pytest.mark.parametrize("second_host", ["host-two", "host-one"], ids=["other-workstation", "same-host-profile"])
def test_other_client_must_take_over(workspace, tmp_path, monkeypatch, second_host):
    monkeypatch.setenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "4")
    with pytest.raises(KeyboardInterrupt):
        _snapshot(workspace, tmp_path)
    (first,) = _requests(tmp_path)
    first_calls = _calls(tmp_path)

    profile = tmp_path / "second-config/rrun"
    profile.mkdir(parents=True)
    config_text = (tmp_path / "_isolated/config/rrun/config.toml").read_text(encoding="utf-8")
    (profile / "config.toml").write_text(config_text, encoding="utf-8")
    monkeypatch.setenv("RRUN_HOPCOPY_STATE_DIR", str(tmp_path / "second-hop-state"))
    monkeypatch.setattr("rrun.client.client.host_identity", lambda: second_host)
    other = Transfer(
        Client(tmp_path / "second-client", workspace.client.transport, _ACTOR),
        load_ledger_config({**os.environ, "XDG_CONFIG_HOME": str(profile.parent)}),
    )
    assert other.client.client_id != first["issuing_client_id"]
    with pytest.raises(LedgerError) as error:
        _snapshot(other, tmp_path)
    assert error.value.code == "transfer_elsewhere" and error.value.exit_class == 3
    for origin in ("host-one", first["issuing_client_id"], first["transfer_request_id"], first["attempt_id"]):
        assert origin in str(error.value)
    assert "--takeover REASON" in error.value.fix
    assert _calls(tmp_path) == first_calls
    assert not (tmp_path / "second-hop-state").exists()

    # Keep the takeover open once to show that restarting it reuses the new request.
    with pytest.raises(KeyboardInterrupt):
        _snapshot(other, tmp_path, takeover="First profile unavailable")
    original, successor = _requests(tmp_path)
    assert successor["host_id"] == second_host
    assert successor["issuing_client_id"] == other.client.client_id
    assert original["superseded_by"] == successor["transfer_request_id"]
    assert _request_id(_calls(tmp_path)[-1]) == successor["transfer_request_id"] != original["transfer_request_id"]
    assert len(list((tmp_path / "second-hop-state").glob("*.json"))) == 1
    assert _snapshot(other, tmp_path, takeover="First profile unavailable")["attempt"] == successor["attempt_id"]
    assert _calls(tmp_path)[-1] == ["resume", successor["attempt_id"], "--json"]
    assert len(_requests(tmp_path)) == 2


@pytest.mark.parametrize("blocker", ["transfer_paths_differ", "attempt_not_found"])
def test_issuing_client_can_take_over_its_own_request(workspace, tmp_path, monkeypatch, blocker):
    monkeypatch.setenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "4")
    with pytest.raises(KeyboardInterrupt):
        _snapshot(workspace, tmp_path)
    (first,) = _requests(tmp_path)
    assert first["final_at"] is None and first["attempt_id"]
    monkeypatch.delenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES")
    target = tmp_path / "destination"
    if blocker == "transfer_paths_differ":
        target = tmp_path / "different-destination"
    else:
        monkeypatch.setenv("RRUN_HOPCOPY_STATE_DIR", str(tmp_path / "replacement-hop-state"))

    before = _calls(tmp_path)
    with pytest.raises((LedgerError, ToolError)) as exc:
        workspace.copy(tmp_path / "source", target, **_RUN)
    error = exc.value
    assert error.code == blocker
    assert _requests(tmp_path) == [first]
    if blocker == "transfer_paths_differ":
        assert error.exit_class == 3 and error.fix == "pass --takeover REASON"
        assert all(first[key] in str(error) for key in ("transfer_request_id", "source_path", "destination_path"))
        assert _calls(tmp_path) == before
    else:
        assert _calls(tmp_path)[len(before) :] == [["resume", first["attempt_id"], "--json"]]

    copied = workspace.copy(tmp_path / "source", target, **_RUN, takeover="original attempt unavailable")
    original, replacement = _requests(tmp_path)
    assert replacement["issuing_client_id"] == first["issuing_client_id"]
    assert original["superseded_by"] == replacement["transfer_request_id"]
    assert replacement["transfer_request_id"] != first["transfer_request_id"]
    assert replacement["attempt_id"] == copied["attempt"] != first["attempt_id"]
    assert replacement["final_at"] is not None
    assert (target / "payload").read_bytes() == b"example payload"
