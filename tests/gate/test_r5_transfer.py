# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R5 gate against the real HopCopy CLI and a local rclone relay."""

import json
import os
from pathlib import Path
import pwd
import shlex
import sqlite3
import subprocess
import sys
import time

import pytest

from gate.test_r2_loop import call
from rrun.client import machine
from rrun.endpoint import manifest
from rrun.mover import publication
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.relay import StandInRelay
from support.sites import write_config, write_site


HOPCOPY_TREE = os.environ.get("RRUN_GATE_HOPCOPY")
pytestmark = [
    pytest.mark.rclone,
    pytest.mark.skipif(
        not HOPCOPY_TREE or not (Path(HOPCOPY_TREE) / "src/hopcopy/cli.py").is_file(),
        reason="set RRUN_GATE_HOPCOPY to a HopCopy source tree",
    ),
]
GIB = 1024**3


@pytest.fixture
def hopcopy(tmp_path):
    source = Path(HOPCOPY_TREE).resolve()
    assert (source / "tests/support/launcher.py").is_file()
    launcher = tmp_path / "launch-hopcopy.py"
    launcher.write_text(
        """import os
import signal
import sys
from pathlib import Path
from hopcopy import remote
from hopcopy.common import checkpoints
from support.launcher import main_with_test_hooks

if fault_path := os.environ.get("RRUN_GATE_ENDPOINT_FAULT"):
    fault = Path(fault_path)
    endpoint_modules = remote.endpoint_modules

    def with_fault(package):
        modules = endpoint_modules(package)
        modules[fault.stem] += "\\n" + fault.read_text()
        return modules

    remote.endpoint_modules = with_fault

if sys.argv[1] == "copy" and os.environ.get("RRUN_GATE_KILL_HOPCOPY") == "1":
    os.setsid()
    checkpoint = checkpoints.checkpoint

    def kill_after_packing(name):
        if name == "ctl.packed_saved":
            os.killpg(os.getpid(), signal.SIGKILL)
        checkpoint(name)

    checkpoints.checkpoint = kill_after_packing

raise SystemExit(main_with_test_hooks(sys.argv[1:]))
"""
    )
    wrapper = tmp_path / "hopcopy"
    wrapper.write_text(
        "#!/bin/sh\n"
        f"export PYTHONPATH={shlex.quote(os.pathsep.join(map(str, (source / 'src', source / 'tests'))))}\n"
        "export PYTHONDONTWRITEBYTECODE=1\n"
        f'exec {shlex.quote(sys.executable)} {shlex.quote(str(launcher))} "$@"\n'
    )
    wrapper.chmod(0o700)
    return wrapper


def write_hopcopy_settings(config_dir, confirm_above):
    (config_dir / "hopcopy/config.toml").write_text(
        f'confirm_above_bytes = {confirm_above}\n\n[alias]\nworkstation = "local"\n'
    )


def configure_hopcopy(config_dir, temp, relay):
    work, remote_home = temp / "hopcopy-work", temp / "site-home"
    work.mkdir(exist_ok=True)
    remote_home.mkdir(exist_ok=True)
    config = config_dir / "hopcopy"
    sites = config / "sites"
    sites.mkdir(parents=True)
    write_hopcopy_settings(config_dir, 20 * GIB)
    account = pwd.getpwuid(os.getuid()).pw_name
    for key in ("workstation", "compute"):
        (sites / f"{key}.toml").write_text(
            f'schema = 1\n\n[site]\nkey = "{key}"\nuser = {json.dumps(account)}\nhostnames = ["*"]\n'
            f"\n[ssh]\npython = {json.dumps(sys.executable)}\n"
            f"\n[work]\nparents = {json.dumps([str(work)])}\n"
            '\n[route]\ndirect = "never"\nfallback = "never"\n'
            f"\n[relay]\nrclone = {json.dumps(relay.binary)}\nconfig = {json.dumps(str(relay.config))}\n"
            f'remote = "standin"\nroot = {json.dumps(os.path.relpath(relay.backing, "/"))}\n'
        )
    transports = config / "transports.json"
    transports.write_text(
        json.dumps({"compute": {"kind": "local-process", "python": sys.executable, "home": str(remote_home)}})
    )
    return transports


def configure_ledger(env, base, hopcopy, *, limit):
    write_site(
        env,
        "test",
        python=sys.executable,
        tables={
            "scheduler": {"driver": "slurm"},
            "storage": {"root": str(base / "root"), "scratch": {"default": str(base / "scratch")}},
            "transfer": {"direct_max_bytes": limit, "site": "compute"},
        },
    )
    write_config(
        env,
        aliases={"test": "local"},
        values={"store": {"home": "local", "path": str(base / "store")}, "transfer": {"command": [str(hopcopy)]}},
    )


@pytest.fixture
def relay_gate(prepared, tool_env, monkeypatch, hopcopy):  # noqa: F811
    _, _, base = prepared
    relay = StandInRelay(base / "relay", "plain")
    relay.config.chmod(0o600)
    config = configure_hopcopy(Path(tool_env["XDG_CONFIG_HOME"]), base, relay)
    monkeypatch.setenv("HOPCOPY_TEST_TRANSPORTS", str(config))
    monkeypatch.delenv("HOPCOPY_TEST", raising=False)
    monkeypatch.delenv("RRUN_GATE_KILL_HOPCOPY", raising=False)
    return relay


def write_job(repo, script):
    (repo / "run.sh").write_text("#!/bin/bash\nset -eu\n" + script)
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "write outputs")


def wait_for_seal(capsys, scheduler, submitted):
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    call(capsys, 0, "reconcile", "--site", "test")


def hopcopy_call(command, *args):
    process = subprocess.run([str(command), *args, "--json"], capture_output=True, text=True, timeout=20)
    assert process.returncode == 0, process.stdout + process.stderr
    return json.loads(process.stdout.splitlines()[-1])["result"]


def rows(base, sql, params=()):
    with sqlite3.connect(base / "store/store.sqlite3") as db:
        return db.execute(sql, params).fetchall()


def forbid_hashing(*args, **kwargs):
    pytest.fail("the ledger must compare the saved receipt to the frozen manifest")


@pytest.mark.timeout(240)
def test_large_relay_snapshot_and_fetch(prepared, relay_gate, hopcopy, tool_env, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, base = prepared
    configure_ledger(tool_env, base, hopcopy, limit=1)
    write_job(repo, 'dd if=/dev/zero of="$DIR_RUN/output/large" bs=1048576 count=2048\n')
    git(repo, "config", "core.bigFileThreshold", "1m")
    (repo / "payload").mkdir()
    for index in range(8):
        with (repo / "payload" / f"part-{index}").open("wb") as stream:
            stream.write(bytes([index]))
            stream.truncate(GIB // 4)
    git(repo, "add", "payload")
    git(repo, "commit", "-qm", "add large snapshot payload")

    place_snapshot = publication.place_snapshot
    snapshot_time = []

    def place_without_rehashing(*args, **kwargs):
        # The source manifest has already been built when the mover starts.
        start = time.monotonic()
        with monkeypatch.context() as patch:
            patch.setattr(manifest, "_read_file", forbid_hashing)
            result = place_snapshot(*args, **kwargs)
        snapshot_time.append(time.monotonic() - start)
        return result

    monkeypatch.setattr(publication, "place_snapshot", place_without_rehashing)
    submitted = call(capsys, 0, "submit", "submit.toml")["result"]
    wait_for_seal(capsys, scheduler, submitted)
    with monkeypatch.context() as patch:
        patch.setattr(manifest, "build_manifest", forbid_hashing)
        patch.setattr(manifest, "_read_file", forbid_hashing)
        start = time.monotonic()
        fetched = call(capsys, 0, "fetch", submitted["run_id"])["result"]
        fetch_time = time.monotonic() - start

    ((snapshot_mover, snapshot_attempt),) = rows(base, "SELECT mover, transfer_attempt_id FROM snapshot_placements")
    ((fetch_mover, fetch_attempt),) = rows(base, "SELECT mover, transfer_attempt_id FROM retrievals")
    assert snapshot_mover == fetch_mover == "transfer"
    assert snapshot_attempt != fetch_attempt
    for attempt in (snapshot_attempt, fetch_attempt):
        shown = hopcopy_call(hopcopy, "show", attempt)
        assert shown["route"] == "relay"
        receipt = hopcopy_call(hopcopy, "receipt", attempt)["receipt"]
        assert receipt["byte_count"] >= 2 * GIB
    assert fetched["mover"] == "transfer" and fetched["bytes"] >= 2 * GIB
    assert (Path(fetched["destination"]) / "output/large").stat().st_size == 2 * GIB
    with capsys.disabled():
        print(f"R5 relay: snapshot placement {snapshot_time[0]:.2f}s, fetch {fetch_time:.2f}s")


@pytest.fixture
def sealed_run(prepared, relay_gate, hopcopy, tool_env, capsys):  # noqa: F811
    repo, scheduler, base = prepared
    write_job(
        repo,
        'mkdir -p "$DIR_RUN/output/nested" "$DIR_RUN/output/empty"\n'
        'printf "verified output" > "$DIR_RUN/output/nested/value"\n'
        'ln -s nested/value "$DIR_RUN/output/link"\n',
    )
    submitted = call(capsys, 0, "submit", "submit.toml")["result"]
    wait_for_seal(capsys, scheduler, submitted)
    configure_ledger(tool_env, base, hopcopy, limit=1)
    return submitted["run_id"]


def attempts(hopcopy):
    listing = hopcopy_call(hopcopy, "ls", "--all")
    assert not listing["unreadable"] and listing["cursor"] is None
    return listing["items"]


def assert_fetched(repo, base, fetched, attempt):
    dest = Path(fetched["destination"])
    assert fetched["mover"] == "transfer"
    assert (dest / "output/nested/value").read_text() == "verified output"
    assert (dest / "output/empty").is_dir()
    assert (dest / "output/link").readlink() == Path("nested/value")
    assert list((repo / "runs").iterdir()) == [dest]
    assert rows(base, "SELECT transfer_attempt_id, kind FROM retrievals") == [(attempt, "complete")]
    card = json.loads((dest / "run-card.json").read_text())
    assert card["transfer_attempt"] == attempt


def interrupt_fetch(capsys, monkeypatch, hopcopy, run):
    with monkeypatch.context() as patch:
        patch.setenv("RRUN_GATE_KILL_HOPCOPY", "1")
        reply = call(capsys, 5, "fetch", run)
    assert reply["error"]["code"] == "transfer_reply_unknown"
    assert "exit -9" in reply["error"]["message"]
    (first,) = attempts(hopcopy)
    assert (first["route"], first["phase"], first["status"]) == ("relay", "packed", "open")
    return first["attempt"]


def test_killed_hopcopy_resumes_on_repeated_fetch(prepared, sealed_run, hopcopy, capsys, monkeypatch):  # noqa: F811
    repo, _, base = prepared
    attempt = interrupt_fetch(capsys, monkeypatch, hopcopy, sealed_run)
    assert list((repo / "runs").iterdir()) == []
    ((request_id, recorded_attempt),) = rows(base, "SELECT transfer_request_id, attempt_id FROM transfer_requests")
    assert recorded_attempt is None
    fetched = call(capsys, 0, "fetch", sealed_run)["result"]
    (resumed,) = attempts(hopcopy)
    assert resumed["attempt"] == attempt and resumed["status"] == "closed"
    assert rows(base, "SELECT transfer_request_id, attempt_id FROM transfer_requests") == [(request_id, attempt)]
    assert_fetched(repo, base, fetched, attempt)


def test_yes_large_is_required_and_forwarded(prepared, relay_gate, hopcopy, tool_env, capsys):  # noqa: F811
    repo, scheduler, base = prepared
    configure_ledger(tool_env, base, hopcopy, limit=1)
    write_hopcopy_settings(Path(tool_env["XDG_CONFIG_HOME"]), 1)
    write_job(repo, 'printf "verified output" > "$DIR_RUN/output/value"\n')

    def assert_confirmation(*args):
        refused = call(capsys, 3, *args)
        assert refused["error"]["code"] == "confirmation_needed"
        assert "--yes-large" in refused["error"]["fix"]

    assert_confirmation("submit", "submit.toml")
    submitted = call(capsys, 0, "submit", "--resume", "@last", "--yes-large")["result"]
    wait_for_seal(capsys, scheduler, submitted)
    assert_confirmation("fetch", submitted["run_id"])
    fetched = call(capsys, 0, "fetch", submitted["run_id"], "--yes-large")["result"]
    assert (Path(fetched["destination"]) / "output/value").read_text() == "verified output"
    assert len(attempts(hopcopy)) == 2


@pytest.mark.parametrize("checkpoint", ["transfer.requested", "transfer.started", "transfer.compared"])
def test_checkpoint_preserves_request_and_verified_copy(prepared, sealed_run, hopcopy, capsys, checkpoint):  # noqa: F811
    repo, _, base = prepared
    stopped = run_launched(
        "rrun",
        ["fetch", sealed_run, "--json"],
        env={"RRUN_TEST": f"checkpoint={checkpoint}"},
        cwd=repo,
    )
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    assert not (repo / "runs" / sealed_run.split("/")[1]).exists()
    ((request_id, final_at),) = rows(base, "SELECT transfer_request_id, final_at FROM transfer_requests")
    assert final_at is None
    before = attempts(hopcopy)
    assert len(before) == (0 if checkpoint == "transfer.requested" else 1)

    fetched = call(capsys, 0, "fetch", sealed_run)["result"]
    (after,) = attempts(hopcopy)
    attempt = after["attempt"]
    if before:
        assert attempt == before[0]["attempt"]
    assert rows(base, "SELECT transfer_request_id, attempt_id FROM transfer_requests") == [(request_id, attempt)]
    assert_fetched(repo, base, fetched, attempt)


def test_takeover_requires_new_request_on_another_workstation(
    prepared,  # noqa: F811
    sealed_run,
    relay_gate,
    hopcopy,
    capsys,
    monkeypatch,
):
    repo, _, base = prepared
    monkeypatch.setattr(machine, "_HOST_ID", "workstation-one")
    first = interrupt_fetch(capsys, monkeypatch, hopcopy, sealed_run)
    original = rows(base, "SELECT transfer_request_id, issuing_client_id FROM transfer_requests")
    ((first_request, first_client),) = original

    second = base / "workstation-two"
    second.mkdir()
    config = configure_hopcopy(second / "config", second, relay_gate)
    ledger_env = {"XDG_CONFIG_HOME": str(second / "config"), "XDG_STATE_HOME": str(second / "state")}
    configure_ledger(ledger_env, base, hopcopy, limit=1)
    with monkeypatch.context() as patch:
        patch.setattr(machine, "_HOST_ID", "workstation-two")
        for key, value in ledger_env.items():
            patch.setenv(key, value)
        patch.setenv("HOPCOPY_TEST_TRANSPORTS", str(config))
        reply = call(capsys, 3, "fetch", sealed_run)
        assert reply["error"]["code"] == "transfer_elsewhere"
        message = reply["error"]["message"]
        assert all(value in message for value in ("workstation-one", first_client, first_request))
        assert not attempts(hopcopy)
        assert rows(base, "SELECT transfer_request_id, issuing_client_id FROM transfer_requests") == original
        assert list((repo / "runs").iterdir()) == []

        fetched = call(capsys, 0, "fetch", sealed_run, "--takeover", "first workstation unavailable")["result"]
        (takeover,) = attempts(hopcopy)
        latest = takeover["attempt"]
        assert latest != first and takeover["status"] == "closed"

    (old_attempt,) = attempts(hopcopy)
    assert old_attempt["attempt"] == first and old_attempt["status"] == "open"
    ((second_request, final_at),) = rows(
        base, "SELECT transfer_request_id, final_at FROM transfer_requests WHERE attempt_id=?", (latest,)
    )
    assert second_request != first_request and final_at is not None
    assert rows(base, "SELECT superseded_by FROM transfer_requests WHERE superseded_by IS NOT NULL") == [
        (second_request,)
    ]
    assert_fetched(repo, base, fetched, latest)


def test_recorded_envelopes_match_fixtures(hopcopy, tmp_path):
    recorder = Path(__file__).resolve().parents[1] / "standins/hopcopy/record.py"
    command = [sys.executable, str(recorder), "--hopcopy", str(hopcopy), "--compare"]
    for name in ("source", "destination", "state", "config", "output"):
        command.extend([f"--{name}-dir", str(tmp_path / name)])
    compared = subprocess.run(command, capture_output=True, text=True, timeout=90)
    assert compared.returncode == 0, compared.stdout + compared.stderr
