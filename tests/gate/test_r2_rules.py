# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Rules carried over, with additional package-level evidence.

- 01: test_rule_01_unknown_is_not_failed.
- 02: test_rule_02_incomplete_frame_is_rejected; endpoint/test_session.py::test_incomplete_touch_frame_is_not_applied.
- 03: test_rule_03_older_observation_is_ignored.
- 04: test_rule_04_restart_and_terminal_evidence.
- 05: test_rule_05_slurm_broad_queries.
- 06: test_rule_06_torque_complete_xml_query.
- 07: test_rule_07_exact_replay.
- 08: test_rule_08_verify_before_publish_and_reuse; mover/test_stage.py::test_tombstone_resume.
- 09: test_rule_09_scratch_needs_positive_evidence; reconcile/test_scratch.py.
- 10: test_rule_10_expectation_globs; seal/test_seal.py; reconcile/test_supply.py.
- 11: test_rule_11_snapshot_is_read_only; submit/test_integration.py; launcher/test_launcher.py.
- 12: test_rule_12_recorded_choices_survive_replay; client/test_replay.py.
"""

from datetime import datetime, timezone
import io
import json
from pathlib import Path
import re
import sys
import time
import tomllib
import uuid

import pytest

from endpoint.driver import FRAMING
from drivers.test_observe import open_session
from mover.test_stage import Context, arguments, copy_stage
from reconcile.test_scratch import commands, setup_scratch
from seal.test_seal import tree
from store.test_protocol import make_request, register_args
from submit.test_submission_store import COMMIT, DIGEST, PROJECT, RUN, registration
from client.test_replay import _backup
from rrun.client import Client, InProcessTransport, replay
from rrun.drivers.slurm import SlurmDriver
from rrun.drivers.torque import TorqueDriver
from rrun.endpoint import layout, manifest, reconcile, seal, stage
from rrun.endpoint.server import OpError
from rrun.model.evidence import JobEvidence, accounting_matches_attempt, merge
from rrun.model.outcome import classify, match_pattern
from rrun.store import Store
from rrun.store.schema import format_time
from rrun.store.maintenance import install_database


def test_rule_01_unknown_is_not_failed():
    assert classify("slurm", JobEvidence()).outcome == "unknown"
    assert classify("torque", JobEvidence(scheduler_state="C")).outcome == "unknown"


def test_rule_02_incomplete_frame_is_rejected():
    boundary = "0" * 32
    data = (boundary + " reply 2\n{}\n" + "f" * 32 + " end\n").encode()
    with pytest.raises(FRAMING.FrameError):
        FRAMING.FrameReader(io.BytesIO(data), boundary).read()


def test_rule_03_older_observation_is_ignored():
    newer = JobEvidence(
        scheduler_state="RUNNING", restart=1, observed_at=datetime(2026, 12, 5, 12, tzinfo=timezone.utc)
    )
    older = JobEvidence(
        scheduler_state="PENDING", restart=1, observed_at=datetime(2026, 12, 5, 11, tzinfo=timezone.utc)
    )
    assert merge("slurm", newer, older).evidence is newer


def test_rule_04_restart_and_terminal_evidence():
    start = datetime(2026, 12, 5, tzinfo=timezone.utc)
    terminal = JobEvidence(scheduler_state="COMPLETED", exit_status=0, restart=2, started_at=start)
    assert merge("slurm", terminal, JobEvidence(restart=1)).evidence is terminal
    assert merge("slurm", terminal, JobEvidence(restart=2)).evidence is terminal
    assert not accounting_matches_attempt({"end": datetime(2026, 12, 4, tzinfo=timezone.utc)}, terminal)


def query_args(tmp_path, driver):
    path = tmp_path / "args"
    executable = tmp_path / "command"
    executable.write_text(
        f"#!{sys.executable}\nimport json, sys\n"
        f"with open({str(path)!r}, 'a') as f: f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "print('<Data/>' if '-x' in sys.argv else '')\n"
    )
    executable.chmod(0o700)
    names = (
        {"squeue": str(executable), "sacct": str(executable)} if driver == SlurmDriver else {"qstat": str(executable)}
    )
    with open_session(tmp_path) as session:
        result = driver("site", commands=names).observe(session, user="alice", since=1767225600, receipts=[])
    assert result.complete
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_rule_05_slurm_broad_queries(tmp_path):
    queue, accounting = query_args(tmp_path, SlurmDriver)
    assert queue == ["-h", "-r", "-u", "alice", "-o", "%i|%T|%r"]
    assert "--duplicates" in accounting and "-j" not in accounting
    assert accounting[accounting.index("-S") + 1] == time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(1767225600))


def test_rule_06_torque_complete_xml_query(tmp_path):
    assert query_args(tmp_path, TorqueDriver) == [["-x", "-t"]]


def test_rule_07_exact_replay(tmp_path):
    with Store(tmp_path / "store") as store:
        request = make_request("project.register", register_args())
        first = store.serve(request)
        assert first["ok"] and store.serve(request) == first
        event = store.connection.execute("SELECT event_id FROM events").fetchone()[0]
        assert event == str(uuid.uuid5(uuid.UUID(request["request_id"]), "event-1"))
        assert store.connection.execute("SELECT count(*) FROM events").fetchone()[0] == 1
        missing = make_request("run.takeover", {"run_id": "alpha/20261205T1200Z-abcdef", "reason": "resume"})
        assert store.serve(missing)["error"]["code"] == "dependency_missing"
        assert (
            store.connection.execute(
                "SELECT count(*) FROM requests WHERE request_id = ?", (missing["request_id"],)
            ).fetchone()[0]
            == 0
        )


def test_rule_08_verify_before_publish_and_reuse(tmp_path):
    source, args = arguments(tmp_path)
    prepared = copy_stage(source, args)
    Path(prepared["path"], "f").write_text("bad")
    with pytest.raises(OpError):
        stage.stage_publish(args, Context())
    final = Path(layout.snapshot_path(args["root"], args["project"], args["snapshot"]))
    assert not final.exists()
    Path(prepared["path"], "f").write_text("payload")
    stage.stage_publish(args, Context())
    (final / "f").chmod(0o600)
    (final / "f").write_text("bad")
    with pytest.raises(OpError) as error:
        stage.stage_prepare(args, Context())
    assert error.value.code == "snapshot_damaged"


def test_rule_09_scratch_needs_positive_evidence(tmp_path, monkeypatch):
    args, target, _ = setup_scratch(tmp_path)
    for fake in (commands(accounting=False), commands(node="DOWN"), commands(track=False)):
        monkeypatch.setattr(reconcile, "_command", fake)
        assert reconcile.recover_shared(args, None)["state"] == "pending"
        assert target.is_dir()


def test_rule_10_expectation_globs(tmp_path, monkeypatch):
    assert match_pattern("output/*.csv", "output/a.csv")
    assert not match_pattern("output/*.csv", "output/sub/a.csv")
    assert match_pattern("output/**/*.csv", "output/sub/a.csv")
    root = tmp_path / "first"
    root.mkdir()
    tree(root, ["output/**/*.csv"])
    receipt = seal.seal(root)
    entries = manifest.decode_manifest((root / "state" / receipt["manifest_file"]).read_bytes())
    assert all(entry["path"].split("/", 1)[0] in ("output", "logs") for entry in entries)
    changed = tmp_path / "changed"
    changed.mkdir()
    tree(changed, [])
    original = seal._entries

    def add_file(path):
        result = original(path)
        (path / "output" / "late").write_text("late")
        return result

    monkeypatch.setattr(seal, "_entries", add_file)
    with pytest.raises(seal.SealError) as error:
        seal.seal(changed)
    assert error.value.code == "seal_tree_changed"
    assert not list((changed / "state").glob("seal.*.json"))


def test_rule_11_snapshot_is_read_only(tmp_path):
    source, args = arguments(tmp_path)
    copy_stage(source, args)
    final = Path(stage.stage_publish(args, Context())["path"])
    assert manifest.build_manifest(final) == args["manifest"]
    assert final.stat().st_mode & 0o222 == 0
    assert (final / "f").stat().st_mode & 0o222 == 0


def test_rule_12_recorded_choices_survive_replay(tmp_path):
    store_path = tmp_path / "store"
    client = Client(tmp_path / "state", InProcessTransport(store_path), {"kind": "person", "user": "alice"})
    assert client.write("project.register", {"project_id": PROJECT, "key": "alpha"})["ok"]
    source = tmp_path / "backup.sqlite3"
    with Store(store_path) as store:
        store.connection.execute("INSERT INTO manifests VALUES (?, 1, 5, 4, ?)", (DIGEST, format_time()))
        store.connection.execute("INSERT INTO manifest_roles VALUES (?, 'snapshot')", (DIGEST,))
        _backup(store.connection, source)
    site = tmp_path / "site.toml"
    site.write_text('hostnames = ["cluster*"]\n')
    selected = registration()
    selected["hostnames"] = tomllib.loads(site.read_text())["hostnames"]
    assert client.write("run.register", selected)["ok"]
    site.write_text('hostnames = ["changed*"]\n')
    install_database(store_path, source)
    replay(client)
    choices = client.query("run.submission", {"handle": RUN, "project_id": None})["result"]["submission"]
    assert choices["snapshot"]["manifest_digest"] == DIGEST
    assert choices["repositories"] == [{"layout_path": "alpha", "commit_id": COMMIT}]
    assert choices["hostnames"] == ["cluster*"]
    assert choices["expectations"] == ["output/*.csv"]


def test_every_rule_has_named_test():
    numbers = {int(match.group(1)) for name in globals() if (match := re.match(r"test_rule_(\d\d)_", name))}
    assert numbers == set(range(1, 13))
