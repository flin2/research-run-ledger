# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Pins, the run record beside a run and the run it replaces."""

import json
from pathlib import Path
import shlex
import shutil
import socket
import sqlite3
import stat
import sys

from rrun.cli import main
from rrun.client import Client, InProcessTransport
from rrun.endpoint import manifest
from submit.test_integration import git, invoke, prepared, stored_record  # noqa: F401
from support.launcher import run_launched


def test_payload_reads_its_run_record(prepared, capsys):  # noqa: F811
    repo, scheduler, tmp_path = prepared
    lib = tmp_path / "lib"
    lib.mkdir()
    git(lib, "init", "-q")
    git(lib, "config", "user.email", "example@example.invalid")
    git(lib, "config", "user.name", "Example")
    (lib / "code.py").write_text("ANSWER = 1\n")
    git(lib, "add", ".")
    git(lib, "commit", "-qm", "library")
    (repo / "run.sh").write_text(
        "#!/bin/bash\nset -eu\n"
        f'{shlex.quote(sys.executable)} - "$DIR_RUN/run.json" > "$DIR_RUN/output/seen" <<\'END\'\n'
        "import json, sys\n"
        "record = json.load(open(sys.argv[1]))\n"
        'entry = next(item for item in record["repositories"] if item["role"] == "entry")\n'
        'print(entry["commit"], record["spec"]["args"][0], record["pins"]["input"][0]["identity"])\n'
        "END\n"
    )
    (repo / "submit.toml").write_text(
        'kind="validation"\nentrypoint="run.sh"\nargs=["--year=2026"]\nwith=["../lib"]\n'
        '[[pins.input]]\nname="loan_frame"\nidentity="CL_20210728-1166ed10"\n'
    )
    git(repo, "add", "run.sh", "submit.toml")
    git(repo, "commit", "-qm", "read the run record")
    code, reply = invoke(capsys, "submit.toml")
    assert code == 0, reply
    result = reply["result"]
    scheduler.wait("slurm", result["jobs"][0]["id"], "COMPLETED")
    run_dir = Path(result["run_directory"])
    commit = git(repo, "rev-parse", "HEAD")
    assert (run_dir / "output/seen").read_text() == commit + " --year=2026 CL_20210728-1166ed10\n"

    record_file = run_dir / "run.json"
    assert stat.S_IMODE(record_file.stat().st_mode) == 0o444
    assert record_file.read_bytes() == stored_record(tmp_path, result["run_id"])
    record = json.loads(record_file.read_text())
    assert set(record) == set(
        "schema run_id project label kind site account registered_at repositories snapshot replaces pins spec".split()
    )
    assert record["label"] is None and record["replaces"] is None
    assert [(item["role"], item["key"], item["path"]) for item in record["repositories"]] == [
        ("with", "lib", "lib"),
        ("entry", "proj", "proj"),
    ]
    assert record["repositories"][0]["commit"] == git(lib, "rev-parse", "HEAD")
    launch = json.loads((run_dir / "launch.json").read_text())
    assert str(Path(record["snapshot"]["directory"]) / "proj") == launch["dir_snapshot"]
    seal = json.loads((run_dir / "state/seal.1.json").read_text())
    sealed = manifest.decode_manifest((run_dir / "state" / seal["manifest_file"]).read_bytes())
    assert "run.json" not in {entry["path"] for entry in sealed}


def test_replaces_is_resolved_or_refused_before_registration(prepared, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, tmp_path = prepared
    store = tmp_path / "store" / "store.sqlite3"

    def runs():
        with sqlite3.connect(store) as db:
            return [row[0] for row in db.execute("SELECT run_id FROM runs ORDER BY rowid")]

    code, reply = invoke(capsys, "submit.toml", "--label", "first")
    assert code == 0, reply
    first = reply["result"]["run_id"]
    other = tmp_path / "other"
    shutil.copytree(repo, other)
    (other / "rrun-project.toml").write_text(
        'schema=1\n[project]\nkey="other"\nid="' + "b" * 32 + '"\n[defaults]\nsite="test"\n'
    )
    git(other, "commit", "-qam", "another project")
    client = Client(tmp_path / "client", InProcessTransport(tmp_path / "store"), {"kind": "person", "user": "alice"})
    assert client.write("project.register", {"project_id": "b" * 32, "key": "other"})["ok"]
    monkeypatch.chdir(other)
    code, reply = invoke(capsys, "submit.toml", "--label", "theirs")
    assert code == 0, reply
    theirs = reply["result"]["run_id"]

    monkeypatch.chdir(repo)
    for handle in ("nothing", theirs, "theirs", "other/@last"):
        code, reply = invoke(capsys, "submit.toml", "--replaces", handle)
        assert (code, reply["error"]["code"]) == (2, "run_not_found"), (handle, reply)
    assert runs() == [first, theirs]
    # The other project's run is newer, but @last means this project's.
    for handle in ("@last", "./@last", "first", "proj/first", first):
        code, reply = invoke(capsys, "submit.toml", "--replaces", handle, "--dry-run")
        assert code == 0, reply
        assert reply["result"]["spec"]["replaces"] == first
        assert json.loads(reply["result"]["spec_text"])["replaces"] == first
    assert runs() == [first, theirs]


def test_replaced_run_is_marked_and_the_card_keeps_the_pins(prepared, capsys, monkeypatch):  # noqa: F811
    repo, scheduler, tmp_path = prepared
    monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())

    def submit(*args):
        code, reply = invoke(capsys, "submit.toml", *args)
        assert code == 0, reply
        assert main(["wait", reply["result"]["run_id"], "--deadline", "30s", "--poll", "0.1", "--json"]) == 0
        capsys.readouterr()
        return reply["result"]["run_id"]

    def result(*args):
        assert main([*args, "--json"]) == 0
        return json.loads(capsys.readouterr().out)["result"]

    def text(*args):
        assert main([*args]) == 0
        return capsys.readouterr().out

    pins = {"environment": {"name": "project-env"}, "input": [{"name": "loan_frame", "identity": "v2"}]}
    pins_file = tmp_path / "pins.json"
    pins_file.write_text(json.dumps(pins))
    old = submit("--label", "baseline")
    new = submit("--replaces", "./baseline", "--pins", str(pins_file))

    shown = result("show", old)
    assert (shown["pins"], shown["replaces"], shown["replaced_by"]) == ({}, None, [new])
    shown = result("show", new)
    assert (shown["pins"], shown["replaces"], shown["replaced_by"]) == (pins, old, [])
    assert "  Replaced by: " + new in text("show", old)
    newer = text("show", new)
    assert "  Replaces:  " + old in newer and "identity: v2" in newer
    assert {row["run_id"]: row["replaced_by"] for row in result("ls")["items"]} == {old: [new], new: []}
    listed = text("ls")
    assert listed.count("replaced: yes") == 1 and "replaced_by" not in listed
    assert "replaced: yes" in next(block for block in listed.split("  -\n") if "run_id: " + old in block)

    elsewhere = {"RRUN_TEST_HOST_ID": "second-workstation", "XDG_STATE_HOME": str(tmp_path / "second-state")}
    cards = {}
    for run in (old, new):
        fetched = run_launched("rrun", ["fetch", run, "--json"], env=elsewhere, cwd=repo)
        assert fetched.returncode == 0, fetched.stdout + fetched.stderr
        cards[run] = json.loads(fetched.stdout)["result"]["card_path"]
    assert result("clean", new)["runs"][0]["cleaned"]
    card = result("show", "--card", cards[new])
    assert (card["pins"], card["replaces"], card["replaced_by"]) == (pins, old, [])
    card = result("show", "--card", cards[old])
    assert (card["pins"], card["replaces"], card["replaced_by"]) == ({}, None, [new])
