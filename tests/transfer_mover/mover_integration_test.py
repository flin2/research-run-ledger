# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise transfer publication through the CLI and the local HopCopy stand-in."""

import json
from pathlib import Path
import shutil
import sys

import pytest

from rrun.cli import main
from rrun.store import Store
from submit.test_integration import git, prepared  # noqa: F401
from support.launcher import run_launched
from support.sites import write_config


def invoke(capsys, *args):
    status = main([*args, "--json"])
    return status, json.loads(capsys.readouterr().out)


@pytest.fixture
def transfer_config(prepared, tool_env, monkeypatch):  # noqa: F811
    repo, scheduler, tmp_path = prepared
    state = tmp_path / "hopcopy"
    command = Path(__file__).resolve().parents[1] / "standins" / "hopcopy" / "hopcopy"
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={"store": {"home": "local", "path": str(tmp_path / "store")}, "transfer": {"command": [str(command)]}},
    )
    monkeypatch.setenv("RRUN_HOPCOPY_MODE", "local")
    monkeypatch.setenv("RRUN_HOPCOPY_STATE_DIR", str(state))
    site_file = Path(tool_env["XDG_CONFIG_HOME"]) / "rrun/sites/test.toml"
    return repo, scheduler, tmp_path, state, site_file


@pytest.fixture
def sealed(transfer_config, capsys):
    repo, scheduler, tmp_path, state, site_file = transfer_config
    (repo / "run.sh").write_text(
        '#!/bin/bash\nprintf alpha > "$DIR_RUN/output/a"\nhead -c 4096 /dev/zero > "$DIR_RUN/output/b"\n'
    )
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "write outputs")
    status, reply = invoke(capsys, "submit", "submit.toml")
    assert status == 0, reply
    submitted = reply["result"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    assert invoke(capsys, "reconcile", "--site", "test")[0] == 0
    return repo, tmp_path, state, site_file, submitted["run_id"]


def transfer_limit(site_file, n):
    site_file.write_text(site_file.read_text() + f"\n[transfer]\ndirect_max_bytes = {n}\n")


def test_fetch_via_transfer(sealed, capsys):
    _, tmp_path, state, site_file, run = sealed
    transfer_limit(site_file, 10)
    status, reply = invoke(capsys, "fetch", run)
    assert status == 0, reply
    result = reply["result"]
    assert result["mover"] == "transfer"
    assert result["bytes"] >= 4096
    dest = Path(result["destination"])
    assert (dest / "output/a").read_bytes() == b"alpha"
    assert (dest / "output/b").stat().st_size == 4096
    (attempt_file,) = state.glob("*.json")
    with Store(tmp_path / "store") as store:
        row = store.connection.execute("SELECT * FROM retrievals").fetchone()
        receipt = json.loads(row["transfer_receipt_json"])
        assert row["transfer_attempt_id"] == attempt_file.stem == receipt["attempt"]
        assert row["mover"] == "transfer"
        assert "files" not in receipt
    assert json.loads((dest / "run-card.json").read_text())["transfer_receipt"] == receipt["manifest_sha256"]


def test_fetch_new_copy_to_same_path_records_new_attempt(sealed, capsys):
    _, tmp_path, _, site_file, run = sealed
    transfer_limit(site_file, 1)
    status, reply = invoke(capsys, "fetch", run)
    assert status == 0, reply
    dest = Path(reply["result"]["destination"])
    first = json.loads((dest / "run-card.json").read_text())["transfer_attempt"]
    shutil.rmtree(dest)
    assert invoke(capsys, "fetch", run)[0] == 0
    latest = json.loads((dest / "run-card.json").read_text())["transfer_attempt"]
    assert first != latest
    with Store(tmp_path / "store") as store:
        rows = store.connection.execute("SELECT transfer_attempt_id FROM retrievals ORDER BY retrieval_id").fetchall()
        assert [row[0] for row in rows] == [first, latest]


def test_tampered_fetch_leaves_final_path_absent(sealed, capsys, monkeypatch):
    repo, tmp_path, _, site_file, run = sealed
    transfer_limit(site_file, 1)
    monkeypatch.setenv("RRUN_HOPCOPY_TAMPER_RECEIPT", "1")
    status, reply = invoke(capsys, "fetch", run, "--only", "output/a")
    assert status == 1, reply
    assert reply["error"]["code"] == "transfer_verification_failed"
    assert "output/a" in reply["error"]["message"]
    assert list((repo / "runs").iterdir()) == []
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT retrieval_state FROM runs").fetchone()[0] == "none"
        kind, attempt = store.connection.execute("SELECT kind, transfer_attempt_id FROM retrievals").fetchone()
        assert kind == "failed"
        assert attempt
        assert store.connection.execute("SELECT path FROM retrieval_problems").fetchone()[0] == "output/a"


@pytest.mark.parametrize("limit, mover", [(1, "transfer"), (5, "builtin")])
def test_only_selects_and_counts_once(sealed, capsys, limit, mover):
    _, _, state, site_file, run = sealed
    transfer_limit(site_file, limit)
    status, reply = invoke(capsys, "fetch", run, "--only", "output/a")
    assert status == 6, reply
    result = reply["result"]
    assert (result["mover"], result["bytes"], result["files"]) == (mover, 5, 1)
    assert list((Path(result["destination"]) / "output").iterdir()) == [Path(result["destination"]) / "output/a"]
    if mover == "transfer":
        (attempt_file,) = state.glob("*.json")
        assert json.loads(attempt_file.read_text())["paths"] == [".", "output", "output/a"]
    else:
        assert not list(state.glob("*.json"))


@pytest.mark.parametrize("checkpoint", ["transfer.compared", "fetch.renamed"])
def test_fetch_checkpoints_publish_and_record_once(sealed, capsys, monkeypatch, checkpoint):
    repo, tmp_path, state, site_file, run = sealed
    transfer_limit(site_file, 1)
    stopped = run_launched(
        "rrun",
        ["fetch", run, "--json"],
        env={"RRUN_TEST": f"checkpoint={checkpoint}"},
        cwd=repo,
    )
    assert stopped.returncode == 86, (stopped.stdout, stopped.stderr)
    assert (repo / "runs" / run.split("/")[1]).exists() == (checkpoint == "fetch.renamed")
    (attempt_file,) = state.glob("*.json")

    from rrun.mover import publication, transfer

    compared = []
    original = publication.compare_receipt

    def compare_again(*args, **kwargs):
        compared.append(kwargs["selection"])
        return original(*args, **kwargs)

    monkeypatch.setattr(publication, "compare_receipt", compare_again)
    if checkpoint == "fetch.renamed":

        def fail(*args, **kwargs):
            pytest.fail("verified retrieval reuse must not invoke HopCopy")

        monkeypatch.setattr(transfer, "_invoke", fail)
    status, reply = invoke(capsys, "fetch", run)
    assert status == 0, reply
    assert len(compared) == (checkpoint == "transfer.compared")
    assert list(state.glob("*.json")) == [attempt_file]
    status, reply = invoke(capsys, "fetch", run)
    assert status == 0, reply
    assert reply["result"]["files"] == "reused"
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT count(*) FROM retrievals").fetchone()[0] == 1
        assert store.connection.execute("SELECT outcome FROM transfer_requests").fetchone()[0] == "published"


def test_removed_fetch_after_rename_can_copy_again(sealed, capsys):
    repo, tmp_path, state, site_file, run = sealed
    transfer_limit(site_file, 1)
    stopped = run_launched("rrun", ["fetch", run, "--json"], env={"RRUN_TEST": "checkpoint=fetch.renamed"}, cwd=repo)
    assert stopped.returncode == 86, stopped.stdout + stopped.stderr
    (original,) = state.glob("*.json")
    (dest,) = (repo / "runs").iterdir()
    shutil.rmtree(dest)

    status, reply = invoke(capsys, "fetch", run)
    assert status == 5 and reply["error"]["code"] == "transfer_reply_unknown", reply
    assert list(state.glob("*.json")) == [original]
    assert not dest.exists()
    status, reply = invoke(capsys, "fetch", run)
    assert status == 0, reply
    assert (dest / "output/a").read_bytes() == b"alpha"
    (latest,) = [path for path in state.glob("*.json") if path != original]
    with Store(tmp_path / "store") as store:
        requests = store.connection.execute(
            "SELECT transfer_request_id, attempt_id, outcome, final_at FROM transfer_requests ORDER BY rowid"
        ).fetchall()
        first, second = requests
        assert first["transfer_request_id"] != second["transfer_request_id"]
        assert (first["attempt_id"], first["outcome"]) == (original.stem, "transfer_reply_unknown")
        assert (second["attempt_id"], second["outcome"]) == (latest.stem, "published")
        assert first["final_at"] and second["final_at"]


def test_submit_via_transfer(transfer_config, capsys):
    _, _, tmp_path, state, site_file = transfer_config
    transfer_limit(site_file, 1)
    status, reply = invoke(capsys, "submit", "submit.toml")
    assert status == 0, reply
    (attempt_file,) = state.glob("*.json")
    receipt = json.loads(attempt_file.read_text())["result"]["receipt"]
    destination = Path(receipt["destination"]["path"])
    assert (destination / "proj/run.sh").is_file()
    assert destination.stat().st_mode & 0o222 == 0
    assert receipt["read_only"] is True
    with Store(tmp_path / "store") as store:
        row = store.connection.execute("SELECT mover, transfer_attempt_id, state FROM snapshot_placements").fetchone()
        assert tuple(row) == ("transfer", attempt_file.stem, "present")


@pytest.mark.parametrize(
    "variable, value, message",
    [
        ("RRUN_HOPCOPY_TAMPER_RECEIPT", "1", "proj/rrun-project.toml"),
        ("RRUN_HOPCOPY_ACCOUNT", "other-account", "site identity mismatch"),
    ],
)
def test_submit_rejected_receipt_removes_snapshot(transfer_config, capsys, monkeypatch, variable, value, message):
    _, scheduler, tmp_path, state, site_file = transfer_config
    transfer_limit(site_file, 1)
    monkeypatch.setenv(variable, value)
    status, reply = invoke(capsys, "submit", "submit.toml")
    assert status == 1, reply
    assert reply["error"]["code"] == "transfer_verification_failed"
    assert message in reply["error"]["message"]
    (attempt,) = state.glob("*.json")
    destination = Path(json.loads(attempt.read_text())["result"]["destination"]["path"])
    assert not destination.exists()
    assert list(destination.parent.iterdir()) == []
    assert scheduler.rows("slurm") == []
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT snapshot_mover FROM runs").fetchone()[0] is None
        assert store.connection.execute("SELECT count(*) FROM snapshot_placements").fetchone()[0] == 0


def test_rejected_receipt_for_existing_snapshot_preserves_first_placement(transfer_config, capsys, monkeypatch):
    _, scheduler, tmp_path, state, site_file = transfer_config
    transfer_limit(site_file, 1)
    status, submitted = invoke(capsys, "submit", "submit.toml")
    assert status == 0, submitted
    (first_attempt,) = state.glob("*.json")
    first = json.loads(first_attempt.read_text())["result"]
    destination = Path(first["destination"]["path"])
    with Store(tmp_path / "store") as store:
        before = store.connection.execute("SELECT * FROM snapshot_placements").fetchall()

    monkeypatch.setenv("RRUN_HOPCOPY_TAMPER_RECEIPT", "1")
    status, rejected = invoke(capsys, "submit", "submit.toml")
    assert status == 1, rejected
    assert rejected["error"]["code"] == "transfer_verification_failed"
    (reused,) = [path for path in state.glob("*.json") if path != first_attempt]
    assert json.loads(reused.read_text())["result"]["outcome"] == "already_present"
    assert (destination / "proj/run.sh").read_text() == "#!/bin/bash\nexit 0\n"
    assert len(scheduler.rows("slurm")) == 1
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT * FROM snapshot_placements").fetchall() == before
        assert (
            store.connection.execute("SELECT transfer_attempt_id FROM snapshot_placements").fetchone()[0]
            == first_attempt.stem
        )
        assert (
            store.connection.execute(
                "SELECT outcome FROM transfer_requests WHERE attempt_id=?", (reused.stem,)
            ).fetchone()[0]
            == "transfer_verification_failed"
        )


@pytest.mark.parametrize("stop", ["interrupt", "transfer.compared"])
def test_resume_submit_uses_same_transfer(transfer_config, capsys, monkeypatch, stop):
    repo, scheduler, tmp_path, state, site_file = transfer_config
    transfer_limit(site_file, 1)
    if stop == "interrupt":
        monkeypatch.setenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "2")
        status, reply = invoke(capsys, "submit", "submit.toml")
        assert status == 130, reply
        monkeypatch.delenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES")
    else:
        stopped = run_launched(
            "rrun",
            ["submit", "submit.toml", "--json"],
            env={"RRUN_TEST": "checkpoint=transfer.compared"},
            cwd=repo,
        )
        assert stopped.returncode == 86, (stopped.stdout, stopped.stderr)
    (attempt_file,) = state.glob("*.json")
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT snapshot_mover FROM runs").fetchone()[0] is None
        request = store.connection.execute("SELECT transfer_request_id, final_at FROM transfer_requests").fetchone()
        assert request["final_at"] is None
    status, reply = invoke(capsys, "submit", "--resume", "@last")
    assert status == 0, reply
    assert list(state.glob("*.json")) == [attempt_file]
    assert len(scheduler.rows("slurm")) == 1
    with Store(tmp_path / "store") as store:
        (row,) = store.connection.execute("SELECT * FROM transfer_requests").fetchall()
        assert row["transfer_request_id"] == request["transfer_request_id"]
        assert row["attempt_id"] == attempt_file.stem
        assert row["final_at"] is not None


@pytest.mark.parametrize("exit_code", [5, 6, 130])
def test_fetch_outcomes(sealed, capsys, monkeypatch, exit_code):
    repo, tmp_path, state, site_file, run = sealed
    transfer_limit(site_file, 1)
    if exit_code == 130:
        hook, value = "RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "2"
    else:
        hook, value = "RRUN_HOPCOPY_POST_PUBLISH_EXIT", str(exit_code)
    monkeypatch.setenv(hook, value)
    status, reply = invoke(capsys, "fetch", run)
    assert status == exit_code, reply
    (attempt_file,) = state.glob("*.json")
    if exit_code != 130:
        assert reply["error"]["fix"] == f"hopcopy {'cleanup' if exit_code == 6 else 'resume'} {attempt_file.stem}"
    if exit_code == 6:
        assert reply["error"]["code"] == "cleanup_pending"
        assert (Path(reply["result"]["destination"]) / "output").is_dir()
    else:
        assert not (repo / "runs" / run.split("/")[1]).exists()
        monkeypatch.delenv(hook)
        assert invoke(capsys, "fetch", run)[0] == 0
    assert list(state.glob("*.json")) == [attempt_file]
    with Store(tmp_path / "store") as store:
        assert store.connection.execute("SELECT kind FROM retrievals").fetchone()[0] == "complete"
        assert store.connection.execute("SELECT final_at FROM transfer_requests").fetchone()[0] is not None


@pytest.mark.parametrize("exit_code", [5, 6])
def test_submit_outcomes(transfer_config, capsys, monkeypatch, exit_code):
    _, scheduler, tmp_path, state, site_file = transfer_config
    transfer_limit(site_file, 1)
    monkeypatch.setenv("RRUN_HOPCOPY_POST_PUBLISH_EXIT", str(exit_code))
    status, reply = invoke(capsys, "submit", "submit.toml")
    assert status == exit_code, reply
    (attempt_file,) = state.glob("*.json")
    assert reply["error"]["fix"] == f"hopcopy {'cleanup' if exit_code == 6 else 'resume'} {attempt_file.stem}"
    if exit_code == 6:
        assert reply["error"]["code"] == "cleanup_pending"
        assert reply["result"]["jobs"]
    else:
        assert reply["error"]["code"] == "publication_uncertain"
        assert not scheduler.rows("slurm")
        with Store(tmp_path / "store") as store:
            assert store.connection.execute("SELECT snapshot_mover FROM runs").fetchone()[0] is None
            assert store.connection.execute("SELECT final_at FROM transfer_requests").fetchone()[0] is None
        monkeypatch.delenv("RRUN_HOPCOPY_POST_PUBLISH_EXIT")
        assert invoke(capsys, "submit", "--resume", "@last")[0] == 0
    assert list(state.glob("*.json")) == [attempt_file]
    assert len(scheduler.rows("slurm")) == 1


def test_show_card_and_fetch_without_hashing(transfer_config, capsys, monkeypatch):
    repo, scheduler, _, state, site_file = transfer_config
    (repo / "run.sh").write_text('#!/bin/bash\nprintf alpha > "$DIR_RUN/output/a"\n')
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "write output")
    transfer_limit(site_file, 1)
    status, reply = invoke(capsys, "submit", "submit.toml")
    assert status == 0, reply
    submitted = reply["result"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    assert invoke(capsys, "reconcile", "--site", "test")[0] == 0
    (snapshot_attempt,) = [path.stem for path in state.glob("*.json")]
    from rrun.endpoint import manifest

    def fail(*args, **kwargs):
        raise AssertionError("the ledger must use the transfer receipt")

    monkeypatch.setattr(manifest, "build_manifest", fail)
    monkeypatch.setattr(manifest, "_read_file", fail)
    run = submitted["run_id"]
    status, reply = invoke(capsys, "fetch", run)
    assert status == 0, reply
    card_path = reply["result"]["card_path"]
    retrieval_attempt = next(p.stem for p in state.glob("*.json") if p.stem != snapshot_attempt)
    receipt = json.loads((state / f"{retrieval_attempt}.json").read_text())["result"]["receipt"]
    status, reply = invoke(capsys, "show", run)
    assert status == 0, reply
    assert reply["result"]["mover"] == {"snapshot": "transfer", "retrieval": "transfer"}
    assert reply["result"]["transfer_attempt_ids"] == {
        "snapshot": snapshot_attempt,
        "retrieval": retrieval_attempt,
        "all": sorted([snapshot_attempt, retrieval_attempt]),
    }
    status, reply = invoke(capsys, "show", "--card", card_path)
    assert status == 0, reply
    card = reply["result"]
    assert card["snapshot_transfer_attempt"] == snapshot_attempt
    assert card["transfer_attempt"] == retrieval_attempt
    assert card["transfer_receipt"] == receipt["manifest_sha256"]


def test_yes_large_for_snapshot_and_retrieval(transfer_config, tool_env, capsys):
    repo, scheduler, tmp_path, _, site_file = transfer_config
    (repo / "run.sh").write_text('#!/bin/bash\nprintf alpha > "$DIR_RUN/output/a"\n')
    git(repo, "add", "run.sh")
    git(repo, "commit", "-qm", "write output")
    transfer_limit(site_file, 1)
    tests = Path(__file__).resolve().parents[1]
    standin = tests / "standins/hopcopy/hopcopy"
    fixture = tests / "fixtures/hopcopy/copy_confirmation_needed.json"
    wrapper = tmp_path / "confirm.py"
    wrapper.write_text(
        "import json, os, sys\nfrom pathlib import Path\n"
        "if sys.argv[1] == 'copy' and '--yes-large' not in sys.argv:\n"
        f"    case = json.loads(Path({str(fixture)!r}).read_text())\n"
        "    print(*case['stdout_lines'], sep='\\n')\n"
        "    sys.exit(case['exit'])\n"
        f"os.execv(sys.executable, [sys.executable, {str(standin)!r}, *sys.argv[1:]])\n"
    )
    write_config(
        tool_env,
        aliases={"test": "local"},
        values={
            "store": {"home": "local", "path": str(tmp_path / "store")},
            "transfer": {"command": [sys.executable, str(wrapper)]},
        },
    )
    status, reply = invoke(capsys, "submit", "submit.toml")
    assert status == 3, reply
    assert reply["error"]["code"] == "confirmation_needed"
    recorded = json.loads(json.loads(fixture.read_text())["stdout_lines"][-1])
    assert reply["error"]["fix"] == recorded["error"]["fix"]
    status, reply = invoke(capsys, "submit", "--resume", "@last", "--yes-large")
    assert status == 0, reply
    submitted = reply["result"]
    scheduler.wait("slurm", submitted["jobs"][0]["id"], "COMPLETED")
    assert invoke(capsys, "reconcile", "--site", "test")[0] == 0
    status, reply = invoke(capsys, "fetch", submitted["run_id"])
    assert status == 3, reply
    assert reply["error"]["code"] == "confirmation_needed"
    assert invoke(capsys, "fetch", submitted["run_id"], "--yes-large")[0] == 0


@pytest.mark.parametrize("purpose", ["snapshot", "retrieval"])
def test_takeover_reaches_caller(request, capsys, monkeypatch, purpose):
    if purpose == "snapshot":
        _, _, tmp_path, state, site_file = request.getfixturevalue("transfer_config")
        start = ("submit", "submit.toml")
        resume = ("submit", "--resume", "@last")
    else:
        _, tmp_path, state, site_file, run = request.getfixturevalue("sealed")
        start = resume = ("fetch", run)
    transfer_limit(site_file, 1)
    monkeypatch.setenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "2")
    assert invoke(capsys, *start)[0] == 130
    (first_attempt,) = state.glob("*.json")
    monkeypatch.delenv("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES")
    second_state = tmp_path / "hopcopy-second"
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "ledger-second"))
    monkeypatch.setenv("RRUN_HOPCOPY_STATE_DIR", str(second_state))
    status, reply = invoke(capsys, *resume)
    assert status == 3, reply
    assert reply["error"]["code"] == "transfer_elsewhere"
    assert first_attempt.stem in reply["error"]["message"]
    assert not list(second_state.glob("*.json"))
    status, reply = invoke(capsys, *resume, "--takeover", "first workstation unavailable")
    assert status == 0, reply
    (second_attempt,) = second_state.glob("*.json")
    assert second_attempt.stem != first_attempt.stem
    with Store(tmp_path / "store") as store:
        takeover = store.connection.execute("SELECT detail_json FROM events WHERE kind='transfer.takeover'").fetchone()
        assert json.loads(takeover[0])["reason"] == "first workstation unavailable"
