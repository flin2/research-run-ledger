# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
from argparse import Namespace
from datetime import datetime, timedelta, timezone
import json

import pytest

from rrun.codes import LedgerError
from rrun.commands.retention import retention
from rrun.store import Store
from .test_retention_store import seed


def setup_config(tmp_path, monkeypatch, settings=""):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    config = tmp_path / "config" / "rrun"
    config.mkdir(parents=True)
    (config / "config.toml").write_text(f'[store]\npath = "{tmp_path / "store"}"\n' + settings)


def test_plan_matches_apply(tmp_path, monkeypatch):
    setup_config(tmp_path, monkeypatch, "\n[retention]\nreply_days = 10\n")
    store = Store(tmp_path / "store")
    seed(store)
    store.close()
    planned = retention(Namespace(retention_command="plan"))
    applied = retention(Namespace(retention_command="apply"))
    assert planned == applied
    assert planned["replies"]["count"] == 2
    assert planned["runs"]["count"] == 2


def test_unset_config_plans_nothing(tmp_path, monkeypatch):
    setup_config(tmp_path, monkeypatch)
    store = Store(tmp_path / "store")
    seed(store)
    store.connection.execute("UPDATE runs SET record_days = NULL")
    store.close()
    assert all(not category["count"] for category in retention(Namespace(retention_command="plan")).values())


def test_old_journal_beyond_last_backup_survives_target_outage(tmp_path, monkeypatch):
    from rrun.client import Client, InProcessTransport
    from rrun.commands.backup import backup
    from rrun.common.config import state_dir
    from rrun.store.schema import format_time

    target = tmp_path / "backups"
    target.mkdir()
    setup_config(tmp_path, monkeypatch, f'\n[backup]\ntargets = ["dir:{target}"]\n\n[retention]\njournal_days = 45\n')
    root = tmp_path / "store"
    client = Client(state_dir(), InProcessTransport(root), {"kind": "person", "user": "alice"})
    assert client.write("project.register", {"project_id": "a" * 32, "key": "alpha"})["commit_seq"] == 1
    assert backup(Namespace(backup_command="create"))["targets"][0]["commit_seq"] == 1
    target.rename(tmp_path / "unmounted")
    assert client.write("project.register", {"project_id": "b" * 32, "key": "bravo"})["commit_seq"] == 2
    old = format_time(datetime.now(timezone.utc) - timedelta(days=46))
    entries = {}
    for path in client.journal.dir.glob("*.json"):
        entry = json.loads(path.read_text())
        entry["acknowledged_at"] = old
        path.write_text(json.dumps(entry))
        entries[entry["commit_seq"]] = path
    with pytest.raises(LedgerError, match="backup.*failed"):
        backup(Namespace(backup_command="create"))
    assert retention(Namespace(retention_command="plan"))["journal"]["count"] == 1
    removed = retention(Namespace(retention_command="apply"))["journal"]["items"]
    assert [item["name"] for item in removed] == [entries[1].name]
    assert not entries[1].exists() and entries[2].exists()


def test_remote_store_refused(tmp_path, monkeypatch):
    setup_config(tmp_path, monkeypatch)
    config = tmp_path / "config" / "rrun" / "config.toml"
    config.write_text('[store]\nhome = "elsewhere"\n')
    with pytest.raises(LedgerError) as exc:
        retention(Namespace(retention_command="plan"))
    assert exc.value.code == "retention_store_not_local"
    assert "elsewhere" in exc.value.fix


def test_cli_registration(tmp_path, monkeypatch, capsys):
    import json

    from rrun.cli import main

    setup_config(tmp_path, monkeypatch)
    assert main(["retention", "plan", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["ok"] is True
    assert result["result"]["runs"]["count"] == 0
