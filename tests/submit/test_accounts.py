# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""One site with several accounts, a shared run root, and two stand-in accounts of it."""

import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import time

import pytest

from rrun.cli import main
from rrun.client import Client, InProcessTransport
from rrun.codes import LedgerError
from rrun.commands import clean
from support.launcher import run_launched
from support.sites import write_config, write_site

ACCOUNTS = ("acct-a", "acct-b")
HOPCOPY = Path(__file__).parents[1] / "standins" / "hopcopy" / "hopcopy"

# The test machine has one user. Each stand-in account is that user under another name: `id -un` and the account
# database answer with it, and RRUN_OWNER_FILE, written by a test, says whose a folder is taken to be.
_FAKE_ACCOUNTS = """
import os, pwd
_uid, _by_uid, _by_name = os.getuid(), pwd.getpwuid, pwd.getpwnam
def _record(name):
    return pwd.struct_passwd((name, "x", _uid, os.getgid(), "", {homes!r} + "/" + name, "/bin/sh"))
def _getpwnam(name):
    return _record(name) if name in {names!r} else _by_name(name)
def _getpwuid(uid):
    current = os.environ.get("RRUN_STANDIN_USER")
    if uid != _uid or current is None:
        return _by_uid(uid)
    if os.path.exists({owner!r}):
        with open({owner!r}) as stream:
            return _record(stream.read())
    return _record(current)
pwd.getpwnam, pwd.getpwuid = _getpwnam, _getpwuid
"""


def git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)


class Shared:
    """A project, a site file with two accounts, and stand-ins that log which account each session is for."""

    def __init__(self, tmp_path, monkeypatch, env, scheduler, capsys):
        self.base, self.env, self.capsys = tmp_path, env, capsys
        self.log = tmp_path / "sessions.log"
        self.owner = tmp_path / "owner"
        self.root, self.scratch = tmp_path / "root", tmp_path / "scratch"
        for name in ACCOUNTS:
            (tmp_path / "homes" / name).mkdir(parents=True)
            (self.scratch / name).mkdir(parents=True)
            shim = tmp_path / "shims" / name / "id"
            shim.parent.mkdir(parents=True)
            shim.write_text(
                f'#!/bin/sh\n[ "$1" = "-un" ] && {{ echo {name}; exit 0; }}\nexec {shutil.which("id")} "$@"\n'
            )
            shim.chmod(0o755)
        self.root.mkdir()
        # A group other than the primary one shows that rrun gives the root's group and does not merely inherit it.
        self.gid = next((gid for gid in os.getgroups() if gid != os.getgid()), os.getgid())
        os.chown(self.root, -1, self.gid)
        self.root.chmod(0o2775)
        fake = tmp_path / "fake_accounts.py"
        fake.write_text(_FAKE_ACCOUNTS.format(homes=str(tmp_path / "homes"), names=ACCOUNTS, owner=str(self.owner)))
        self.python = tmp_path / "python"
        self.python.write_text(
            f'#!/bin/sh\nif [ "$2" = "-c" ]; then\n  exec {sys.executable} -I -c "exec(open({str(fake)!r}).read())\n'
            f'$3"\nfi\nexec {sys.executable} "$@"\n'
        )
        self.python.chmod(0o755)
        ssh = scheduler.bin / "ssh"
        ssh.write_text(
            "#!/bin/bash\n"
            '[[ "$1" == "-G" ]] && exit 1\n'
            'host="${@: -2:1}"\n'
            'case "$host" in site-a) account=acct-a ;; site-b) account=acct-b ;; *) exit 255 ;; esac\n'
            f'echo "$account" >> {self.log}\n'
            f"[[ -e {tmp_path}/down-$account ]] && exit 255\n"
            f"export HOME={tmp_path}/homes/$account USER=$account RRUN_STANDIN_USER=$account\n"
            # A job keeps its scheduler's variables, so a payload can tell which account submitted it.
            "export SLURM_STANDIN_ACCOUNT=$account\n"
            f"export PATH={tmp_path}/shims/$account:$PATH\n"
            'exec /bin/sh -c "${!#}"\n'
        )
        ssh.chmod(0o755)
        # Without rsync the snapshot goes through the session, which is all this stand-in SSH carries.
        rsync = scheduler.bin / "rsync"
        rsync.write_text("#!/bin/sh\nexit 1\n")
        rsync.chmod(0o755)
        write_config(env, values={"store": {"home": "local", "path": str(tmp_path / "store")}})
        self.site("test")
        self.repo = tmp_path / "repo"
        self.repo.mkdir()
        git(self.repo, "init", "-q")
        git(self.repo, "config", "user.email", "example@example.invalid")
        git(self.repo, "config", "user.name", "Example")
        (self.repo / "rrun-project.toml").write_text(
            'schema=1\n[project]\nkey="proj"\nid="' + "a" * 32 + '"\n[defaults]\nsite="test"\n'
        )
        (self.repo / "submit.toml").write_text('kind="validation"\nentrypoint="run.sh"\n')
        self.script("exit 0")
        client = Client(tmp_path / "client", InProcessTransport(tmp_path / "store"), {"kind": "person", "user": "u"})
        assert client.write("project.register", {"project_id": "a" * 32, "key": "proj"})["ok"]
        monkeypatch.chdir(self.repo)
        # The stand-in scheduler's node is this machine, so that cleanup can confirm that a job's writers ended.
        monkeypatch.setenv("RRUN_STANDIN_NODE", socket.gethostname())

    def site(self, key, *, root=None, scratch=None, accounts=(("acct-b", "site-b"),), cache=None, node=None):
        path = write_site(
            self.env,
            key,
            user="acct-a",
            alias="site-a",
            python=str(self.python),
            tables={
                "scheduler": {"driver": "slurm", "poll_min_seconds": 0},
                "storage": {
                    "root": str(root or self.root),
                    "scratch": {"default": scratch or str(self.scratch) + "/$USER"},
                    **({"cache": {"default": str(cache)}} if cache else {}),
                },
                **({"capabilities": {"node_scratch": node}} if node else {}),
            },
        )
        extra = "".join(f'\n[[account]]\nuser = "{user}"\nalias = "{alias}"\n' for user, alias in accounts)
        path.write_text(path.read_text() + extra)

    def transfer(self, monkeypatch, *, route=None, accounts=True):
        """Send every copy through the stand-in transfer command; `route` is the further account's own."""
        write_config(
            self.env,
            values={
                "store": {"home": "local", "path": str(self.base / "store")},
                "transfer": {"command": [str(HOPCOPY)]},
            },
        )
        monkeypatch.setenv("RRUN_HOPCOPY_MODE", "local")
        monkeypatch.setenv("RRUN_HOPCOPY_STATE_DIR", str(self.base / "hopcopy"))
        monkeypatch.setenv("RRUN_HOPCOPY_ACCOUNT", "acct-a")
        self.site("test", accounts=(("acct-b", "site-b"),) if accounts else ())
        path = Path(self.env["XDG_CONFIG_HOME"]) / "rrun" / "sites" / "test.toml"
        text = path.read_text().replace(
            "[[account]]\n", f'[[account]]\ntransfer_site = "{route}"\n' if route else "[[account]]\n"
        )
        path.write_text(text + '\n[transfer]\ndirect_max_bytes = 1\nsite = "site-a"\n')

    def script(self, body):
        """Commit the payload; a job of an account waits while its gate is shut."""
        gate = f'while [ -e {self.base}/shut-"$SLURM_STANDIN_ACCOUNT" ]; do sleep 0.1; done\n'
        (self.repo / "run.sh").write_text("#!/bin/bash\nset -e\n" + gate + body + "\n")
        (self.repo / "run.sh").chmod(0o755)
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-qm", "payload", "--allow-empty")

    def flag(self, name, on=True):
        path = self.base / name
        path.touch() if on else path.unlink(missing_ok=True)

    def cli(self, *args, code=0):
        self.capsys.readouterr()
        found = main([*args, "--json"])
        output = self.capsys.readouterr().out
        reply = json.loads(output.strip().splitlines()[-1])
        assert found == code if code is not None else True, output
        return reply

    def submit(self, *args):
        return self.cli("submit", "submit.toml", *args)["result"]["run_id"]

    def wait(self, run):
        return self.cli("wait", run, "--poll", "0.2", "--deadline", "60s")["result"]["items"][0]

    def finish(self, run):
        """Wait for a run and retrieve it from another host, after which it may be cleaned."""
        assert self.wait(run)["state"] == "succeeded"
        fetched = run_launched(
            "rrun",
            ["fetch", run, "--json"],
            env={"RRUN_TEST_HOST_ID": "other-host", "XDG_STATE_HOME": str(self.base / "second")},
            cwd=self.repo,
        )
        assert fetched.returncode == 0, fetched.stdout + fetched.stderr

    def folder(self, run):
        project, name = run.split("/")
        return self.root / project / "runs" / name

    def ended(self, run, record="exit_status.*"):
        """Wait for a run's job on the site itself, without asking the scheduler or the ledger."""
        deadline = time.monotonic() + 60
        while not list((self.folder(run) / "state").glob(record)):
            assert time.monotonic() < deadline, "the job did not end"
            time.sleep(0.1)

    def sessions(self):
        """The accounts that sessions were opened for since the last call."""
        found = set(self.log.read_text().split()) if self.log.exists() else set()
        self.log.unlink(missing_ok=True)
        return found

    def snapshots(self):
        return [p for p in (self.root / "proj" / "snapshots").iterdir() if not p.name.startswith(".")]

    def stored(self, query):
        with sqlite3.connect(self.base / "store" / "store.sqlite3") as db:
            return [row[0] for row in db.execute(query)]


@pytest.fixture
def shared(tmp_path, monkeypatch, tool_env, scheduler, capsys):
    site = Shared(tmp_path, monkeypatch, tool_env, scheduler, capsys)
    yield site
    for name in ACCOUNTS:
        site.flag("shut-" + name, False)


def clean_result(shared, run, code=0):
    reply = shared.cli("clean", run, code=code)
    return (reply["result"] or reply["error"])["runs"][0]


@pytest.mark.parametrize("first", ["a", "b"])
@pytest.mark.parametrize("reachable", [True, False])
def test_accounts_share_a_snapshot_and_its_placer_removes_it(shared, first, reachable):
    shared.flag("shut-acct-b" if first == "a" else "shut-acct-a")
    runs = {"a": shared.submit(), "b": shared.submit("--account", "acct-b")}
    assert len(shared.snapshots()) == 1
    assert shared.stored("SELECT account FROM runs ORDER BY registered_at") == list(ACCOUNTS)
    last = "b" if first == "a" else "a"
    shared.finish(runs[first])
    assert not list((shared.folder(runs[last]) / "state").glob("exit_status.*"))
    # The account that placed the snapshot is the one that submitted first.
    shared.owner.write_text("acct-a")
    assert clean_result(shared, runs[first])["cleaned"]
    assert len(shared.snapshots()) == 1
    shared.owner.unlink()
    for name in ACCOUNTS:
        shared.flag("shut-" + name, False)
    shared.finish(runs[last])
    shared.owner.write_text("acct-a")
    shared.sessions()
    if not reachable:
        shared.flag("down-acct-a")
    if not reachable and last == "a":
        # Nothing of a run can be cleaned while its own account is unreachable.
        assert not clean_result(shared, runs[last], code=3)["cleaned"]
        return
    row = clean_result(shared, runs[last])
    assert row["cleaned"]
    assert shared.sessions() == {"acct-a", "acct-" + last}
    if reachable:
        assert shared.snapshots() == [] and "kept" not in row
        assert shared.stored("SELECT state FROM snapshot_placements") == ["removed"]
    else:
        assert row["kept"]["path"] == str(shared.snapshots()[0])
        assert "acct-a" in row["kept"]["reason"]
        assert shared.stored("SELECT state FROM snapshot_placements") == ["present"]
    assert not shared.folder(runs[last]).exists()


def test_clean_leaves_a_snapshot_whose_placer_left_the_site(shared):
    second, first = shared.submit("--account", "acct-b"), shared.submit()
    for run in (second, first):
        shared.finish(run)
    shared.owner.write_text("acct-b")
    assert clean_result(shared, second)["cleaned"]
    # The second account is taken out of the site file again; the root keeps its schema 2 marker.
    shared.site("test", accounts=())
    row = clean_result(shared, first)
    assert row["cleaned"] and row["kept"]["path"] == str(shared.snapshots()[0])
    assert "acct-b" in row["kept"]["reason"]
    assert shared.stored("SELECT state FROM snapshot_placements") == ["present"]


def test_clean_of_runs_from_before_the_second_account(shared):
    old = shared.base / "old"
    shared.site("test", root=old, accounts=())
    runs = [shared.submit(), shared.submit()]
    for run in runs:
        shared.finish(run)
    (snapshot,) = (path for path in (old / "proj" / "snapshots").iterdir() if not path.name.startswith("."))
    # An abandoned run of another commit, whose job may still read the first run's checkpoint.
    shared.script("exit 0 # changed")
    reader = shared.submit("--resume-from", runs[0])
    shared.cli("abandon", reader, "--reason", "not needed")
    deadline = time.monotonic() + 60
    while not list((old / "proj" / "runs" / reader.split("/")[1] / "state").glob("exit_status.*")):
        assert time.monotonic() < deadline, "the job did not end"
        time.sleep(0.1)
    # The old root takes no submission of a site with two accounts, so the second account comes with a new one.
    old.chmod(0o2775)
    shared.site("test", root=old)
    assert shared.cli("submit", "submit.toml", code=None)["error"]["code"] == "root_claimed"
    shared.site("test")
    assert shared.wait(shared.submit("--account", "acct-b"))["state"] == "succeeded"
    for run in runs:
        plan = shared.cli("clean", run, "--plan")["result"]["runs"][0]
        assert not plan["blockers"] and plan["targets"]
        assert clean_result(shared, run)["cleaned"]
        assert not (old / "proj" / "runs" / run.split("/")[1]).exists()
    assert not snapshot.exists()


def test_clean_waits_for_the_placer_that_is_lost_after_the_reservation(shared, monkeypatch):
    first, second = shared.submit(), shared.submit("--account", "acct-b")
    for run in (first, second):
        shared.finish(run)
    shared.owner.write_text("acct-a")
    assert clean_result(shared, first)["cleaned"]

    def stop(name):
        if name == "clean.cleaning":
            raise LedgerError("maintenance", "stopped for the test")

    with monkeypatch.context() as patch:
        patch.setattr(clean, "checkpoint", stop)
        clean_result(shared, second, code=3)
    shared.flag("down-acct-a")
    assert not clean_result(shared, second, code=3)["cleaned"]
    assert shared.stored("SELECT site_data_state FROM runs ORDER BY registered_at") == ["cleaned", "cleaning"]
    assert len(shared.snapshots()) == 1 and shared.folder(second).exists()
    shared.flag("down-acct-a", False)
    assert clean_result(shared, second)["cleaned"]
    assert shared.snapshots() == [] and not shared.folder(second).exists()


@pytest.mark.parametrize("mask", [0o022, 0o077])
def test_results_are_readable_by_the_other_account(shared, mask):
    shared.script(
        'echo written > "$DIR_OUTPUT/written"\n'
        'echo moved > "$DIR_SCRATCH/moved"; mv "$DIR_SCRATCH/moved" "$DIR_OUTPUT/moved"\n'
        'mktemp "$DIR_OUTPUT/made.XXXXXX"\n'
        'mkdir "$DIR_OUTPUT/sub"; echo deep > "$DIR_OUTPUT/sub/deep"\n'
        'if [ -n "$DIR_RESUME_CHECKPOINT" ]; then cat "$DIR_RESUME_CHECKPOINT/state" > "$DIR_OUTPUT/resumed"; fi\n'
        'echo from-"$SLURM_STANDIN_ACCOUNT" > "$DIR_CHECKPOINT/state"'
    )
    old = os.umask(mask)
    try:
        first = shared.submit()
        assert shared.wait(first)["state"] == "succeeded"
        second = shared.submit("--account", "acct-b", "--resume-from", first)
        assert shared.wait(second)["state"] == "succeeded"
    finally:
        os.umask(old)
    assert (shared.folder(second) / "output" / "resumed").read_text() == "from-acct-a\n"
    for run in (first, second):
        folder = shared.folder(run)
        for name in ("", "output", "logs", "checkpoint"):
            assert stat.S_IMODE((folder / name).stat().st_mode) == 0o2750, name
        for name in ("state", "scratch"):
            assert stat.S_IMODE((folder / name).stat().st_mode) == 0o700, name
        for top in ("output", "logs", "checkpoint"):
            found = list((folder / top).rglob("*"))
            assert found
            for path in found:
                info = path.stat()
                wanted = 0o050 if path.is_dir() else 0o040
                assert info.st_gid == shared.gid and info.st_mode & wanted == wanted, path
    for path in (shared.root / "proj", shared.root / "proj" / "runs", shared.root / "proj" / "snapshots"):
        assert stat.S_IMODE(path.stat().st_mode) == 0o2775 and path.stat().st_gid == shared.gid, path
    marker = shared.root / ".rrun-root"
    assert stat.S_IMODE(marker.stat().st_mode) == 0o640
    value = json.loads(marker.read_text())
    assert (value["schema"], value["site"], value["root"]) == (2, "test", str(shared.root))


def test_each_account_is_asked_about_its_own_runs(shared):
    shared.flag("shut-acct-b")
    first, second = shared.submit(), shared.submit("--account", "acct-b")
    shared.ended(first)
    shared.flag("shut-acct-b", False)
    shared.ended(second)
    state = shared.folder(second) / "state"
    state.chmod(0)
    try:
        shared.sessions()
        item = shared.wait(first)
        assert item["state"] == "succeeded" and item["reachable"]
        assert shared.sessions() == {"acct-a"}
        site = shared.cli("reconcile", code=6)["result"]["sites"]["test"]
        assert not site["checked"]
        assert {name: part["checked"] for name, part in site["accounts"].items()} == {"acct-a": True, "acct-b": False}
    finally:
        state.chmod(0o700)
    # An account that cannot be reached leaves the other's runs observed, and its own as they were.
    third, fourth = shared.submit(), shared.submit("--account", "acct-b")
    shared.ended(third)
    shared.ended(fourth)
    shared.flag("down-acct-b")
    site = shared.cli("reconcile", code=6)["result"]["sites"]["test"]
    assert [part["checked"] for part in site["accounts"].values()] == [True, False]
    jobs = {run: shared.cli("show", run)["result"]["run"]["jobs_state"] for run in (third, fourth)}
    assert jobs[third] == "succeeded" and jobs[fourth] in ("pending", "running")
    shared.flag("down-acct-b", False)
    # With nothing outstanding only the site's own account is opened.
    for run in (first, second, third, fourth):
        shared.finish(run)
    shared.owner.write_text("acct-a")
    for run in (first, second, third, fourth):
        assert clean_result(shared, run)["cleaned"]
    shared.sessions()
    assert shared.cli("reconcile", "--site", "test")["result"]["sites"]["test"]["checked"]
    assert shared.sessions() == {"acct-a"}


@pytest.mark.parametrize("left", [(), (("acct-c", "site-c"),)])
def test_runs_of_an_account_that_left_the_site_file(shared, left):
    sealed = shared.submit("--account", "acct-b")
    assert shared.wait(sealed)["state"] == "succeeded"
    shared.flag("shut-acct-b")
    unfinished, dropped = shared.submit("--account", "acct-b"), shared.submit("--account", "acct-b")
    own = shared.submit()
    shared.cli("abandon", dropped, "--reason", "not needed")
    shared.site("test", accounts=left)
    states = [shared.folder(run) / "state" for run in (sealed, unfinished, dropped)]
    for state in states:
        state.chmod(0)
    try:
        shared.sessions()
        item = shared.wait(own)
        assert item["state"] == "succeeded" and item["reachable"]
        site = shared.cli("reconcile", code=6)["result"]["sites"]["test"]
        assert site["accounts"]["acct-a"] == {"checked": True, "reason": None}
        assert not site["accounts"]["acct-b"]["checked"] and "acct-b" in site["reason"]
        assert "no longer in the site file" in site["accounts"]["acct-b"]["reason"]
        assert [row["run_id"] for row in site["runs"]] == [own]
        assert shared.sessions() == {"acct-a"}
        ended = shared.cli("wait", unfinished, "--poll", "0.2", "--deadline", "1s", code=4)
        assert ended["result"]["verdict"] == "unreachable" and shared.sessions() == set()
        shared.cli("abandon", unfinished, "--reason", "its account is gone")
        assert shared.cli("reconcile")["result"]["sites"]["test"]["checked"]
        assert shared.sessions() == {"acct-a"}
    finally:
        for state in states:
            state.chmod(0o700)


@pytest.mark.parametrize("several", [False, True])
def test_a_run_that_cannot_be_settled_does_not_stop_the_others(shared, several):
    shared.site("test", accounts=(("acct-b", "site-b"),) if several else ())
    first, *others = sorted(shared.submit() for _ in range(3))
    for run in (first, *others):
        shared.ended(run, "seal.1.json")
    # Its job was cut off while it wrote its last receipt.
    (shared.folder(first) / "state" / "seal.2.json").write_text('{"schema": 1')
    for _ in range(2):
        site = shared.cli("reconcile", code=6)["result"]["sites"]["test"]
        assert not site["checked"] and f"run {first}: " in site["reason"]
        rows = {row["run_id"]: row for row in site["runs"]}
        assert rows.keys() == {first, *others} and rows[first]["error"] in site["reason"]
        assert not any("error" in rows[run] for run in others)
        states = {run: shared.cli("show", run)["result"]["run"]["outputs_state"] for run in (first, *others)}
        assert states == {first: "open", **dict.fromkeys(others, "sealed")}
        if several:
            assert not site["accounts"]["acct-a"]["checked"]


@pytest.mark.parametrize("change", ["account", "driver"])
def test_a_refused_resubmit_changes_nothing(shared, change):
    shared.script("exit 3")
    run = shared.submit("--account", "acct-b")
    shared.cli("wait", run, "--poll", "0.2", "--deadline", "60s", code=1)
    shared.cli("fetch", run)

    def facts():
        found = shared.cli("show", run)["result"]["run"]
        return {name: found[name] for name in ("jobs_state", "outputs_state", "retrieval_state")}

    before = facts()
    assert before == {"jobs_state": "failed", "outputs_state": "sealed", "retrieval_state": "complete"}
    path = Path(shared.env["XDG_CONFIG_HOME"]) / "rrun" / "sites" / "test.toml"
    kept = path.read_text()
    if change == "account":
        shared.site("test", accounts=())
    else:
        path.write_text(kept.replace('driver = "slurm"', 'driver = "torque"'))
    code = "config_invalid" if change == "account" else "submit_driver_changed"
    assert shared.cli("resubmit", run, "--failed", code=None)["error"]["code"] == code
    assert facts() == before and shared.stored("SELECT COUNT(*) FROM jobs") == [1]
    path.write_text(kept)
    assert shared.cli("resubmit", run, "--failed")["result"]["resubmit_number"] == 1


@pytest.mark.parametrize("group", [True, False])
def test_a_cache_that_both_may_write(shared, group):
    place = shared.base / "cache"
    place.mkdir()
    os.chown(place, -1, shared.gid)
    place.chmod(0o775 if group else 0o755)
    shared.site("test", cache=place)
    old = os.umask(0o022)
    try:
        assert shared.wait(shared.submit())["state"] == "succeeded"
        made = (place / "proj").stat()
        if group:
            assert stat.S_IMODE(made.st_mode) == 0o2775 and made.st_gid == shared.gid
        else:
            assert stat.S_IMODE(made.st_mode) == 0o755
        (place / "proj").chmod(0o700)
        assert shared.wait(shared.submit())["state"] == "succeeded"
    finally:
        os.umask(old)
    assert stat.S_IMODE((place / "proj").stat().st_mode) == 0o700


def test_node_scratch_is_each_accounts_own(shared):
    shared.site("test", node=str(shared.base / "node"))
    for name in ACCOUNTS:
        error = shared.cli("submit", "submit.toml", "--scratch", "node", "--account", name, code=None)["error"]
        assert error["code"] == "storage_resolution_failed" and "$USER in the path separates" in error["message"]
    checks = shared.cli("site", "check", "test", code=6)["result"]["checks"]
    (check,) = [check for check in checks if not check["ok"]]
    assert check["name"] == "storage.node" and "$USER" in check["fix"]
    # A run that does not use the node's own disk is not held up by it.
    assert shared.wait(shared.submit())["state"] == "succeeded"
    shared.site("test", node=str(shared.base / "node") + "/$USER")
    for name in ACCOUNTS:
        assert shared.wait(shared.submit("--scratch", "node", "--account", name))["state"] == "succeeded"
    shared.cli("site", "check", "test")


def test_commands_about_a_run_whose_account_left_the_site_file(shared):
    run = shared.submit("--account", "acct-b")
    assert shared.wait(run)["state"] == "succeeded"
    shared.site("test", accounts=())
    shared.sessions()
    for args in (("files", run), ("job", run), ("logs", run), ("cat", run, "run.json"), ("usage", run), ("fetch", run)):
        error = shared.cli(*args, code=2)["error"]
        assert "no account 'acct-b'; the site has acct-a" in error["message"], args
    assert shared.sessions() == set()


def test_wait_on_a_run_and_a_bare_job_together(shared, scheduler):
    run = shared.submit()
    shared.ended(run)
    job = "test:" + str(scheduler.rows("slurm")[0]["id"])
    items = shared.cli("wait", run, job, "--poll", "0.2", "--deadline", "30s")["result"]["items"]
    assert {item["id"]: item["state"] for item in items} == {run: "succeeded", job: "succeeded"}


def test_a_transfer_needs_a_route_of_the_account(shared, monkeypatch):
    # Copied through the session, so that there is something to fetch.
    run = shared.submit("--account", "acct-b")
    assert shared.wait(run)["state"] == "succeeded"
    shared.script("exit 0 # changed")
    shared.transfer(monkeypatch)
    for args in (("fetch", run), ("submit", "submit.toml", "--account", "acct-b")):
        error = shared.cli(*args, code=3)["error"]
        assert "'acct-b' has no transfer_site; set transfer_site" in error["message"], args
    assert len(shared.snapshots()) == 1 and shared.stored("SELECT * FROM transfer_requests") == []
    # The site's own account has the site's route, and the further one works once it has its own.
    shared.submit()
    shared.transfer(monkeypatch, route="site-b")
    monkeypatch.setenv("RRUN_HOPCOPY_ACCOUNT", "acct-b")
    shared.cli("fetch", run)


@pytest.mark.parametrize("accounts", [True, False])
def test_a_snapshot_is_transferred_again_whatever_the_umask(shared, monkeypatch, accounts):
    shared.transfer(monkeypatch, route="site-b", accounts=accounts)
    old = os.umask(0o077)
    try:
        shared.submit()
        (snapshot,) = shared.snapshots()
        assert stat.S_IMODE(snapshot.stat().st_mode) == 0o555
        if accounts:
            monkeypatch.setenv("RRUN_HOPCOPY_ACCOUNT", "acct-b")
            shared.submit("--account", "acct-b")
        else:
            # What 0.2.0 left at the site had the modes that this umask gave.
            for folder in (snapshot, snapshot / "proj"):
                folder.chmod(0o500)
        os.umask(0o022)
        monkeypatch.setenv("RRUN_HOPCOPY_ACCOUNT", "acct-a")
        shared.submit()
    finally:
        os.umask(old)
    assert shared.snapshots() == [snapshot]


def test_a_site_query_is_answered_by_its_account_or_fails(shared):
    shared.flag("shut-acct-a")
    shared.submit()
    shared.flag("down-acct-b")
    # What the other account's poll saw is not an answer about this one.
    reply = shared.cli("queue", "test", "--account", "acct-b", code=None)
    assert not reply["ok"] and reply["error"]["code"] == "unreachable", reply
    assert shared.cli("queue", "test")["result"]["items"]


def test_commands_open_the_account_of_the_run_or_the_one_named(shared):
    run = shared.submit("--account", "acct-b")
    assert shared.wait(run)["state"] == "succeeded"
    for args in (("files", run), ("job", run), ("logs", run)):
        shared.sessions()
        shared.cli(*args)
        assert shared.sessions() == {"acct-b"}, args
    shared.cli("queue", "test")
    assert shared.sessions() == {"acct-a"}
    shared.cli("queue", "test", "--account", "acct-b")
    assert shared.sessions() == {"acct-b"}
    checks = shared.cli("site", "check", "test", "--job")["result"]["checks"]
    assert {check["account"] for check in checks if check["name"] == "compute.interpreter"} == set(ACCOUNTS)
    roots = {check["account"]: check["value"] for check in checks if check["name"] == "storage.root"}
    assert set(roots) == set(ACCOUNTS)
    assert all(value["owner"] and value["group"] == value["folder_group"] for value in roots.values())
    assert not list(shared.root.glob(".rrun-probe-*"))
    checks = shared.cli("site", "check", "test", "--account", "acct-b")["result"]["checks"]
    assert {check.get("account") for check in checks} == {None, "acct-b"}
    write_config(
        shared.env,
        values={"store": {"home": "local", "path": str(shared.base / "store")}, "guard": {"sites": ["test"]}},
    )
    for alias in ("site-a", "site-b"):
        assert main(["guard", "--", f"ssh {alias} sbatch job.sh"]) == 3, alias


@pytest.mark.parametrize(
    ("change", "code", "text"),
    [
        ("second_site", "root_claimed", "site"),
        ("link", "storage_resolution_failed", "is not the physical path"),
        ("scratch", "storage_resolution_failed", "is the same folder for accounts"),
        ("absent", "storage_resolution_failed", "mkdir"),
        ("closed", "storage_resolution_failed", "/closed, a folder above storage.root"),
        ("unknown", "config_invalid", "the site has acct-a, acct-b"),
        ("twice", "config_invalid", "appears twice"),
    ],
)
def test_a_root_or_scratch_that_cannot_be_shared_is_refused(shared, change, code, text):
    args = []
    if change == "second_site":
        shared.submit()
        shared.site("other")
        args = ["--site", "other"]
    elif change == "link":
        (shared.base / "link").symlink_to(shared.root)
        shared.site("test", root=shared.base / "link")
    elif change == "scratch":
        shared.site("test", scratch=str(shared.scratch))
    elif change == "absent":
        shared.site("test", root=shared.base / "absent")
    elif change == "closed":
        (shared.base / "closed").mkdir(mode=0o600)
        shared.site("test", root=shared.base / "closed" / "lab" / "root")
    elif change == "unknown":
        args = ["--account", "nobody"]
    else:
        shared.site("test", accounts=[("acct-a", "site-b")])
    reply = shared.cli("submit", "submit.toml", *args, code=None)
    assert reply["error"]["code"] == code and text in reply["error"]["message"], reply
    assert not (shared.base / "absent").exists()
