# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

from types import SimpleNamespace

import pytest

from rrun.codes import LedgerError
from rrun.commands.submit import hard_link_destination, payload_checks, scan_shell_text


@pytest.mark.parametrize(
    "line",
    [
        'touch "$DIR_RUN/output/x"',
        'touch "${DIR_SCRATCH}/x"',
        "touch /storage/project/x",
        'ln -s "$DIR_SNAPSHOT/a" "$DIR_RUN/output/a"',
        'echo x > "$TMPDIR/x"',
    ],
)
def test_allowed_writes(line):
    assert scan_shell_text(line, "p/run.sh", ["/storage/project"]) == []


@pytest.mark.parametrize(
    "line", ["touch /tmp/x", "echo x > /home/user/result", "export TMPDIR=/dev/shm/foo", "cp file /other/x"]
)
def test_disallowed_writes(line):
    assert scan_shell_text(line, "p/run.sh", ["/storage/project"])[0]["check_name"] == "write_outside"


def test_hard_link():
    line = 'ln "$DIR_SNAPSHOT/a" "$DIR_RUN/output/a"'
    assert scan_shell_text(line, "p/run.sh", [])[0]["check_name"] == "hard_link_outside"
    assert hard_link_destination(["ln", "-t", "/tmp", "one", "two"]) == "/tmp"
    assert hard_link_destination(["ln", "-s", "a", "b"]) is None


def test_recursive_scripts_and_waiver(tmp_path):
    anchor = tmp_path / "project"
    anchor.mkdir()
    (anchor / "run.sh").write_text("#!/bin/bash\nsource helper.sh\n")
    (anchor / "helper.sh").write_text("#!/bin/bash\ntouch /tmp/file\n")
    snapshot = SimpleNamespace(root=tmp_path, anchor_layout="project")
    findings = payload_checks(snapshot, ["run.sh"], [], ["write_outside:project/helper.sh=fixture"], {"user": "alice"})
    assert len(findings) == 1
    assert findings[0]["path"] == "project/helper.sh"
    assert findings[0]["waiver_reason"] == "fixture"
    assert findings[0]["waiver_actor"] == {"user": "alice"}
    with pytest.raises(LedgerError, match="does not match"):
        payload_checks(snapshot, ["run.sh"], [], ["write_outside:elsewhere=fixture"], {})


def test_unwaived_finding_and_missing_script(tmp_path):
    (tmp_path / "p").mkdir()
    (tmp_path / "p" / "run.sh").write_text("touch /tmp/file\n")
    snapshot = SimpleNamespace(root=tmp_path, anchor_layout="p")
    assert payload_checks(snapshot, ["run.sh"], [], [], {})[0]["waived"] is False
    with pytest.raises(LedgerError, match="absent"):
        payload_checks(snapshot, ["missing.sh"], [], [], {})
