# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

from types import SimpleNamespace

import pytest

from rrun.codes import LedgerError
from rrun.commands.payload_check import hard_link_destination, payload_checks, scan_shell_text


@pytest.mark.parametrize(
    "line",
    [
        'touch "$DIR_RUN/output/x"',
        'touch "${DIR_SCRATCH}/x"',
        "touch /storage/project/x",
        'ln -s "$DIR_SNAPSHOT/a" "$DIR_RUN/output/a"',
        'echo x > "$TMPDIR/x"',
        # A followed variable, the output folder, and R code quoted over several lines.
        """set -euo pipefail
out="$DIR_RUN/output"
mkdir -p "$out"
Rscript fit.R > "$out/fit.log" 2>&1
Rscript fit.R > "$DIR_OUTPUT/fit.csv"
Rscript -e '
  stopifnot(nrow(checks) > 0,
            all(checks$ok))
'""",
        """cat > "$DIR_SCRATCH/a.R" <<'EOF'
x <- 1 > 0
rm -rf /data/x
EOF
echo "a quoted text
> /data/y
rm /data/z" # > /data/comment""",
        """export HOME="$DIR_SCRATCH/home"
mkdir -m 700 -p "$HOME/.cache" ~/x "$DIR_CHECKPOINT/c" "$DIR_CACHE"/{a,b} "${DIR_OUTPUT}/c"
cp -t "$DIR_RUN/output" a b 2>/dev/null
touch -r "$DIR_SNAPSHOT/a" "$DIR_RUN/$name" /storage/project/$USER
if [[ $a > /data/x ]] && (( b > 2 )); then echo >&2; fi""",
    ],
)
def test_allowed_writes(line):
    assert scan_shell_text(line, "p/run.sh", ["/storage/project"]) == []


@pytest.mark.parametrize(
    "text,number",
    [
        ("touch /tmp/x", 1),
        ("echo x > /home/user/result", 1),
        ("export TMPDIR=/dev/shm/foo", 1),
        ("cp file /other/x", 1),
        ("echo > /data/x", 1),
        ("echo > ~/x", 1),
        ('echo > "$HOME/x"', 1),
        ('out=/data\necho "a\nb"\necho \\\n  > "$out/x"', 5),
        ('case "$1" in\n  go) if true; then rm -rf /data/old; fi ;;\nesac', 2),
        ('rm -rf "$DIR_RUN/../other"', 1),
        ("echo > fit.log", 1),
        ('echo > /data/x\necho "unterminated', 1),
    ],
)
def test_disallowed_writes(text, number):
    findings = scan_shell_text(text, "p/run.sh", ["/storage/project"])
    assert [item["check_name"] for item in findings] == ["write_outside"]
    assert findings[0]["finding"].startswith(f"line {number}: ")


@pytest.mark.parametrize(
    "text",
    [
        'out=/data\nout=/other\necho > "$out/x"',
        'if true; then out=/data; fi\necho > "$out/x"',
        'out=/data\nread -r out\necho > "$out/x"',
        'echo > "$out/x"\nout=/data',
        'out=/data\nsource env.sh\necho > "$out/x"',
        'echo > "/data/$name" "$undefined/x"',
        'cd "$DIR_SCRATCH"\necho > fit.log',
        'echo "unterminated\nrm /data/x > /data/y',
    ],
)
def test_what_cannot_be_told_is_not_reported(text):
    assert scan_shell_text(text, "p/run.sh", []) == []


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


def test_referenced_scripts_are_read_as_commands(tmp_path):
    anchor = tmp_path / "project"
    (anchor / "lib").mkdir(parents=True)
    (anchor / "run.sh").write_text(
        """#!/bin/bash
lib="$DIR_SNAPSHOT/lib"
bash -euo pipefail "$lib/step.sh"
echo "see
source quoted.sh"
cat <<EOF
bash document.sh
EOF
[ -f local.sh ] && source local.sh
bash -c 'source command.sh'
cd "$DIR_SCRATCH"
source venv/bin/activate
"""
    )
    # A referenced script may run from another folder, so only its absolute destinations can be judged.
    (anchor / "lib" / "step.sh").write_text("touch relative\ntouch /data/file\n")
    snapshot = SimpleNamespace(root=tmp_path, anchor_layout="project")
    [finding] = payload_checks(snapshot, ["run.sh"], [], [], {})
    assert finding["path"] == "project/lib/step.sh"
    assert finding["finding"] == "line 2: write destination '/data/file' is outside allowed places"


def test_unwaived_finding_and_missing_script(tmp_path):
    (tmp_path / "p").mkdir()
    (tmp_path / "p" / "run.sh").write_text("touch /tmp/file\n")
    snapshot = SimpleNamespace(root=tmp_path, anchor_layout="p")
    assert payload_checks(snapshot, ["run.sh"], [], [], {})[0]["waived"] is False
    with pytest.raises(LedgerError, match="absent"):
        payload_checks(snapshot, ["missing.sh"], [], [], {})
