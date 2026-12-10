# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
import pytest

from rrun.model.guard import classify


def kinds(command, sites=(), aliases=None):
    return {match["class"] for match in classify(command, sites, aliases)["classes"]}


@pytest.mark.parametrize(
    "command",
    [
        "while true; do squeue; sleep 10; done",
        "until false; do rrun job X; sleep 2; done",
        "for i in 1 2; do qstat; sleep 1; done",
        "watch sacct",
        "while true; do ssh host squeue; sleep 1; done",
        "while true;\n do qstat;\n sleep 1;\n done",
        "while squeue -u alice; do sleep 1; done",
        "while sleep 60; do squeue -u me; done",
        "for i in 1 2; do while true; do squeue; done; sleep 1; done",
        "if true; then while true; do squeue; sleep 1; done; fi",
        "ssh -p 22 host 'watch rrun tasks x'",
    ],
)
def test_polling(command):
    assert "polling_loop" in kinds(command)


def test_protected_submission_and_aliases():
    assert "raw_submission" in kinds(
        "ssh -o BatchMode=yes -p 22 user@alias 'cd x && sbatch job'", ["cluster"], {"cluster": "alias"}
    )
    assert "raw_submission" in kinds("qsub job", ["cluster"], {"cluster": "local"})
    assert not kinds("ssh other 'sbatch job'", ["cluster"])
    assert not kinds("sbatch job", ["cluster"])


def test_compound_and_narrow():
    assert kinds("echo hi && squeue --jobs=12 | cat\nssh host 'sbatch x'", ["host"]) == {
        "narrow_query",
        "raw_submission",
    }
    assert "narrow_query" in kinds("squeue -j123")


@pytest.mark.parametrize("keyword", ["if", "elif"])
def test_narrow_query_in_conditional(keyword):
    assert "narrow_query" in kinds(f"{keyword} squeue -j 123 | grep -q R; then echo yes; fi")


@pytest.mark.parametrize(
    "command",
    [
        "echo squeue -j",
        "squeue -u alice",
        "echo 'while sleep squeue'",
        "sleep 1; squeue",
        "echo while; squeue; sleep 1",
        "ssh other 'qsub job'",
        "for s in 1 2 3; do scancel $s; sleep 1; done; squeue -u me",
        "squeue -h -u me | while read j; do scancel $j; sleep 1; done",
        "while true; do squeue; done; while true; do sleep 1; done",
    ],
)
def test_allow(command):
    assert classify(command)["verdict"] == "allow"
