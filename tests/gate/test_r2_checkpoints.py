# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""R2.G recovery cases, executed by the package tests below.

| Checkpoint | Package test |
| --- | --- |
| client.spooled | client/test_client.py::test_checkpoints_recover_with_one_applied_write |
| serve.committed | client/test_client.py::test_checkpoints_recover_with_one_applied_write |
| client.acknowledged | client/test_client.py::test_checkpoints_recover_with_one_applied_write |
| ep.stage.copied | mover/test_builtin.py::test_checkpoint_process_exit_and_repeat |
| ep.stage.published | mover/test_builtin.py::test_checkpoint_process_exit_and_repeat |
| submit.registered | submit/test_integration.py::test_checkpoint_resume_never_duplicates |
| submit.rundir | submit/test_integration.py::test_checkpoint_resume_never_duplicates |
| submit.intent | submit/test_integration.py::test_checkpoint_resume_never_duplicates |
| ep.token_claimed | submit/test_integration.py::test_checkpoint_resume_never_duplicates |
| ep.scheduler_returned | submit/test_integration.py::test_checkpoint_resume_never_duplicates |
| submit.job_ids | submit/test_integration.py::test_checkpoint_resume_never_duplicates |
| resubmit.submitted | resubmit/test_resubmit_integration.py::test_array_retry_checkpoint_and_refetch |
| fetch.copied | fetch/test_standin_fetch.py::test_submit_seal_fetch_through_standin |
| fetch.renamed | fetch/test_standin_fetch.py::test_submit_seal_fetch_through_standin |
| clean.cleaning | clean/test_clean_integration.py::test_checkpoints_finish_once_and_only_remove_the_plan |
| ep.tombstoned | clean/test_clean_integration.py::test_checkpoints_finish_once_and_only_remove_the_plan |
| clean.removed | clean/test_clean_integration.py::test_checkpoints_finish_once_and_only_remove_the_plan |
"""

import ast
from pathlib import Path
import re

import pytest


TESTS = Path(__file__).resolve().parents[1]
GROUPS = {
    "client/test_client.py::test_checkpoints_recover_with_one_applied_write": (
        "client.spooled",
        "serve.committed",
        "client.acknowledged",
    ),
    "mover/test_builtin.py::test_checkpoint_process_exit_and_repeat": ("ep.stage.copied", "ep.stage.published"),
    "submit/test_integration.py::test_checkpoint_resume_never_duplicates": (
        "submit.registered",
        "submit.rundir",
        "submit.intent",
        "ep.token_claimed",
        "ep.scheduler_returned",
        "submit.job_ids",
    ),
    "resubmit/test_resubmit_integration.py::test_array_retry_checkpoint_and_refetch": ("resubmit.submitted",),
    "fetch/test_standin_fetch.py::test_submit_seal_fetch_through_standin": ("fetch.copied", "fetch.renamed"),
    "clean/test_clean_integration.py::test_checkpoints_finish_once_and_only_remove_the_plan": (
        "clean.cleaning",
        "ep.tombstoned",
        "clean.removed",
    ),
}
CASES = [(name, test) for test, names in GROUPS.items() for name in names]


@pytest.mark.parametrize(("name", "test"), CASES, ids=[case[0] for case in CASES])
def test_checkpoint_package_coverage(name, test):
    path, function = test.split("::")
    module = ast.parse((TESTS / path).read_text(encoding="utf-8"))
    node = next(item for item in module.body if isinstance(item, ast.FunctionDef) and item.name == function)
    source = (TESTS / path).read_text(encoding="utf-8")
    body = ast.get_source_segment(source, node)
    decorators = " ".join(ast.get_source_segment(source, item) for item in node.decorator_list)
    assert name in body or name in decorators


def test_checkpoint_list_matches_plan():
    plan = TESTS.parent / "_plan/Plan.md"
    if not plan.exists():
        pytest.skip("private plan is not included in public releases")
    table = plan.read_text(encoding="utf-8").split("### Checkpoints", 1)[1].split("\n### ", 1)[0]
    expected = {
        re.match(r"\| `([^`]+)`", line).group(1)
        for line in table.splitlines()
        if "R2.G" in line and re.match(r"\| `([^`]+)`", line)
    }
    names = [name for name, _ in CASES]
    assert len(names) == len(set(names))
    assert set(names) == expected
