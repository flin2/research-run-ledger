# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
from datetime import datetime, timezone
from pathlib import Path

import pytest

from rrun.model.evidence import JobEvidence
from rrun.model.outcome import classify
from rrun.model.parsers import ExitReceipt, SchedulerOutputError, parse_exit_receipts
from rrun.model.parsers.direct import observe_direct_job, parse_direct
from rrun.model.parsers.slurm import observe_slurm_job, parse_sacct, parse_squeue
from rrun.model.parsers.torque import observe_torque_job, parse_qstat

FIXTURES = Path(__file__).parents[1] / "fixtures" / "scheduler"
NOW = datetime.fromtimestamp(200, timezone.utc)


def read(name):
    return (FIXTURES / name).read_text()


def test_restarts_and_array():
    acct = parse_sacct(read("slurm/requeue-unknown-version.txt"))
    obs = observe_slurm_job("10", (), acct, (), NOW)
    assert [r for _, r, _ in obs] == [0, 1]
    assert classify("slurm", obs[-1][2]).outcome == "succeeded"
    array = parse_sacct(read("slurm/array-unknown-version.txt"))
    assert [classify("slurm", e).outcome for _, _, e in observe_slurm_job("20", (), array, (), NOW)] == [
        "succeeded",
        "failed",
        "succeeded",
    ]


def test_old_accounting_and_missing():
    acct = parse_sacct(read("slurm/requeue-unknown-version.txt"))
    start = datetime.fromtimestamp(130, timezone.utc)
    receipt = ExitReceipt("10", None, 0, None, start)
    obs = observe_slurm_job("10", (), acct, (receipt,), NOW)
    assert classify("slurm", obs[0][2]).outcome == "unknown"
    assert classify("slurm", observe_slurm_job("99", (), acct, (), NOW)[0][2]).outcome == "unknown"
    assert parse_squeue("10|RUNNING|None\n")[0].state == "RUNNING"
    assert not parse_sacct(read("slurm/unavailable-unknown-version.txt")).available


def test_torque_complete_and_receipt():
    assert parse_qstat(read("torque/purged-unknown-version.txt")) == ()
    with pytest.raises(SchedulerOutputError):
        parse_qstat(read("torque/truncated-unknown-version.txt"))
    receipts = parse_exit_receipts("present 1\nexit exit_status.10.r0 0\n").executions
    obs = observe_torque_job("10.login1.cluster1.example.edu", (), receipts, NOW)
    assert classify("torque", obs[0][2]).outcome == "succeeded"


def test_direct():
    rows = parse_direct(read("direct/units-unknown-version.txt"))
    assert classify("direct", observe_direct_job("job-a.service", rows, (), NOW)[0][2]).outcome == "running"
    assert classify("direct", observe_direct_job("missing.service", rows, (), NOW)[0][2]).outcome == "unknown"
    assert classify("direct", JobEvidence(exit_receipt=0)).outcome == "succeeded"


@pytest.mark.parametrize("number,count", [(1, 6), (2, 4)])
def test_recorded_slurm_accounting(number, count):
    text = read(f"slurm/accounting-capture-{number}-unknown-version.txt")
    parsed = parse_sacct(text)
    assert len(parsed.jobs) == count
    if number == 1:
        failed = [row for row in parsed.jobs if row.state == "FAILED"]
        assert len(failed) == 1
        assert (failed[0].exit_status, failed[0].exit_signal) == (6, 0)
        assert failed[0].ended_at == datetime.fromtimestamp(1790490618, timezone.utc)
    else:
        assert all(row.state == "COMPLETED" and row.exit_status == 0 for row in parsed.jobs)
        assert parsed.jobs[-1].ended_at == datetime.fromtimestamp(1790491323, timezone.utc)
    capture = read(f"slurm/framed-capture-{number}-unknown-version.txt")
    rows = "\n".join(line for line in capture.splitlines() if "|" in line)
    assert parse_sacct(rows) == parsed


@pytest.mark.parametrize("number", [1, 2, 4])
def test_recorded_torque_capture_is_not_a_single_snapshot(number):
    with pytest.raises(SchedulerOutputError):
        parse_qstat(read(f"torque/capture-{number}-unknown-version.txt"))


def test_recorded_torque_single_snapshot():
    rows = parse_qstat(read("torque/capture-3-unknown-version.txt"))
    assert len(rows) == 1


def test_direct_receipts_fixture():
    receipts = parse_exit_receipts(read("direct/receipts-unknown-version.txt"))
    assert receipts.present
    assert [receipt.code for receipt in receipts.executions] == [0, 1]


def test_queue_fixture_and_receipt_after_unit_disappears():
    assert len(parse_squeue(read("slurm/queue-unknown-version.txt"))) == 2
    receipt = ExitReceipt("", None, 0, 0)
    result = observe_direct_job("missing.service", (), (receipt,), NOW)
    assert classify("direct", result[0][2]).outcome == "succeeded"


def test_command_forms_and_heterogeneous_id():
    from rrun.model.parsers.slurm import SACCT_ARGS, SACCT_FIELDS, SQUEUE_ARGS, split_job_id
    from rrun.model.parsers.torque import QSTAT_ARGS

    assert "-r" in SQUEUE_ARGS and "-u" in SQUEUE_ARGS and "-j" not in SQUEUE_ARGS
    assert "--duplicates" in SACCT_ARGS and "-S" in SACCT_ARGS and "Restarts" in SACCT_FIELDS
    assert QSTAT_ARGS == ("-x", "-t")
    job = split_job_id("123_7+2.batch")
    assert (job.base, job.index, job.het, job.step, job.full) == ("123", 7, "2", "batch", "123_7+2.batch")
    acct = parse_sacct(
        "123+1|123+1|COMPLETED|0:0|100|101|110|node001|1|9|0\n"
        "123+2|123+2|FAILED|1:0|100|101|110|node002|1|9|0\n"
        "123+2.batch|123+2.batch|FAILED|1:0|100|101|110|node002|1|9|0\n"
    )
    assert len(acct.jobs) == 2 and len(acct.steps) == 1
    result = observe_slurm_job("123+2", (), acct, (), NOW)
    assert len(result) == 1 and classify("slurm", result[0][2]).outcome == "failed"


def test_requeue_earlier_execution_is_in_accounting_only():
    older = parse_sacct("10|10|FAILED|1:0|100|101|105|node001|1|4|0\n")
    live = parse_squeue("10|RUNNING|None|1\n")
    obs = observe_slurm_job("10", live, older, (), NOW)
    assert [(restart, classify("slurm", ev).outcome) for _, restart, ev in obs] == [(0, "failed"), (1, "running")]
    # The normal squeue format omits restarts: accounting supplies the newest count.
    accounting = parse_sacct(read("slurm/requeue-unknown-version.txt"))
    obs = observe_slurm_job("10", parse_squeue("10|RUNNING|None\n"), accounting, (), NOW)
    assert [(restart, classify("slurm", ev).outcome) for _, restart, ev in obs] == [(0, "failed"), (1, "running")]


def test_unnumbered_slurm_accounting_uses_timestamps_and_correlates_receipts():
    previous = "10|10|FAILED|1:0|100|101|105|node001|1|4"
    recent = "10|10|COMPLETED|0:0|100|110|120|node001|1|10"
    accounting = parse_sacct(f"{recent}\n{previous}\n")
    assert accounting.jobs[0].elapsed == "10" and accounting.jobs[0].restart is None
    old_receipt = ExitReceipt("10", None, 0, 1, datetime.fromtimestamp(102, timezone.utc))
    evidence = observe_slurm_job("10", (), accounting, (old_receipt,), NOW)[-1][2]
    assert evidence.restart is None and evidence.exit_receipt is None
    assert classify("slurm", evidence).outcome == "succeeded"
    receipt = ExitReceipt("10", None, 1, 0, datetime.fromtimestamp(111, timezone.utc))
    _, restart, evidence = observe_slurm_job("10", (), accounting, (old_receipt, receipt), NOW)[-1]
    assert restart == evidence.restart == 1 and evidence.exit_receipt == 0
    earlier = parse_sacct(previous)
    _, restart, evidence = observe_slurm_job("10", (), earlier, (old_receipt, receipt), NOW)[-1]
    assert restart == 1 and evidence.scheduler_state is None and evidence.exit_receipt == 0


def test_direct_full_properties_and_scoped_receipt():
    rows = parse_direct(read("direct/units-unknown-version.txt"))
    first, second = rows
    assert (first.unit, first.active_state, first.sub_state, first.result) == (
        "job-a.service",
        "active",
        "running",
        "success",
    )
    assert (first.exec_main_status, first.exec_main_code) == (0, "exited")
    assert first.started_at == datetime.fromtimestamp(100, timezone.utc) and first.ended_at is None
    assert first.invocation_id == "1234567890abcdef1234567890abcdef"
    assert second.exec_main_status == 2 and second.ended_at == datetime.fromtimestamp(110, timezone.utc)
    receipts = parse_exit_receipts(read("direct/receipts-unknown-version.txt")).executions
    obs = observe_direct_job("missing.service", (), (receipts[0],), NOW)
    assert classify("direct", obs[0][2]).outcome == "succeeded"


def test_recorded_torque_fields_and_incomplete_snapshot():
    (row,) = parse_qstat(read("torque/capture-3-unknown-version.txt"))
    assert row.job_id == "7804058[4].login1.cluster1.example.edu"
    assert (row.index, row.state, row.queue, row.node_list) == (4, "R", "general", "node001/46-49")
    assert row.started_at == datetime(2026, 10, 5, 5, 5, 47, tzinfo=timezone.utc)
    with pytest.raises(SchedulerOutputError):
        parse_qstat("<Data><Job><Job_Id>1.x</Job_Id><job_state>R</job_state></Job>")


def test_scheduler_parse_errors():
    from rrun.model.parsers.slurm import expand_array_spec

    for fn, text in [
        (parse_squeue, "1|RUNNING|None|-1"),
        (parse_sacct, "bad"),
        (parse_qstat, "<Data>garbage</Data>"),
        (parse_direct, "Id=job-a.service\nActiveState=active\nExecMainStatus=no"),
    ]:
        with pytest.raises(SchedulerOutputError):
            fn(text)
    assert expand_array_spec("[1-5:2,8%2]") == (1, 3, 5, 8)
    with pytest.raises(SchedulerOutputError):
        expand_array_spec("1-1000000", limit=100)


def test_individual_documents_in_multi_document_captures():
    import re

    for number in (2, 4):
        documents = re.findall(r"<Data>.*?</Data>", read(f"torque/capture-{number}-unknown-version.txt"), re.S)
        assert len(documents) == 2
        rows = [parse_qstat(doc)[0] for doc in documents]
        assert [(r.index, r.state, r.node_list) for r in rows] == [
            (2, "R", "node001/38-41"),
            (3, "R", "node001/42-45"),
        ]


def test_attempt_start_rejects_old_scheduler_completion():
    accounting = parse_sacct("10|10|COMPLETED|0:0|100|101|105|node001|1|4|1\n")
    receipt = ExitReceipt("10", None, 1, 1, datetime.fromtimestamp(110, timezone.utc))
    evidence = observe_slurm_job("10", (), accounting, (receipt,), NOW)[0][2]
    assert evidence.scheduler_state is None
    assert classify("slurm", evidence).outcome == "failed"


def test_array_ranges_respect_requested_task():
    queue = parse_squeue("20_[0-3]|PENDING|Resources\n")
    obs = observe_slurm_job("20_2", queue, parse_sacct(""), (), NOW)
    assert [(index, evidence.scheduler_state) for index, _, evidence in obs] == [(2, "PENDING")]


def test_accounting_connection_failure_is_unavailable():
    accounting = parse_sacct("sacct: error: failed to open persistent connection: connection timed out")
    assert not accounting.available and not accounting.jobs
