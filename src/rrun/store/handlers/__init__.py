# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store operation handler registry."""

from rrun.store.handlers.observe import (
    apply as observe_apply,
    jobs as observe_jobs,
    last as observe_last,
    lock as observe_lock,
)
from rrun.store.handlers.kinds import effective as effective_kinds
from rrun.store.handlers.manifests import put as put_manifest
from rrun.store.handlers.seals import record as record_seal
from rrun.store.handlers.retrievals import record as record_retrieval
from rrun.store.handlers.projects import register as register_project
from rrun.store.handlers.replay import close as close_replay, status as replay_status
from rrun.store.handlers import reads, actions, events, notify, transfers
from rrun.store.handlers.report import read as read_report
from rrun.store.handlers.runs import resolve as resolve_run
from rrun.store.handlers.stats import project_get, stats as store_stats
from rrun.store.handlers.takeover import takeover as takeover_run
from rrun.store.handlers.ownership import check as require_run_owner
from rrun.store.handlers import clean, manifest_release, reconcile, resubmit, submission


READ_HANDLERS = {
    "transfer.open": transfers.read,
    "notify.pending": notify.pending,
    "store.hello": None,
    "run.resolve": resolve_run,
    "run.submission": submission.read,
    "runs.list": reads.list_runs,
    "run.show": reads.show,
    "run.report": read_report,
    "run.jobs": reads.jobs,
    "run.events": reads.events,
    "events.since": events.since,
    "run.manifest": reads.manifest,
    "runs.summary": reads.summary,
    "observe.last": observe_last,
    "observe.jobs": observe_jobs,
    "reconcile.runs": clean.reconcile_runs,
    "reconcile.receipt_status": reconcile.receipt_status,
    "clean.context": clean.context,
    "clean.check": clean.check,
    "store.stats": store_stats,
    "project.get": project_get,
    "kinds.effective": effective_kinds,
    "replay.status": replay_status,
    "manifest.release_check": manifest_release.check,
}
WRITE_HANDLERS = {
    "transfer.request": transfers.request,
    "transfer.attempt": transfers.attempt,
    "transfer.final": transfers.final,
    "transfer.takeover": transfers.takeover,
    "notify.claim": notify.claim,
    "notify.record": notify.record,
    "observe.apply": observe_apply,
    "project.register": register_project,
    "manifest.put": put_manifest,
    "manifest.release": manifest_release.release,
    "seal.record": record_seal,
    "retrieval.record": record_retrieval,
    "reconcile.seal": reconcile.record_receipt,
    "reconcile.seal_job": reconcile.register_seal_job,
    "reconcile.cleanup": clean.reconcile_scratch,
    "clean.begin": clean.begin,
    "clean.verify": clean.verify,
    "clean.finish": clean.finish,
    "replay.close": close_replay,
    "run.takeover": takeover_run,
    "run.require_owner": require_run_owner,
    "run.note": actions.note,
    "run.pin": actions.pin,
    "run.unpin": actions.unpin,
    "run.abandon": actions.abandon,
    "run.not_needed": actions.not_needed,
    "run.cancel": actions.cancel,
    "run.alter": actions.alter,
    "run.register": submission.register,
    "run.staged": clean.stage_run,
    "run.placed": submission.placed,
    "run.rundir": submission.rundir,
    "run.submitted": submission.submitted,
    "run.submit_unknown": submission.unknown,
    "resubmit.register": resubmit.register,
    "resubmit.record": resubmit.record,
}


LEASE_HANDLERS = {"observe.lock": observe_lock}


__all__ = ["READ_HANDLERS", "WRITE_HANDLERS", "LEASE_HANDLERS"]
