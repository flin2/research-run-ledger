# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Registry for stable ledger error codes and their recovery information."""

from dataclasses import dataclass

from rrun.common.output import ToolError


DONE = 0
FAILED = 1
USAGE = 2
REFUSED = 3
UNREACHABLE = 4
UNKNOWN = 5
INCOMPLETE = 6
DEADLINE = 7
INTERNAL = 9

EXIT_CLASSES = {
    "done": DONE,
    "failed": FAILED,
    "usage": USAGE,
    "refused": REFUSED,
    "unreachable": UNREACHABLE,
    "unknown": UNKNOWN,
    "incomplete": INCOMPLETE,
    "deadline": DEADLINE,
    "internal": INTERNAL,
}


@dataclass(frozen=True)
class ErrorCode:
    """Immutable metadata for one stable error code."""

    name: str
    exit_class: int
    retry: bool
    fix: str


_CODES: dict[str, ErrorCode] = {}


def register(name: str, exit_class: int, retry: bool = False, fix: str = "") -> ErrorCode:
    """Register one code, refusing duplicates and unknown exit classes."""
    if not name:
        raise ValueError("error code name must not be empty")
    if name in _CODES:
        raise ValueError("error code {!r} is already registered".format(name))
    if exit_class not in EXIT_CLASSES.values():
        raise ValueError("unknown exit class {!r}".format(exit_class))
    record = ErrorCode(name, exit_class, retry, fix)
    _CODES[name] = record
    return record


# transfer/caller
register("transfer_elsewhere", REFUSED, fix="pass --takeover REASON to start a new transfer")
register("transfer_paths_differ", REFUSED, fix="pass --takeover REASON")
register("transfer_contract_unsupported", REFUSED, fix="configure a transfer command with a supported contract version")
register("transfer_command_unreachable", UNREACHABLE, retry=True, fix="check transfer.command in config.toml")
register("transfer_reply_unknown", UNKNOWN, retry=True, fix="retry the ledger command from the issuing profile")
register("transfer_selection_unsupported", REFUSED, fix="use the built-in mover within the configured site limit")


# transfer/mover
register("transfer_verification_failed", FAILED, fix="inspect the copied paths and the frozen site identity")
register("transfer_takeover_invalid", USAGE, fix="pass --takeover with a nonempty reason")


# store-ops/retention
register("retention_store_not_local", REFUSED)


# core/identifiers
register("invalid_project_key", USAGE, fix="rrun project init --key KEY")
register("project_exists", REFUSED, fix="rrun project init")
register("project_not_found", USAGE, fix="rrun project init")
register("project_file_invalid", USAGE)
register("run_not_found", USAGE, fix="rrun ls")
register("ambiguous_handle", USAGE, fix="rrun ls")
register("manifest_unsupported_entry", REFUSED)
register("manifest_unreadable", REFUSED, retry=True, fix="")
register("manifest_invalid", INTERNAL)


# loop/seal
register("seal_tree_changed", REFUSED, retry=True, fix="wait for writers to stop and seal again")
register("seal_manifest_conflict", REFUSED, fix="inspect the existing manifest in the run directory")
register("seal_jobs_active", REFUSED, retry=True, fix="wait for payload jobs to stop")
register("seal_manifest_mismatch", REFUSED, fix="inspect the manifest and repeat the seal")


# loop/launcher
register("launch_json_invalid", REFUSED)


# loop/snapshot
register("repository_not_found", REFUSED, fix="select a committed Git repository")
register("repository_unclean", REFUSED, fix="commit or discard tracked changes")
register("with_path_invalid", REFUSED, fix="choose distinct repositories within the checkout parent")
register("submodule_unsupported", REFUSED, fix="remove submodules from the committed tree")
register("snapshot_unsafe_entry", REFUSED, fix="remove unsafe entries from the committed tree")


# loop/builtin-copy
register("transfer_needed", REFUSED, fix="configure transfer.command or adjust transfer.direct_max_bytes")
register("root_claimed", REFUSED, fix="choose a different storage.root for this store")
register("snapshot_damaged", REFUSED, fix="inspect the snapshot and choose a new run root")
register("snapshot_mismatch", REFUSED, fix="repeat the copy and inspect the source")
register("staging_invalid", REFUSED, fix="inspect the staging directory and its owner record")
register("transfer_unavailable", REFUSED, fix="use a built-in copy within the configured site limit")
register("archive_invalid", REFUSED, fix="inspect the source paths and repeat the copy")
register("retrieval_mismatch", REFUSED, fix="inspect the sealed run and repeat the retrieval")
register("destination_exists", REFUSED, fix="choose a different retrieval destination")
register("copy_failed", UNREACHABLE, retry=True, fix="check the connection and retry the copy")


# loop/fetch
register("fetch_empty", REFUSED, fix="choose a pattern matching sealed output or logs")
register("fetch_pattern_invalid", USAGE, fix="use a relative pattern without parent components")
register("fetch_not_sealed", REFUSED, fix="rrun wait RUN")
register("fetch_wrong_project", REFUSED, fix="run fetch from a checkout of the run's project")
register("fetch_rest_invalid", USAGE, fix="supply --only with --rest")
register("fetch_seal_changed", REFUSED, retry=True, fix="retry rrun fetch RUN")
register("fetch_verification_failed", FAILED, fix="inspect the sealed run and retry rrun fetch RUN")
register("fetch_partial", INCOMPLETE, fix="rrun fetch RUN")
register("card_invalid", USAGE, fix="choose a valid run-card.json")


# loop/submit-plan
register("payload_invalid", REFUSED, fix="include readable entry scripts in the committed snapshot")
register("waiver_invalid", USAGE, fix="supply a matching --waive CHECK[:PATH]=REASON")
register("payload_findings", REFUSED, fix="fix the findings or waive each with --waive CHECK[:PATH]=REASON")
register("expect_required", REFUSED, fix="supply --expect or choose a kind that permits no expectations")
register("resource_unsupported", REFUSED, fix="remove or change the resource for this scheduler")
register("spec_invalid", USAGE, fix="correct the submission spec or flags")


# loop/project-handles
register("invalid_handle", USAGE)


# core/schema
register(
    "protocol_mismatch",
    USAGE,
    fix="upgrade rrun so both ends speak the same protocol",
)
register("bad_request", USAGE)
register("dependency_missing", INCOMPLETE, retry=True)
register("maintenance", UNREACHABLE, retry=True)
register("store_busy", UNREACHABLE, retry=True)
register("internal", INTERNAL)
register("request_reply_expired", REFUSED)
register("project_key_taken", REFUSED, fix="rrun project init --key NEW")
register("manifest_digest_mismatch", REFUSED)
register("store_schema_newer", USAGE)
register("store_schema_older", USAGE)
register("run_not_registered", REFUSED)


# core/client
register(
    "write_spooled",
    INCOMPLETE,
    retry=True,
    fix="the next rrun command flushes it; rrun repair spool lists it",
)
register("store_unreachable", UNREACHABLE, retry=True)
register("store_operation_unknown", USAGE)
register("store_too_old", REFUSED, fix="upgrade rrun on the store's home machine")
register("busy", REFUSED, retry=True)


# core/cli
register("store_not_local", USAGE)
register("ledger_missing", REFUSED, fix="check the ledger location and its store database")
register("ledger_mismatch", REFUSED, fix="restore the expected ledger database before retrying")
register(
    "ledger_diverged",
    REFUSED,
    fix="restore the expected ledger or run rrun repair diverged --accept --reason REASON",
)
register(
    "ledger_conflict",
    REFUSED,
    fix="review the ledger directory, set aside any conflict copies, or restore a verified backup",
)
register("project_bound", REFUSED)
register("spool_entry_not_found", USAGE)
register("replay_incomplete", INCOMPLETE, retry=True)
register("replay_window_changed", REFUSED, fix="rrun repair replay")


# core/replay
register("replay_out_of_order", INCOMPLETE, retry=True)
register("replay_window_closed", REFUSED)
register("replay_window_open", REFUSED)
register("install_source_invalid", REFUSED)


# core/gate
register(
    "client_host_mismatch",
    REFUSED,
    fix="check the identities in the rrun state directory and review pending writes with rrun repair spool",
)
register("sqlite_too_old", USAGE, fix="upgrade the store's SQLite library to 3.37.0 or newer")
register("replay_refused", REFUSED, fix="review the refusals, then run rrun repair replay --close --reason TEXT")


# inspect/drivers
register("driver_unknown", USAGE, fix="check scheduler.driver in the site file")
register("driver_capability_missing", REFUSED)


# inspect/observer
register("reconcile_busy", REFUSED, retry=True)
register("reconcile_lock_lost", REFUSED, retry=True)


# inspect/observe-commands
register("path_outside_run", REFUSED)
register("file_too_large", REFUSED)
register("file_unavailable", REFUSED)
register("file_not_found", REFUSED)
register("listing_too_large", REFUSED)
register("log_missing", REFUSED)
register("run_directory_missing", REFUSED)
register("scheduler_down", UNREACHABLE, retry=True)
register("site_check_failed", INCOMPLETE)
register("capacity_incomplete", INCOMPLETE, retry=True)


# inspect/wait
register("watch_not_found", USAGE, fix="rrun watch ls")
register("watch_busy", REFUSED, retry=True)
register("wait_stopped", FAILED)
register("wait_failed", FAILED)
register("wait_unreachable", UNREACHABLE, retry=True)
register("wait_unknown", UNKNOWN)
register("wait_deadline", DEADLINE, retry=True)


# inspect/reads


# loop/submit
register("storage_resolution_failed", REFUSED, fix="check the site storage paths or resolver")
register("interpreter_unavailable", REFUSED, fix="configure a visible Python interpreter in the site file")
register("snapshot_changed", REFUSED, fix="restore the registered commits or use the original checkout")
register("submit_identity_changed", REFUSED, fix="connect using the account and host patterns frozen for the run")
register("submit_driver_changed", REFUSED, fix="restore the original scheduler driver in the site file")
register("submit_intent_conflict", REFUSED, fix="inspect the run directory and its frozen intent")
register("run_directory_exists", REFUSED, fix="inspect the run directory and choose an unused run ID")
register("submit_token_claimed", REFUSED, fix="use submit --resume RUN to reconcile the existing token")
register("checkpoint_unavailable", REFUSED, fix="choose a present checkpoint on the same site and run root")
register("submit_unknown", UNKNOWN, fix="inspect scheduler records and resume once the submission can be identified")
register("submit_rejected", FAILED, fix="check the scheduler message and submit a corrected run")


# loop/actions resubmit
register("resubmit_unknown", UNKNOWN, fix="rrun resubmit RUN --failed")
register("resubmit_rejected", FAILED, fix="reconcile the run and retry with corrected resources")
register("resubmit_launch", REFUSED, fix="submit the run before retrying")
register("resubmit_abandoned", REFUSED, fix="submit a new run")
register("resubmit_cleaned", REFUSED, fix="restore the run data before retrying")
register("resubmit_active", REFUSED, retry=True, fix="wait until every run job is terminal")
register("resubmit_unsealed", REFUSED, fix="rrun reconcile")
register("resubmit_nothing_failed", REFUSED, fix="inspect the current task outcomes")


# loop/actions run-actions
register("exec_failed", FAILED, fix="inspect the remote command output")
register("exec_in_job_unsupported", REFUSED, fix="run on the site without --in-job")
register("exec_job_unavailable", REFUSED, fix="choose one running allocation with --task IDX for an array")
register("cancel_failed", FAILED, fix="check the scheduler response and observe the run before retrying")
register("alter_unsupported", REFUSED, fix="check the site's supported scheduler changes")
register("alter_dependency", REFUSED, fix="specify another submitted run on the same site and account")
register("action_site_mismatch", REFUSED, fix="restore the site identity recorded at submission")
register("scheduler_job_id_invalid", REFUSED, fix="inspect the recorded scheduler job ID")
register("takeover_required", REFUSED, fix="pass --takeover REASON")
register("pin_unavailable", REFUSED, fix="inspect the run data state")
register("abandon_jobs_active", REFUSED, fix="rrun cancel RUN")
register("repair_not_sealed", REFUSED, fix="wait for the outputs to be sealed")


# loop/reconcile
register("reconcile_incomplete", INCOMPLETE, retry=True, fix="check the site reason and retry rrun reconcile")
register("seal_receipt_unavailable", REFUSED, fix="inspect the seal receipt and manifest in the run state directory")


# loop/clean
register("clean_attestation_unavailable", REFUSED, fix="omit --attest-stopped on this site")
register("clean_writers_active", REFUSED, retry=True, fix="wait for writers to stop and reconcile scratch")
register("clean_outputs_open", REFUSED, fix="seal the run outputs")
register("clean_discard_unsealed_unavailable", REFUSED, fix="omit --discard-unsealed")
register("clean_not_retrieved", REFUSED, fix="fetch the current seal or mark it not needed")
register("clean_manifest_on_store", REFUSED, fix="retain the sealed manifest on another host")
register(
    "clean_checkpoint_held",
    REFUSED,
    fix="wait for the dependent runs to end; an abandoned one holds until the scheduler no longer has its jobs",
)
register("clean_pinned", REFUSED, fix="unpin the run")
register("clean_site_data_unavailable", REFUSED, fix="inspect the site data state")
register("clean_refused", REFUSED, fix="resolve the listed cleanup blockers and retry")
register("clean_plan_changed", REFUSED, retry=True, fix="review a fresh clean --plan and retry")
register("clean_target_unsafe", REFUSED, fix="inspect the cleanup target and site evidence")


# programs/guard
register("guard_blocked", REFUSED)


# programs/report
register("report_output_exists", REFUSED, fix="choose a new output path")
register("report_output_failed", FAILED, fix="check the output path and permissions")


# store-ops/restore
register("replay_previously_skipped", REFUSED, fix="review the earlier replay close and its lost writes")
register("restore_store_not_local", USAGE)
register("restore_failed", REFUSED)


# store-ops/backup
register("backup_store_not_local", USAGE, fix="run backup on the machine that holds the store")
register("backup_failed", INCOMPLETE, retry=True, fix="check the backup target and retry rrun backup create")


def lookup(name: str) -> ErrorCode:
    """Return a registered code or raise KeyError."""
    return _CODES[name]


class LedgerError(Exception):
    """An exception tied to a registered code and its recovery metadata."""

    def __init__(self, code: str, message: str, *, fix: str | None = None, **details: object) -> None:
        record = lookup(code)
        super().__init__(message)
        self.code = record.name
        self.record = record
        self.exit_class = record.exit_class
        self.retry = record.retry
        self.fix = record.fix if fix is None else fix
        self.message = message
        self.details = details


def to_tool_error(exc: LedgerError) -> ToolError:
    """Translate a ledger error into the shared command output contract."""
    exit_class = next(name for name, code in EXIT_CLASSES.items() if code == exc.exit_class)
    return ToolError(
        exc.code,
        exc.message,
        exit_class=exit_class,
        retry=exc.retry,
        fix=exc.fix or None,
        result=exc.details.get("result"),
    )
