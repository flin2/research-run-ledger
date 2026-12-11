# Guidance for agents and scripts

Read the saved state before acting: use `rrun ls` to find runs and `rrun show` to inspect a run, its evidence and next step. Use `rrun job`, `rrun tasks` or `rrun queue` for a current observation, and `rrun wait` instead of a hand-written polling loop. Use `rrun guard` to classify a proposed shell command.

Use `rrun submit --dry-run` to review the plan before submission and `rrun submit` to stage and record it. If submission is uncertain, follow its recovery instruction rather than submitting again. Use `rrun fetch` to retrieve sealed outputs and verify them; check a partial retrieval's disposition before proceeding. Use `rrun clean --plan` to inspect targets and blockers, then `rrun clean` when eligible. Actions on a run owned by another session require `--takeover REASON`; record a meaningful reason.

Use `rrun reconcile` to bring saved state up to date with the sites, read seals and recover what a run left behind; `rrun wait` does the same for the runs it waits on. Use `rrun resubmit RUN --failed` to retry failed tasks, `rrun cancel RUN --reason TEXT` to stop a run's jobs and `rrun abandon RUN --reason TEXT` to end a run that will never be resolved. A program that follows changes uses `rrun events --since CURSOR --follow` and keeps the cursor from the final envelope to resume.

Use `rrun repair spool` to inspect spooled writes and resolve entries that cannot be acknowledged. Use `rrun repair replay` to review replay and close it with a reason when appropriate. Use `rrun repair not-needed` with a reason to record that retrieval is not needed.

## Project ledgers

Use `rrun config show` to identify the ledger, store ID and source of the selection. In a bound project, `rrun ls`, `rrun summary`, `rrun show` and `rrun report` can find runs in the project and default ledgers. Keep the ledger with the run ID when following up. Commands that act on a run use one ledger, so select it with `--ledger NAME`, its full `NAME-ID`, or `--ledger default` for a run in the default ledger. MCP tools also take a `ledger` input. Keep event cursors and repair commands scoped to one ledger.

Use a synced project ledger from one workstation at a time. On handover, stop its scheduled commands and local waiters with `rrun watch stop WATCH_ID`, let commands drain, and check for a settled row with `rrun ledger ls --json`. Wait for sync at both ends, then use a file listing on the receiver to confirm `store.sqlite3-wal` and `store.sqlite3-shm` are absent before opening the ledger with `rrun` or SQLite. Check the receiver's row for `"settled": true` and `"wal_folded": false`. If either sidecar arrived or the receiver folded a WAL, stop, pause sync and preserve both ledger copies and local journals. Compare with the settled sender before completing sync, or restore a verified backup.

If a write reports `ledger_diverged` or `ledger_conflict`, stop and preserve the copies. Deciding to accept a divergent ledger can set aside unapplied writes and leave runs absent from the record.

## Exit classes

- `done` (0): The operation completed; no follow-up is required.
- `failed` (1): Change the cause before starting again.
- `usage` (2): Fix the command or configuration.
- `refused` (3): Meet the named condition before trying again.
- `unreachable` (4): Apply the named fix, then retry or resume.
- `unknown` (5): Do not repeat the action; use the named reconciliation command.
- `incomplete` (6): The result stands; run the named follow-up.
- `deadline` (7): The work continues; wait again.
- `internal` (9): Report the defect.
- `interrupted` (130 or 143): Resume by ID.
