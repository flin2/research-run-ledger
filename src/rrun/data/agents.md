# Guidance for agents and scripts

Read the saved state before acting: use `rrun ls` to find runs and `rrun show` to inspect a run, its evidence and next step. Use `rrun job`, `rrun tasks` or `rrun queue` for a current observation, and `rrun wait` instead of a hand-written polling loop. Use `rrun guard` to classify a proposed shell command. [Runs](runs.md) says what to write in a spec and what a payload finds. [Site files](sites.md) says where its files go.

Use `rrun submit --dry-run` to review the plan before submission and `rrun submit` to stage and record it. If submission is uncertain, follow its recovery instruction rather than submitting again. Use `rrun fetch` to retrieve sealed outputs and verify them; check a partial retrieval's disposition before proceeding. Use `rrun clean --plan` to inspect targets and blockers, then `rrun clean` when eligible.

Use `rrun reconcile` to bring saved state up to date with the sites, read seals and recover what a run left behind. `rrun wait` updates the state and reads the seals of the runs it waits on, but removes no [left-over scratch](runs.md#scratch-and-tmpdir). Use `rrun resubmit RUN --failed` to retry failed tasks, `rrun cancel RUN --reason TEXT` to stop a run's jobs and `rrun abandon RUN --reason TEXT` to end a run that will never be resolved. A program that follows changes uses `rrun events --since CURSOR --follow` and keeps the cursor from the final envelope to resume.

Use `rrun repair spool` to inspect spooled writes and resolve entries that cannot be acknowledged. Use `rrun repair replay` to review replay and close it with a reason when appropriate. Use `rrun repair not-needed` with a reason to record that retrieval is not needed.

## Name your session

The ledger records who submitted each run. Actions on a run of another session, `cancel`, `alter`, `exec`, `abandon`, `resubmit` and `clean`, require `--takeover REASON`, which makes your session the run's owner. Give a meaningful reason. `fetch`, `pin`, `unpin`, `note` and `wait` do not require it.

Name your tool and session, or two sessions on one machine can count as the same one. In `config.toml`, name the variable in which each tool puts its session ID. The first entry whose variable is set wins.

```toml
[[actor.tool]]
name = "my-agent"
session_env = "MY_AGENT_SESSION_ID"
```

`RRUN_ACTOR` and `--actor` take items such as `tool=my-agent,session=1234,model=my-model`. An item of `--actor` wins over the same item of `RRUN_ACTOR`, which wins over the detected one. Two callers are the same one when their user, host, tool, session and kind of caller agree; the model does not count.

## Rules to keep

- A payload does [not inherit your environment](runs.md#environment). Set what it needs in `[env]` or in the payload, and keep credentials out of `[env]`.
- Write what must survive to `DIR_OUTPUT`. [Scratch is removed](runs.md#scratch-and-tmpdir).
- [Pin a run](runs.md#runs-that-read-other-runs) before you submit another that reads its `output/`.
- Write [cache entries](runs.md#cache) beside their place and rename them.
- To keep a job away from nodes, use `exclude_nodes`, not [`only_nodes`](runs.md#node-choice).
- A site may list [several accounts](sites.md#several-accounts). A command about a run uses the run's account. `queue`, `job SITE:JOBID` and `capacity` ask the site's own account unless `--account` names another.
- After `rrun abandon`, a job of the run may still run. `clean` refuses until none can, and `reconcile` then records its seal. See [abandoned runs](runs.md#abandoned-runs).

A payload or a script on the site learns which run it is in from [`DIR_RUN/run.json`](runs.md#runjson).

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
