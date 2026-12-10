# Guidance for agents and scripts

Read the saved state before acting: use `rrun ls` to find runs and `rrun show` to inspect a run, its evidence and next step. Use `rrun job`, `rrun tasks` or `rrun queue` for a current observation, and `rrun wait` instead of a hand-written polling loop. Use `rrun guard` to classify a proposed shell command.

Use `rrun submit --dry-run` to review the plan before submission and `rrun submit` to stage and record it. If submission is uncertain, follow its recovery instruction rather than submitting again. Use `rrun fetch` to retrieve sealed outputs and verify them; check a partial retrieval's disposition before proceeding. Use `rrun clean --plan` to inspect targets and blockers, then `rrun clean` when eligible. Actions on a run owned by another session require `--takeover REASON`; record a meaningful reason.

Use `rrun reconcile` to bring saved state up to date with the sites, read seals and recover what a run left behind; `rrun wait` does the same for the runs it waits on. Use `rrun resubmit RUN --failed` to retry failed tasks, `rrun cancel RUN --reason TEXT` to stop a run's jobs and `rrun abandon RUN --reason TEXT` to end a run that will never be resolved. A program that follows changes uses `rrun events --since CURSOR --follow` and keeps the cursor from the final envelope to resume.

Use `rrun repair spool` to inspect spooled writes and resolve entries that cannot be acknowledged. Use `rrun repair replay` to review replay and close it with a reason when appropriate. Use `rrun repair not-needed` with a reason to record that retrieval is not needed.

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
