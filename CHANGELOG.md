# Changelog

## 0.1.2 — 2026-12-11

- Waiting through `rrun mcp`: a `wait` that fails with an error, such as an unknown site, now ends its waiter record with that error, so a repeated `wait` reports the error instead of a deadline. A stale waiter inside the MCP server is ended instead of killed, and `rrun watch stop` ends such a waiter without signalling the server; before, either could terminate the MCP server.

## 0.1.1 — 2026-12-10

- Waiting: a detached `wait` with a short `--poll` is no longer judged stale and killed by an identical `wait` while it is still starting; a live waiter now counts as hung only after three polls or 30 seconds, whichever is longer.
- Install: the README installs a GitHub tag directly with pip; uv cannot fetch from the repository's SHA-256 objects.
- Tests: the SSH loop test no longer requires `TMPDIR` to be set, which GitHub's hosted Linux runner leaves unset, the follower deadline test allows for a slow leader under load, and the site-run harness derives a valid project key from any temporary directory name.

## 0.1.0 — 2026-12-10

- Recording and submitting: register projects and runs, snapshot committed code, and submit jobs, arrays, and dependencies to Slurm, Torque, or a direct runner. Resume interrupted submissions without submitting a second job.
- Observation and waiting: inspect runs, jobs, queues, logs, resources, and output manifests; reconcile scheduler and receipt evidence; wait for a verdict or follow events.
- Retrieval and cleanup: verify and fetch sealed output, including selected files; plan and apply cleanup with safeguards for active jobs, retrieval, and off-disk copies.
- Store operations: back up and restore the ledger, replay client writes after restoration, prune eligible records, and print service units for scheduled maintenance.
- Programs for scripts and agents: use JSON envelopes and exit codes, follow the event stream, deliver notifications, generate an HTML run report, and access ledger tools over MCP.
- HopCopy: use HopCopy for large snapshots and retrievals, resume interrupted transfers, and verify receipts against the ledger's manifest.

### Scheduler versions

Each shipped driver completed one production-shaped run from submit through cleanup on a real site on 2026-12-07:

- Slurm: Slurm 21.08.5 (slurm-wlm), site Python 3.10.12.
- Torque: Torque 6.1.3, site Python 3.14.10.
- Direct: systemd 257 user units, Python 3.12.2.
