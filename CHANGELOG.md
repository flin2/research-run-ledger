# Changelog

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
