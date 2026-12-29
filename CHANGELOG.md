# Changelog

## 0.3.1 — 2026-12-28

The first version on PyPI after 0.2.0. Version 0.3.0 has a tag on GitHub but is not on PyPI: one of its tests failed on a slow macOS machine. The program is the same as in 0.3.0, so read [0.3.0](#030--2026-12-28) for what is new and what to do before you upgrade.

- The tests now let the seal job end before they clean a run.
- The quickstart says what to do when `clean` refuses because the seal job was still ending.

## 0.3.0 — 2026-12-28

New:

- [Runs](docs/runs.md) and [site files](docs/sites.md) describe the spec, the payload and every table of a site file.
- A site file and a spec can set variables for the payload in `[env]`. `logs/JOB.ATTEMPT.env` lists what each attempt got.
- The resources `exclude_nodes` and `only_nodes` choose Slurm nodes.
- Scratch can be in the run folder (`$DIR_RUN/scratch/tmp`) or on the node (`scratch = "node"`). In a scratch place, each project has a folder of its own, and the run folder has a link to the attempt's folder there.
- A site can declare cache places. The payload finds the project's folder as `DIR_CACHE`.
- A run can ask for free scratch space with `min_free`. A site can require it on some places and can give a command that reports a quota.
- A project can set defaults for `scratch`, `cache` and `min_free`.
- With `storage.machine`, each scratch folder carries a record of who owns it.
- A spec can record what a run is made from in `[pins]`, and the run it stands in for with `replaces`. `DIR_RUN/run.json` tells a payload which run it is part of.
- `project init` and `ledger init` choose among the default ledger, a ledger of the project's own and another project's. The choice can be changed, and `new_projects = "own"` gives each new project its own ledger.
- `[[actor.tool]]` in `config.toml` names the session of an agent or tool.
- One site can list further accounts of one person in `[[account]]`. The accounts work in one folder and share its code snapshots, and `account` or `--account` chooses one for a run. See [several accounts](docs/sites.md#several-accounts).
- `--help` of `submit`, `resubmit`, `clean` and `site check` says what each option does.

For those who upgrade:

- Upgrade every workstation, the store's home machine and the installations that scripts use before a project file or a site file [uses a new key](docs/sites.md#new-keys-and-older-installations). `project init` now writes `name = "default"` under `[ledger]`, which 0.2.0 refuses.
- A payload now also gets `HOME`, `USER`, `LOGNAME`, `SHELL`, `PATH` and the scheduler's and GPU variables of its job. It still does not inherit your shell's environment.
- A site file with a scratch place named `node` is refused: the name now means the node's own disk. Rename the place.
- The project's folder in a scratch place or in node scratch must belong to the account that runs the job. Two people with the same project key need different places, for example with `$USER` in the path.
- `--actor` no longer replaces `RRUN_ACTOR` as a whole: the two combine item by item.
- The payload check reads a script as a whole. It allows writes to `DIR_OUTPUT`, `DIR_CHECKPOINT` and `DIR_CACHE`, follows a variable that is assigned once and reports nothing that it cannot tell from the text. It can also report a write that it passed over before. A `--waive` that no longer matches a finding is refused: remove it.

Repaired:

- Abandoning a run no longer releases a checkpoint that its jobs may still read.
- An abandoned run whose job ran no longer stays on the site for good. `clean` refuses while a job of it may still start or run. After that, `reconcile` records its seal and removes its scratch, and it can be cleaned.
- A site whose `hostnames` pattern has capitals is no longer refused after the login, by commands such as `reconcile`, `wait` and `clean`.
- `submit` and `submit --dry-run` refuse a run that finds neither a scratch place nor node scratch. Before, `submit` recorded a run that could never start.
- The message of `takeover_required` names the owner in words.
- `clean` is no longer blocked for good by links in scratch, by scratch that was never created or is already gone, or by a job killed right after it created its folder.
- A job now removes read-only folders in its scratch.
- `clean` no longer runs out of file descriptors on a run with hundreds of tasks.
- `clean` no longer reports success when a shared scratch place is not mounted.
- A retry gets its own `RUN_CPUS`.
- Recovery of node scratch without a recorded job ID no longer blocks `clean`.
- A run from another commit with the same files is no longer refused.
- After `ledger unbind`, a command in an older checkout that still names the ledger no longer makes `submit` refuse the current one.
- A changed site file no longer strands the node scratch of earlier runs.
- Scratch left by a job that was preempted, or lost with its node, no longer blocks `clean` for good. `reconcile` removes it once the node is up again.
- A retry whose reply was lost no longer leaves the run stuck. If the scheduler does not know the retry, `resubmit` records it as unknown, and the run can be abandoned.
- A `resubmit` that is refused at the site no longer reopens the run.
- One run that cannot be settled, such as one whose folder is gone, no longer stops `reconcile` for the other runs of its site. `reconcile` names it and ends as `incomplete`.

## 0.2.0 — 2026-12-11

- Projects can bind to a managed ledger on the store home machine or keep a ledger in the project tree. Projects can also share a ledger. Earlier runs stay in the default ledger. In a bound project, saved-state reads can find runs in both ledgers. Commands that act on a run select one ledger.
- A ledger in a synced project requires one active workstation at a time and a [quiet handover](docs/ledgers.md#hand-over-a-synced-ledger). Let sync finish at both ends and check for SQLite sidecars before opening the received ledger. Local checks can flag a missing acknowledged write, an unexpected database file or SQLite damage. Sync can silently lose writes, and `rrun` cannot merge copies that diverged.
- Upgrade every workstation and the store home machine together, including the installations used by scripts. New run names have 12 random hexadecimal characters and require the updated client and home store. This release still reads the six-character names and the legacy `rrun-project.toml`. New project files are written to `.rrun/project.toml`.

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
