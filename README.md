# ResearchRunLedger

ResearchRunLedger (`rrun`) records what ran on a research computing site, where it ran, what evidence supports the outcome, and which outputs still need collecting. It stages verified Git snapshots, submits jobs, follows them to a verdict, retrieves sealed outputs and checks when site data can be removed. Slurm, Torque and direct jobs in Linux systemd user units are supported.

One user can keep the default SQLite ledger on a workstation or access it over SSH. A project can bind to its own ledger on that same home machine or in its project tree. Your project decides when to start downstream work and which results to accept. `rrun` sends its endpoint code over SSH when needed.

## Install

On Linux or macOS, use Python 3.11 or newer. Install from [PyPI](https://pypi.org/project/research-run-ledger/) with [uv](https://docs.astral.sh/uv/), which puts `rrun` on your `PATH` in its own environment:

```bash
uv tool install research-run-ledger
```

Or with pip:

```bash
python -m pip install research-run-ledger
```

Each [release](https://github.com/flin2/research-run-ledger/releases) is also tagged on GitHub and carries the wheel and source distribution. The repository uses SHA-256 object IDs, so installing a tag directly needs pip and Git 2.41 or newer, `python -m pip install "git+https://github.com/flin2/research-run-ledger@v0.1.0"`; uv cannot fetch from SHA-256 repositories.

## A run in five commands

From the configured Git project in the [quick start](https://github.com/flin2/research-run-ledger/blob/main/docs/quickstart.md), submit a spec, wait for a verdict, fetch the outputs, inspect the record and see what cleanup requires.

```bash
rrun submit run.toml
rrun wait ./hello
rrun fetch ./hello
rrun show ./hello
rrun clean ./hello --plan
```

## File transfers

`rrun` has a built-in verified copy for staging snapshots and fetching outputs. To use optional HopCopy for large payloads, set `[transfer] command = ["hopcopy"]` in the workstation configuration and `[transfer] direct_max_bytes` in the site file. Payloads above that limit go through HopCopy with its own configuration. The ledger checks HopCopy's receipt against its manifest before accepting the copy. A site with [several accounts](https://github.com/flin2/research-run-ledger/blob/main/docs/sites.md#several-accounts) needs a `transfer_site` for each further account.

## More documentation

- [Runs](https://github.com/flin2/research-run-ledger/blob/main/docs/runs.md) for the keys of a spec, what a payload finds and what is kept.
- [Site files](https://github.com/flin2/research-run-ledger/blob/main/docs/sites.md) for storage, scratch, caches, several accounts and every setting of a site.
- [Project ledgers](https://github.com/flin2/research-run-ledger/blob/main/docs/ledgers.md) for choosing a ledger, backup and handover between workstations.
- [Configuration and spec examples](https://github.com/flin2/research-run-ledger/tree/main/docs/examples) for Slurm, Torque and direct jobs, plus workstation settings for a local or remote store, transfer commands and notification hooks.
- [Guide for scripts and agents](https://github.com/flin2/research-run-ledger/blob/main/docs/agents.md) for choosing commands, following events and interpreting exit codes.
- [Scheduler driver interface](https://github.com/flin2/research-run-ledger/blob/main/docs/drivers.md) for adding a driver.
- [Shared conventions](https://github.com/flin2/research-run-ledger/blob/main/docs/conventions.md) for configuration, output and exit codes.
