# Site files

A site is one machine or cluster, reached with one account or with [several accounts](#several-accounts) of one person. Its site file, `sites/KEY.toml` in the configuration directory, says how to log in, which scheduler runs jobs and where files go. The configuration directory is `$XDG_CONFIG_HOME/rrun`, or `~/.config/rrun`.

Examples: [Slurm](examples/sites/example-cluster.toml), [Torque](examples/sites/example-torque.toml), [direct jobs on a Linux machine](examples/sites/example-workstation.toml) and [two accounts of one cluster](examples/sites/example-accounts.toml). This one uses more of the tables:

```toml
schema = 1

[site]
key = "cluster1"
user = "alice"
hostnames = ["login*.cluster1.example.edu"]

[scheduler]
driver = "slurm"

[storage]
root = "/group/lab/alice/rrun"
needs_min_free = ["node"]

[storage.scratch]
default = "/scratch/$USER/rrun"

[storage.cache]
shared = "/group/lab/cache"

[env]
LANG = "en_US.UTF-8"

[submit.defaults]
partition = "general"

[capabilities]
process_tracking = "cgroup"
node_scratch = "/local/$USER/rrun"
```

- `schema = 1` is required.
- An unknown key is refused.
- A `[notes]` table is for people. `rrun` does not read it.
- Run [`rrun site check`](#check-a-site) after a change.

## New keys and older installations

Upgrade every workstation, the store's home machine and the installations that scripts use before a site file or a project file uses a new key. An older `rrun` refuses the whole file. A project file with `name = "default"` under `[ledger]`, which [`rrun project init`](ledgers.md#choose-a-ledger) writes, is one such case.

## Tables

### `[site]`

| Key | Default | Meaning |
| --- | --- | --- |
| `key` | required | The file's name without `.toml`: lowercase letters, digits, `_` and `-`. |
| `user` | required | The account. It is checked at every login. With [several accounts](#several-accounts), it is the site's own account. |
| `hostnames` | required | Patterns, such as `login*`, one of which the output of `hostname -f` must match at every login. Case does not count. |
| `title` | `""` | A name for people. |
| `verified` | none | The date on which someone checked the file, such as `2026-11-30`. |

### `[ssh]`

| Key | Default | Meaning |
| --- | --- | --- |
| `alias` | the site key | SSH alias to log in with. `local` runs on this machine without SSH. `[alias]` in `config.toml` replaces it on one workstation, for the site's own account only. |
| `fresh_login` | `false` | `true` does not reuse a shared connection of your SSH configuration. |
| `login_shell` | `false` | `true` runs commands under `bash -l`. |
| `python` | `"python3"` | Python 3.8 or newer on the site. |

### `[scheduler]`

| Key | Default | Meaning |
| --- | --- | --- |
| `driver` | required | `slurm`, `torque`, `direct` or `module:Class` of [another driver](drivers.md). |
| `poll_min_seconds` | `60` | Shortest time between two questions to the scheduler. Within it, the last answer is used again. |

### `[env]`

Variables for every payload on the site, as `NAME = "value"`. A spec's `[env]` wins. The [rules for `[env]`](runs.md#environment) apply.

### `[storage]`

| Key | Default | Meaning |
| --- | --- | --- |
| `root` | required without `resolver` | Folder for run folders and snapshots, on a file system that the login and compute nodes share. |
| `scratch` | none | Table of [scratch places](#scratch), as `name = "path"`. |
| `cache` | none | Table of [cache places](#cache-places), as `name = "path"`. |
| `resolver` | none | A command, as a list, that is run on the site and prints `root`, `scratch` and optionally `cache` as JSON. It replaces those three keys. |
| `machine` | none | A name for this machine, for [owner records](#owner-records) in scratch. |
| `needs_min_free` | none | Scratch places, or `node`, on which a run must set [`min_free`](#free-space). |

A path must be absolute. `~`, `$HOME` and `$USER`, with or without braces, are replaced with the account's.

### `[submit.defaults]`

A value here applies to every job of a spec that does not set the [resource](runs.md#resources).

| Key | Default | Meaning |
| --- | --- | --- |
| `partition` | none | Slurm partition. |
| `queue` | none | Torque queue. |
| `account` | none | The scheduler's account. |
| `qos` | none | Slurm quality of service. |
| `nodes` | none | Number of nodes. |
| `tasks` | none | Number of tasks. |
| `cpus` | none | CPUs of each task. |
| `memory` | none | As in a spec, such as `"4G"`. |
| `walltime` | none | As in a spec, such as `"01:00:00"`. |

### `[capabilities]`

| Key | Default | Meaning |
| --- | --- | --- |
| `accounting` | `true` | `false` where Slurm keeps no accounting. `rrun` needs accounting to remove scratch that a job left. |
| `process_tracking` | `"none"` | `"cgroup"` where each job's processes are in a control group of their own, as with Slurm's `ProctrackType=proctrack/cgroup`. A job then removes its own scratch if its compute node uses cgroup v2 alone; otherwise [`rrun reconcile`](runs.md#scratch-and-tmpdir) removes it. |
| `node_scratch` | none | A folder on each compute node's own disk, for [node scratch](#scratch). |
| `terminal_record_seconds` | `0` | How long the scheduler keeps a finished job. Above 0, `submit` starts a waiter in the background so that the end is seen in time. |
| `quota_command` | none | A command whose output `site check` shows. |
| `quota_free_command` | none | A command, as a list, that gives the [free space](#free-space) within a quota. |
| `attest_writers_stopped` | `false` | `true` where the scheduler cannot show that jobs have stopped. Every `clean` then needs `--attest-stopped TEXT`, your statement that they have. |

To see which cgroup version a compute node uses, run `stat -fc %T /sys/fs/cgroup` on it. It prints `cgroup2fs` with cgroup v2, and `tmpfs` with cgroup v1 or a mixed layout.

### `[seal]`

Once a run's jobs have ended, `rrun` seals it: it records a manifest of `output/` and `logs/`. A run of one job without an array is sealed by that job. Any other run gets a seal job, submitted with its jobs. `reconcile` supplies a seal that is missing.

| Key | Default | Meaning |
| --- | --- | --- |
| `inline_max_files` | `2000` | `reconcile` makes a missing seal itself for up to this many files, and submits a seal job for more. |
| `job` | see below | Resources of a seal job. |

### `[seal.job]`

| Key | Default | Meaning |
| --- | --- | --- |
| `cpus` | `1` | CPUs. |
| `memory` | `"2G"` | Memory. |
| `walltime` | `"02:00:00"` | Time limit. |
| `partition` | none | Slurm partition. |
| `queue` | none | Torque queue. |
| `account` | none | The scheduler's account. |
| `qos` | none | Slurm quality of service. |

### `[transfer]`

| Key | Default | Meaning |
| --- | --- | --- |
| `direct_max_bytes` | none | A larger snapshot or retrieval goes through the [transfer command](../README.md#file-transfers). |
| `site` | the site key | The site's name for that command. A further account has its own, [`transfer_site`](#account). |

### `[[account]]`

Each such table adds a further account of the site. The site's own account is `site.user` with `ssh.alias`. A further account states only what differs from the site's own values, and everything else in the file holds for every account. No `user` and no `alias` may appear twice. [Several accounts](#several-accounts) says how to set this up.

| Key | Default | Meaning |
| --- | --- | --- |
| `user` | required | The further account, instead of `site.user`. It is checked at every login. |
| `alias` | required | SSH alias to log in as it, instead of `ssh.alias`. `[alias]` in `config.toml` does not replace it, so each workstation needs an alias of this name. |
| `transfer_site` | none | The account's name for the transfer command, instead of `transfer.site`. A snapshot or retrieval above `transfer.direct_max_bytes` needs it. |
| `machine` | none | Instead of `storage.machine`, for its [owner records](#owner-records). |
| `submit` | none | Table `defaults`. Its keys replace those of `[submit.defaults]` one by one. |
| `seal` | none | Table `job`. Its keys replace those of `[seal.job]` one by one. |

## Scratch

Each attempt of a job gets an empty [scratch folder](runs.md#scratch-and-tmpdir). There are three kinds.

| Kind | How the site declares it | The attempt's folder |
| --- | --- | --- |
| In the run folder | a scratch place with the value `$DIR_RUN/scratch/tmp` | `DIR_RUN/scratch/tmp/ATTEMPT` |
| In a scratch place | a scratch place with any other path | `PLACE/PROJECT/rrun-...` |
| On the node | `capabilities.node_scratch` | `NODE_SCRATCH/PROJECT/rrun-...` on the compute node |

- `DIR_SCRATCH` is the attempt's folder itself. For the last two, `DIR_RUN/scratch/tmp/ATTEMPT` is a link to it.
- A scratch place must exist. `rrun` creates the project's folder in it, private to the account.
- `rrun` creates the node scratch folder on each node, private to the account.
- `$DIR_RUN` may appear only as that whole value, and only in `scratch`.
- No scratch place may be named `node`.

A run gets its kind in this order:

1. The name from `--scratch`, else the spec's `scratch`, else the [project defaults](runs.md#project-defaults). The name `node` asks for node scratch.
2. Else the site's place named `default`, or its only place.
3. Else node scratch.

- A site with two or more places should name one `default`. Without it, a run that names no place gets node scratch.
- A run that finds neither a place nor node scratch is refused by `submit` and `submit --dry-run`. The message names the places to choose from.

| Kind | Suits |
| --- | --- |
| In the run folder | A site with no better place. It needs nothing beyond `root`. Its [paths are long](runs.md#scratch-and-tmpdir). Not for [several accounts](#several-accounts). |
| In a scratch place | A file system for temporary files that the nodes share. |
| On the node | Fast local disk. Only that node sees it, so after a kill `reconcile` submits a short job there. Run `reconcile` again to record the result. |

### Left-over scratch on Torque

Torque cannot confirm to `rrun` that a job is over, so `reconcile` does not remove scratch there. This section also holds for a Slurm site where `scontrol show config` does not show `ProctrackType=proctrack/cgroup`.

- On a site with `attest_writers_stopped = true`, `rrun clean RUN --attest-stopped "TEXT"` removes what is left in the run folder or a scratch place.
- Nothing removes node scratch that a job left, and that run cannot be cleaned. Use a scratch place or the run folder there.

### Owner records

With `storage.machine`, each scratch folder holds `.scratch-owner.toml`. It names the run and the attempt, the session or user that submitted it, the machine and the account. Its `review_on` date is 7 days after the job's time limit would end. It tells people and scratch tools whose folder this is and when to look at it.

## Cache places

A cache place keeps files between runs. The payload finds the project's folder there as [`DIR_CACHE`](runs.md#cache).

- A cache place must exist. `rrun` creates `PLACE/PROJECT`, or uses the folder that is there. Each account that runs there must be able to write it; see [a cache that both accounts write](#a-cache-that-both-accounts-write).
- A run gets the place from `--cache`, else the spec's `cache`, else the project defaults, else the place named `default` or the only one. Else it has no cache.
- Nothing deletes what is in a cache place.

## Free space

`min_free`, in a spec, the project defaults or `--min-free`, asks that scratch have that much free when a job starts.

- The compute node checks it before it creates anything. A job without enough space fails before the payload starts, and `rrun logs RUN` shows `no_space` with the two figures.
- `needs_min_free` lists places, or `node`, on which a run must ask for more than `"0"`. `submit` refuses a run that does not.
- `quota_free_command` is for a quota that the file system does not report. `rrun` adds the folder as the last argument. The command must print the free bytes, or `unlimited`, within 60 seconds.
- The smaller of its answer and the file system's counts. If the command fails, the payload does not start.
- The command is run only for a run with a `min_free`, and not for node scratch.

## Several accounts

One person with two or more accounts of one cluster can use them as one site. The limits of the accounts add up, and all of them work in one folder, `storage.root`. Each run belongs to one account.

- The accounts are one person's. This is not a way for several people to share runs.
- Everyone in the folder's Unix group can read what a run writes to `output/`, `logs/` and `checkpoint/`, once the run is [sealed](#seal). Before that, the payload's `umask` decides. They can also read [`run.json`](runs.md#runjson).
- With mode `2775`, others who can reach the folder can read the code snapshots. Mode `2770` keeps them out.
- `state/` and scratch stay private to the run's account.

### Set up

1. Leave the runs that the site has already. They stay in their old folder, and are watched, fetched and cleaned as before. New runs go to the new folder. A new run cannot continue from the checkpoint of a run in the old folder, since [`resume_from`](runs.md#spec-keys) needs both under one `storage.root`.
2. Make a new folder on a file system that the login and compute nodes share. Give it a Unix group that every account is in, and mode `2775`. Every account must be able to enter it, so check the folders above it too. `rrun` does not create it.

   ```bash
   mkdir /group/lab/alice/shared-rrun
   chgrp GROUP /group/lab/alice/shared-rrun
   chmod 2775 /group/lab/alice/shared-rrun
   ```

3. Set `storage.root` to the folder's physical path, which `realpath FOLDER` prints. It may not contain a link, `~`, `$HOME` or `$USER`, and `storage.resolver` cannot be used.
4. Give each account an SSH alias that logs in as it. Every alias must reach a host that matches `hostnames`. In `~/.ssh/config`:

   ```text
   Host example-alice
     HostName login.example.org
     User alice

   Host example-bob
     HostName login.example.org
     User bob
   ```

5. Give each account scratch of its own, with `$USER` or `$HOME` in every scratch path and in `capabilities.node_scratch`. `/tmp/rrun` is one folder for all accounts; `/tmp/$USER/rrun` is not. `$DIR_RUN/scratch/tmp` and a place inside `storage.root` are refused.
6. Add an [`[[account]]`](#account) table for each further account, as in the [example](examples/sites/example-accounts.toml).
7. Check the site. `rrun` logs in as each account, and each line starts with the account. A `warning` on `storage.root` means that new files do not get the folder's group: set mode `2775` again.

   ```bash
   rrun site check example-accounts --job
   ```

### Choose the account of a run

- `account = "bob"` in the spec, or `rrun submit --account bob`, chooses one. Without either, the run uses the site's own account.
- The account is fixed for the run. `wait`, `fetch`, `resubmit`, `cancel`, `clean` and the other commands about the run use it.
- The `account` of `[resources]` and `[submit.defaults]` is the scheduler's account, which is something else.
- `rrun show RUN --json` gives it as `run.account` in its result, and [`run.json`](runs.md#runjson) as `account`.

These commands ask about the site, not about a run. They use the site's own account unless `--account` names another:

```bash
rrun queue example-accounts --account bob
rrun job example-accounts:12345 --account bob
rrun capacity example-accounts --account bob
```

- `rrun site check` checks every account. With `--account bob` it checks one.
- `rrun wait` takes no `--account`. A `SITE:JOBID` there asks the site's own account.

### What the accounts share

- A snapshot is stored once, for the runs of every account.
- A run may continue from the checkpoint of another account's run with `resume_from`. Submit it once that run is sealed, which `rrun show` tells.
- A run that reads another run's `output/` needs a [pin](runs.md#runs-that-read-other-runs), as it does with one account.

### A cache that both accounts write

A [cache place](#cache-places) may be one folder for the accounts. Then:

- Give the place the group before the first run: `chgrp GROUP PLACE`, then `chmod 2775 PLACE`. `rrun` then makes the project's folder in it writable for the group. It leaves a folder that is there already as it is.
- A job of an account that cannot write the project's folder fails before its payload starts.
- A new file is not writable for the group under the usual `umask`, and one from `mktemp` cannot even be read by it. After creating a file, the payload runs `chmod g+rw FILE`. After creating a folder, it runs `chmod g+rwx FOLDER`.
- Create both inside `DIR_CACHE`. A file that is moved there from scratch keeps its own group.

### What `rrun` refuses

| The message contains | Cause | What to do |
| --- | --- | --- |
| `is not the physical path` | `storage.root` has a link, `~`, `$HOME` or `$USER`. | Write the path that the message gives. |
| `cannot use storage.resolver` | A `resolver` names the folder. | Set `storage.root` and remove `resolver`. |
| `storage.root does not exist` | The folder is missing. | Run the commands that the message gives. |
| `cannot enter` | A folder above `storage.root` does not let the account in. The message names it. | Give that folder a group and mode that let every account enter it. |
| `lacks rwx` | The group cannot read, write or enter the folder. | Run the commands that the message gives. |
| `is the same folder for accounts` | A scratch place, or `node`, is one folder for two accounts. | Put `$USER` or `$HOME` in its path. |
| `is inside the run directory` | The scratch is `$DIR_RUN/scratch/tmp`. | Name a place of each account's own. |
| `lies in the shared root` | The scratch place is inside `storage.root`. | Move it outside. |
| `claimed for one account` | From `submit` only: the folder holds runs of a site with one account. | Use a new folder. |
| `claimed with site` | Another site file uses the folder. | Keep one site file for the folder, with every account in it. |
| `no account` | The site file does not list the account. | Use a listed one. |

- [`site check`](#check-a-site) reports the first eight. It checks every scratch place; `submit` checks the one that the run uses. For a further account, `site check` shows a folder that it cannot enter as `Permission denied` on `storage.root`.
- `submit` has recorded the run before it reaches the site. `rrun ls` shows its ID.
- After one of the first eight, fix the cause and run `rrun submit --resume RUN`.
- After `claimed ...`, the run keeps the folder that was refused. Run `rrun abandon RUN --reason TEXT`, fix the site file and submit again.

### An account that cannot be reached

- Its runs stay as they were last seen, and the runs of the other accounts go on. `reconcile` names the account and ends as `incomplete`. `wait` on one of its runs ends as `unreachable`.
- `clean` of the last run that uses a snapshot removes the snapshot through the account that placed it. If that account cannot be reached, the run is cleaned, the snapshot stays on the site, and the output names it: `snapshot  PATH  stays (account bob placed it: ...)`. Only that account can remove its files.
- If the account is lost after `clean` has begun to remove, the run stays `cleaning`. Run `clean` again when the account is back.
- An abandoned run of that account that continued from a checkpoint keeps holding it.

### Take an account out

First fetch and clean its runs, and abandon those that will never finish. Then remove its `[[account]]` table.

- A run of it that is left stays as it was last seen. `ls` and `show` still give it. Commands that need the site, such as `logs`, `cancel` and `fetch`, are refused.
- `reconcile` names the account until its unfinished runs are abandoned or the table is back.
- `abandon` is refused for a run whose job was last seen pending or running. Put the table back to settle such a run.
- With the last table removed, the site has one account again and keeps its folder.

## Check a site

```bash
rrun site check example-cluster
rrun site check example-cluster --job
```

- Without `--job`, it reports the login, the account and host name, the interpreter, `storage.root`, the scratch places outside the run folder, the cache places, the scheduler and the output of `quota_command`. It runs the `resolver`.
- In each of those folders it creates a file and removes it. It prints the file's `owner` and `group`, the folder's group as `folder_group`, and the free space as `free_bytes`.
- With [several accounts](#several-accounts), it does this for each account, and also checks what all accounts need. `--account NAME` checks one.
- With `--job`, it also submits a short job. It reports the interpreter, the scratch and cache places and the node scratch as a compute node sees them. It creates the node scratch folder.
- It does not run `quota_free_command`.
- It fails for a `root`, scratch place or cache place that does not exist. Create them first.
