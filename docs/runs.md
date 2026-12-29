# Runs: the spec and the payload

A spec is a TOML file in the project. It says what to run, on which [site](sites.md) and with which resources. The payload is the program that the spec names.

## Submit a spec

```bash
rrun submit run.toml --dry-run
rrun submit run.toml
```

- `--dry-run` prints the plan and runs the [payload check](#the-payload-check). It does not contact the site.
- The spec file must be inside the project.
- A run gets the committed code. Commit changes to tracked files first. Untracked files are left out. Git submodules are not supported.

Other options of `submit` that no spec key stands for:

| Option | What it does |
| --- | --- |
| `--resume RUN` | Finishes an interrupted submission. |
| `--takeover REASON` | With `--resume`, starts a new transfer for another client's run. |
| `--yes-large` | Approves a transfer above its confirmation size. |
| `--waive CHECK[:PATH]=REASON` | Accepts a finding of the [payload check](#the-payload-check). |

## Spec keys

A spec with several jobs:

```toml
site = "example-cluster"
kind = "production"
label = "fit"
entrypoint = "fit.sh"
expect = ["output/model.bin", "output/tables/**/*.csv"]
min_free = "20G"

[resources]
cpus = 4
memory = "16G"
walltime = "12:00:00"

[env]
LANG = "en_US.UTF-8"
PATH = "$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"

[[job]]
name = "prepare"
args = ["--prepare"]

[[job]]
name = "fit"
array = "0-9%4"
after = { prepare = "ok" }

[pins.environment]
python = "3.12.2"

[[pins.input]]
name = "panel"
identity = "release 2026-11"
```

| Key | Option | Meaning |
| --- | --- | --- |
| `site` | `--site` | Key of the [site file](sites.md). Required here or in the [project defaults](#project-defaults). |
| `account` | `--account` | One of the site's [accounts](sites.md#several-accounts), fixed for the run. Default: the site's own. |
| `kind` | `--kind` | `production`, `validation`, `probe` or a kind that `config.toml` defines. Required. |
| `entrypoint` | `--entrypoint` | The program, relative to `DIR_SNAPSHOT`. It needs the executable bit and a `#!` line. Required. |
| `args` | none | List of arguments for the entrypoint. |
| `label` | `--label` | Name to select the run by, as `./fit`. Up to 64 letters, digits, `.`, `_` and `-`. |
| `with` | `--with` | [Other repositories](#other-repositories) to put in the snapshot. |
| `expect` | `--expect` | Files that the run must leave, as patterns relative to the run folder; `**` matches any depth. A `production` run needs at least one. |
| `resources` | `--cpus`, `--memory`, `--walltime`, `--resource` | [Resources](#resources) of every job. |
| `job` | none | [Jobs](#jobs-and-arrays). Without it, the run has one job, `main`. |
| `env` | none | [Variables](#environment) for the payload. |
| `scratch` | `--scratch` | A [scratch place](sites.md#scratch) of the site, or `node`. |
| `cache` | `--cache` | A [cache place](sites.md#cache-places) of the site. |
| `min_free` | `--min-free` | [Free space](sites.md#free-space) that scratch must have when a job starts, as `"20G"`: `K`, `M`, `G` or `T`, and MiB without a suffix. `"0"` asks for none. |
| `resume_from` | `--resume-from` | A run whose [`checkpoint/`](#what-is-kept) this run reads. It must be on the same site, under the same `storage.root` and in the same ledger. It may be a run of [another account](sites.md#several-accounts). |
| `pins` | `--pins` | [What the run is made from](#pins). |
| `replaces` | `--replaces` | [An earlier run](#replaced-runs) that this one stands in for. |

- An option takes the place of the spec's value.
- Repeat `--with` or `--expect` for several values. They take the place of the whole list.
- `--entrypoint` applies to every job.
- `--resource KEY=VALUE` sets one resource of every job. Repeat it for several keys.

### Resources

| Key | Value | Slurm | Torque | Direct |
| --- | --- | --- | --- | --- |
| `cpus` | CPUs of each task | yes | yes | yes |
| `memory` | `"16G"`; `K`, `M`, `G` or `T`, and MiB without a suffix | yes | yes | yes |
| `walltime` | `"[D-]HH:MM:SS"` | yes | yes | yes |
| `nodes` | number of nodes | yes | yes | no |
| `tasks` | number of tasks | yes | yes | no |
| `gpus` | number of GPUs | yes | yes | no |
| `partition` | name | yes | no | no |
| `queue` | name | no | yes | no |
| `account` | the scheduler's account | yes | yes | no |
| `qos` | name | yes | no | no |
| `exclude_nodes` | [node list](#node-choice) | yes | no | no |
| `only_nodes` | [node list](#node-choice) | yes | no | no |

- A key that the site's scheduler cannot express is refused.
- The site's [`[submit.defaults]`](sites.md#submitdefaults) come first, then `[resources]`, then a job's `resources`, then the options. A later one wins, key by key.

### Jobs and arrays

| Key | Meaning |
| --- | --- |
| `name` | Required and unique. A lowercase letter, then lowercase letters, digits, `_` or `-`; up to 32. |
| `entrypoint` | The job's program. Default: the spec's `entrypoint`, which the spec must set all the same. |
| `args` | Default: the spec's `args`. |
| `array` | Task indices, as `"0-9"`, `"1-21:2"` or `"0,3,7"`. `%4` after them runs four at a time. |
| `after` | Earlier jobs to wait for. `"ok"` waits for success, `"any"` for the end. |
| `resources` | Resources of this job, over the spec's, key by key. |

A run on the direct driver has one job, without an array.

### Other repositories

- `with` lists repositories by their path from the project's main checkout, such as `with = ["../shared-lib"]`.
- Each must be the root of a Git repository beside the project, under the folder that holds the checkout.
- The snapshot keeps that path. The payload finds the example at `$DIR_SNAPSHOT/../shared-lib`.

### Project defaults

`[defaults]` in `.rrun/project.toml` gives what neither the spec nor the command line says.

| Key | Meaning |
| --- | --- |
| `site` | Site key. |
| `expect` | Expected files. |
| `scratch` | Scratch place, or `node`. |
| `cache` | Cache place. |
| `min_free` | Free space that scratch must have. |
| `retrieval_root` | Folder of the project that `fetch` writes runs into. Default: `runs`. |

`scratch`, `cache` and `min_free` are [new keys](sites.md#new-keys-and-older-installations).

## Node choice

- Only Slurm takes `exclude_nodes` and `only_nodes`. Write the nodes as Slurm does, such as `"node-07,node-1[0-3]"`.
- `exclude_nodes` becomes `--exclude`: the job does not run on these nodes.
- `only_nodes` becomes `--nodelist`: Slurm gives the job all the listed nodes, and may add others. It does not mean "any of these". To keep away from nodes, use `exclude_nodes`.
- To [retry](#retries) away from a bad node, run `rrun resubmit RUN --failed --resource exclude_nodes=node-07`.

## Retries

`rrun resubmit RUN --failed` runs the failed tasks again, with the resources that the run was submitted with.

- `--cpus`, `--memory`, `--walltime` and `--resource` change them for that retry only. Give them again for the next one.
- A value takes the place of the whole earlier value. `--resource exclude_nodes=node-07` drops the nodes that the spec excludes, so list those too.
- If the reply to a retry was lost, run `rrun resubmit RUN --failed` again. It looks for the retry and never submits it twice. If the scheduler does not know the retry, the run is recorded as `unknown`: a later `resubmit` continues it if it turns up, and `rrun abandon RUN --reason TEXT` gives the run up instead.

## What the payload gets

- The entrypoint starts in `DIR_SNAPSHOT`, which is read-only. Write to the folders below.
- Its standard input is empty.
- `args` are its arguments.

### Folders

| Variable | Folder | Removed by |
| --- | --- | --- |
| `DIR_RUN` | The run's own folder on the site. | `rrun clean` |
| `DIR_SNAPSHOT` | The project in the snapshot. | `clean` of the last run that uses the snapshot |
| `DIR_OUTPUT` | `DIR_RUN/output`, for results. | `clean` |
| `DIR_SCRATCH` | The attempt's [scratch folder](#scratch-and-tmpdir). | the job's end, or `reconcile` |
| `TMPDIR` | The same folder. | as `DIR_SCRATCH` |
| `DIR_CHECKPOINT` | `DIR_RUN/checkpoint`, for state that a later attempt or run reads. | `clean` |
| `DIR_RESUME_CHECKPOINT` | The `checkpoint/` of the `resume_from` run. Empty without one. | `clean` of that run |
| `DIR_CACHE` | The project's folder in a [cache place](#cache). Empty without one. | nothing |

### Other variables

| Variable | Value |
| --- | --- |
| `RUN_ID` | `PROJECT/RUN` |
| `RUN_JOB` | The job's name. |
| `RUN_TASK_INDEX` | The array index. Empty outside an array. |
| `RUN_CPUS` | The job's `cpus`, or 1. |

### Environment

The payload does not inherit the environment of the shell that submits it, or of a shell on the site. Set what it needs in `[env]` or in the payload itself. Besides the variables above, it gets:

- `HOME`, `USER`, `LOGNAME` and `SHELL` of the run's account.
- `PATH`, as `/usr/local/bin:/usr/bin:/bin`.
- From a Slurm or Torque job, the variables named `SLURM_*`, `SLURMD_*` and `PBS_*`, and `CUDA_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`, `GPU_DEVICE_ORDINAL` and `ZE_AFFINITY_MASK`.
- `[env]` of the site file and of the spec. The spec wins. Either may set a variable of this list again, such as `PATH`.

What it does not get:

- Slurm's `SLURM_JWT`, the submitter's token, is the one variable of the scheduler that a payload does not get.
- `LANG`, `LC_*` and `TZ` are not taken from the job. Without `LANG` in `[env]`, programs use the C locale, and `sort` and file name patterns follow its order.

`logs/JOB.ATTEMPT.env` in the run folder lists what the payload got, one `NAME="value"` line each. `ATTEMPT` is the scheduler's job ID, the array index if any, and `rN` for the restart. A payload finds its own as `attempt` in the JSON file `$DIR_SCRATCH/.rrun-owner.json`. `fetch` brings the `.env` file with the logs.

In `[env]`:

- A name is letters, digits and `_`, and does not start with a digit. `TMPDIR` and names that start with `DIR_`, `RUN_` or `RRUN_` are refused.
- In a value, `$HOME`, `${HOME}`, `$USER` and `${USER}` stand for the account's. They are replaced on the node. Any other `$` is refused, so write out the whole `PATH`.
- Do not put credentials in `[env]`. It is stored in the ledger, in the run's folder and in the logs.

### run.json

`DIR_RUN/run.json` says which run the payload is part of. It is written before any job is submitted. It is read-only and never changes.

| Key | Content |
| --- | --- |
| `schema` | `1` |
| `run_id` | `PROJECT/RUN` |
| `project` | Project key. |
| `label` | The label, or null. |
| `kind` | The run's kind. |
| `site` | Site key. |
| `account` | The run's account on the site. |
| `registered_at` | UTC time at which the ledger recorded the run. |
| `repositories` | For each: `role` (`entry` or `with`), `key`, `commit` and `path` in the snapshot. |
| `snapshot` | `directory` on the site and `digest`. |
| `spec` | The resolved spec. `[env]` is not yet expanded. |
| `pins` | [Pins](#pins). |
| `replaces` | ID of the replaced run, or null. |

A run from another commit with the same files reuses the snapshot and its folder, whose name shows the earlier commit. `run.json` and the run card name the run's own commit.

A payload or a script on the site may read these until `clean`:

- `run.json`.
- `state/attempt_started.ATTEMPT`, the Unix time at which the attempt started.
- `state/exit_status.ATTEMPT`, the exit status of its payload.

After `clean`, the run card, `run-card.json` in the fetched folder, still has most of this: what names the run, the commits, the snapshot's digest, the pins, the replaced run, and the start time and exit status of each task's last attempt. It has neither the spec, nor `registered_at`, nor the snapshot's `directory`. Everything else in `state/` belongs to `rrun`. On a site with [several accounts](sites.md#several-accounts), only the run's own account can read `state/`.

## Scratch and TMPDIR

`DIR_SCRATCH` is the attempt's own folder for temporary files. The site file and the spec [choose where it is](sites.md#scratch). What must survive the job goes to `DIR_OUTPUT`, or to `DIR_CHECKPOINT` for a later attempt. For scratch outside the run folder, `DIR_RUN/scratch/tmp/ATTEMPT` is a link to it, for people who look into the run folder.

When scratch is removed:

- A job removes its scratch when it ends, on a site with [`process_tracking = "cgroup"`](sites.md#capabilities) and when nothing of the job still runs. The compute node must also use cgroup v2 alone, not cgroup v1 or a mixed layout.
- Otherwise, and after a kill, `rrun reconcile` removes it once the scheduler confirms that the job is over. `rrun wait` does not.
- A job lost with its node, or preempted, is settled like one that was killed, once its node is up again.
- On Slurm, `reconcile` asks the scheduler about each attempt whose scratch was left, which takes about one second per attempt on a real cluster, so an array of several hundred tasks takes minutes.
- `rrun clean` also removes what is left in the run folder or in a scratch place.
- Torque cannot give that confirmation, and Slurm can only where `scontrol show config` shows `ProctrackType=proctrack/cgroup`. Without it, `reconcile` leaves the scratch, `clean` needs `attest_writers_stopped` in the site file and `--attest-stopped` to remove it, and nothing removes node scratch; see [left-over scratch on Torque](sites.md#left-over-scratch-on-torque).

`TMPDIR` is the same folder. For scratch in the run folder its path is long. Programs that open Unix sockets in it, such as Python's `multiprocessing` managers, can fail with `AF_UNIX path too long`. Such a payload uses another scratch place, or sets a short `TMPDIR` itself and removes what it leaves there. `rrun` removes nothing in a folder that the payload made.

```bash
TMPDIR=$(mktemp -d /tmp/rrun.XXXXXX)
export TMPDIR
trap 'rm -rf "$TMPDIR"' EXIT
```

`rrun` leaves a scratch folder in place, and `reconcile` says why, when:

- Something is mounted inside it.
- It holds another program's marker, `.xfer-owner`, or another run's `.rrun-owner.json`.
- The scheduler cannot confirm that the job is over.

On Slurm and the direct driver, remove a folder of the first two kinds by hand and run `rrun reconcile` again. That settles the run.

## Cache

`DIR_CACHE` is `PLACE/PROJECT` on a [cache place](sites.md#cache-places), a folder that the project's runs share.

- Nothing deletes what is in it: not `clean` and not `reconcile`.
- The payload decides the names there.
- Write an entry so that no job ever reads half of one: write beside it, then rename if the program succeeded.
- Where [several accounts share the cache](sites.md#a-cache-that-both-accounts-write), run `chmod g+rw "$partial"` before the rename. `mktemp` makes a file that only its account can read.

```bash
entry="$DIR_CACHE/table-v1.csv"
if [ -n "$DIR_CACHE" ] && [ ! -e "$entry" ]; then
  partial=$(mktemp "$entry.XXXXXX")
  "$DIR_SNAPSHOT/make-table.sh" > "$partial" && mv "$partial" "$entry" || { rm -f "$partial"; exit 1; }
fi
```

## What is kept

| What | Sealed and fetched | Removed by |
| --- | --- | --- |
| `output/` | yes | `clean` |
| `logs/` | yes | `clean` |
| `checkpoint/` | no | `clean` |
| `run.json` and `state/` | no; the run card holds [most of the facts](#runjson) | `clean` |
| The snapshot | no | `clean` of the last run that uses it |
| Scratch | no | [the job, `reconcile` or `clean`](#scratch-and-tmpdir) |
| Cache entries | no | nothing |

- `checkpoint/` stays on the site until `clean`. It is not sealed and not fetched.
- A symbolic link in `output/` is kept as a link. Its target is not copied.
- A file written elsewhere in the run folder is neither sealed nor fetched.
- The project's folder in a scratch place, or in node scratch, stays behind, empty.

## Pins

`[pins]` records what a run is made from. `rrun` stores it and does not interpret it.

- `[pins.environment]` is a table with any content.
- Each `[[pins.input]]` has a `name` and an `identity`, and any further keys.
- `--pins FILE` takes a `.toml` or `.json` file that holds the content of `[pins]`, with the keys `environment` and `input`. It takes the place of the spec's `[pins]`. The file need not be committed.
- `rrun show`, `run.json` and the run card give the pins.

These pins do not protect a run from `clean`. `rrun pin` does; see below.

## Replaced runs

`replaces = "RUN"`, or `--replaces RUN`, names an earlier run of this project in the same ledger.

- `rrun show` gives `Replaces:` on the new run and `Replaced by:` on the old one. `rrun ls` marks the old run.
- Nothing else changes. The old run stays until `clean`.

## Runs that read other runs

- A run that reads another run's `output/` does not protect it. `clean` can remove the files while the reader is queued or running.
- Pin the first run before the reader is submitted: `rrun pin RUN --reason "read by the plot run"`.
- Unpin it after the last reader and its retries: `rrun unpin RUN`.
- What accepted work reads is published by the project in a place of its own. It is not read from a run.
- A run that continues from a checkpoint with `resume_from` protects the earlier run without a pin. It does so also after it was abandoned, until its jobs have ended.
- A job that you requeue by hand after it ended, as with `scontrol requeue`, does not hold the checkpoint that it reads. Pin the earlier run before you requeue it.
- On a site with [several accounts](sites.md#several-accounts), another account can read `output/` once the run is sealed.

## Abandoned runs

`rrun abandon RUN --reason TEXT` ends a run that will never be resolved. It cancels no job, and it is refused while a job is known to be pending or running. An abandoned run cannot be retried.

- While a job of it may still start or run, `rrun clean` refuses and names the job. It asks the scheduler, not the ledger.
- Once none can, `rrun reconcile` records the seal that the job left and removes its scratch, as for any run. Then run `rrun fetch RUN`, or `rrun repair not-needed RUN --reason TEXT`, and `rrun clean RUN`.
- A run without a seal, as when its job was killed or never submitted, is cleaned with `rrun clean RUN --discard-unsealed REASON`.
- `reconcile` submits no payload for an abandoned run. With `--json`, the field `waiting` in the run's row says what it still waits for. That does not make `reconcile` incomplete.
- A site with [`attest_writers_stopped`](sites.md#capabilities) needs `--attest-stopped TEXT` here too.
- A run that never got a folder on the site has nothing to clean.
- Do not remove a run's own folder, `DIR_RUN`, by hand. `reconcile` then names the run and ends as `incomplete`, while the other runs go on. `rrun abandon RUN --reason TEXT` ends that, but `clean` still refuses the run.

## The payload check

`submit` scans the entrypoints, and the shell scripts that they name, before anything is sent. It does not read R, Python or other languages. It reports two things:

- `write_outside`: a redirection or a command such as `cp`, `mv`, `mkdir`, `rm` or `tee` that writes outside the allowed places. A relative path counts, because the payload starts in the read-only snapshot.
- `hard_link_outside`: an `ln` that makes a hard link outside `$DIR_SNAPSHOT`.

The allowed places are `$DIR_RUN`, `$DIR_OUTPUT`, `$DIR_CHECKPOINT`, `$DIR_SCRATCH`, `$TMPDIR`, `$DIR_CACHE`, the site's storage root and scratch places, `/dev/null`, `/dev/stdout`, `/dev/stderr` and `/dev/fd`.

- A finding stops the submission.
- `--waive CHECK[:PATH]=REASON` accepts it and records the reason. `PATH` is the one that the finding shows, which starts with the repository's folder in the snapshot.
- A waiver that matches no finding is refused.
- The check is a reminder, not a sandbox. It stays silent where the text does not tell the path, and it cannot see what a program writes.

```bash
rrun submit run.toml --waive 'write_outside:example-project/check.sh=adds to the lab licence log'
```
