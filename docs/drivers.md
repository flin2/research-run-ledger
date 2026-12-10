# Scheduler drivers

An `rrun` driver takes a snapshot of one account's jobs, parses the scheduler output on the controller, and returns the evidence and verdict for each attempt. Install your driver as a Python module on the controller and set its import path in the site file.

```toml
[scheduler]
driver = "my_scheduler:MyDriver"

[capabilities]
accounting = false
```

Subclass `rrun.drivers.base.Driver`. Declare a nonempty class attribute `name` and a `capabilities` class attribute containing a `frozenset` of the parts you implement. `load_driver(spec)` resolves a shipped driver name or an import path `module:ClassName` and returns the class. A bad name, import, or declaration raises `rrun.codes.LedgerError` with code `driver_unknown`, naming `scheduler.driver`. Calling an inherited method for a missing part raises `driver_capability_missing`, naming the part and driver.

Construct the class with `DriverClass(site_key, commands=None, capabilities=None)`, where `commands` and `capabilities` are keyword-only. The base class stores the site key as `self.site` and copies the optional executable overrides to `self.commands`. Resolve each command by its usual name, for example `self.commands.get("myqueue", "myqueue")`. The base class copies the site's `[capabilities]` mapping to `self.site_capabilities`. Those settings describe what is available at this site, independently of the parts the driver class implements. In particular, if the site's `accounting` is false, skip any separate accounting query and report `Accounting("not_supported")`. The accounting setting defaults to true.

## Methods

| Signature | Inputs and result |
| --- | --- |
| `observe(session, *, user, since, receipts, timeout=30)` | Return an `Observation` for the scheduler account `user`. Use `since`, integer POSIX seconds in UTC, as the start bound for history queries. The driver or endpoint renders it in the scheduler's accepted local-time format. Pass the sequence of receipt sources described below. |
| `accounting(observation)` | Return `observation.accounting` from that same poll. |
| `capacity(session, *, user, timeout=30)` | Return a `Capacity` record for the account. |
| `submit(session, *, request)` | Execute or resume one frozen submission intent as described below. |
| `cancel(session, *, jobs)` | Cancel only the listed jobs. Each job has a full `scheduler_job_id`. |
| `alter(session, *, jobs, changes)` | Apply one entry in `changes` to the listed pending jobs. A target can have a `task_index`. |
| `exec_in_job(session, *, job, argv)` | Run an argument vector in a running allocation and return its exit status and truncation flags. |

Slurm and Torque implement submission, observation, accounting, and capacity. Slurm queries `sacct --duplicates` with a start bound when accounting is enabled. Torque gets accounting from the same validated `qstat -x -t` document it uses for observation.

## Scheduler actions

A cancel or alter returns after the scheduler accepts the requested operation. The controller observes the cancelled jobs separately. Each target includes its `job_name`, `scheduler_job_id`, `array_spec`, and stored `outcome`. A pending task targeted individually also includes its `task_index`. The changes map has one key: `throttle` takes a positive integer, `after` takes predecessor payload job records, and `hold`, `release`, and `no-after` take null.

| Driver | Cancel | Alter |
| --- | --- | --- |
| Slurm | `scancel ID...` | `scontrol hold ID`, `scontrol release ID`, `scontrol update JobId=ID ArrayTaskThrottle=N`, or `scontrol update JobId=ID Dependency=afterany:ID[:ID...]`. An empty `Dependency=` clears it. |
| Torque | `qdel ID...` | `qhold ID`, `qrls ID`, `qalter -t %N ID`, or `qalter -W depend=afterany:ID ID`. Array predecessors use `afteranyarray` and the full array ID. Torque rejects an empty dependency. |
| Direct | `systemctl --user stop rrun-ID.service ...` | No alterations. |

Slurm implements `exec_in_job` with `srun --jobid=ID --overlap --ntasks=1 -- CMD ...`. For an array target it resolves the task's own allocation ID with `squeue --format=%A`. The job record supplies the scheduler ID, optional task index, `run_directory`, and `channel_token` for the open output channel. The endpoint streams stdout and stderr and caps each at 1 MiB. It returns `exit_status`, `stdout_truncated`, and `stderr_truncated`.

## Submission plan and request

A driver that supports submission declares a `term_wait_seconds` class attribute. The launcher waits that long after forwarding TERM before it stops waiting for the payload; this value must be shorter than the scheduler's kill delay. Shipped values are Slurm 25 seconds, Torque 1 second and direct 80 seconds. A site whose scheduler allows less time must not use a longer value; its driver must provide a suitable shorter value.

The shipped modules expose the pure function `render_submit(job, *, run_id, run_dir, script)`. The `job` is a resolved job object with `name`, canonical `resources`, `after`, `dependency_arrays` (a map from every predecessor name to a boolean identifying an array), and optional `array`; memory is in MiB and walltime in seconds. `run_id`, `run_dir` and `script` are strings supplied by the caller. It returns `{"directives": [...], "argv": [...]}`: directives belong in the generated header and argv is passed directly to the scheduler. The Slurm and Torque argv identify the run and job, request scheduler streams under `state/`, and use `{JOB_NAME}` placeholders for dependency IDs. Slurm adds `--kill-on-invalid-dep=yes` to every submission with dependencies so an unsatisfiable dependency cancels the job. For Torque, an array predecessor uses `afterokarray` or `afteranyarray`: R2.6 fills `{JOB_NAME}` with the full array ID, including `[]` before any server suffix (for example `37[].server`), inserting it exactly once if the stored ID omits it. Non-array predecessors use `afterok` or `afterany` and their full ordinary IDs. Torque uses `-v RRUN_RUN_ID=...,RRUN_JOB=...` to expose both identifiers and directs both streams to the `state/` directory so the scheduler names each task's files. Its 15-character `-N` name consists of `r`, the run name's six lowercase hexadecimal characters, a hyphen and at most seven characters of the job name; in dry-run the valid six-character sentinel `RRUNID` in that position is replaced by the run suffix before submission. The direct argv uses `{direct_job_id}` for its systemd unit and environment; direct refuses arrays and dependencies until an orchestration mechanism can express them. Unsupported resources are refused by name.

`submit(session, *, request)` takes `run_dir`, the frozen intent `token`, and `resume` (boolean). It sends the complete intent to the endpoint using `submit_run`; the driver adds its configured command overrides. The endpoint claims the token once and holds a run-local lock while submitting or recovering jobs in order. It durably writes a started marker before each scheduler call and a receipt afterward. The endpoint looks up the scheduler-visible identifier after a nonzero scheduler exit and when resuming a started job without an ID receipt. It reuses an existing ID receipt and submits each unstarted job once. Every result includes `ids` and `allocations` for the accepted jobs. The status is `submitted` when all jobs have IDs, `rejected` when a completed lookup finds no matching job, or `unknown` when acceptance remains uncertain. Both incomplete statuses include the current `job` and a `reason`. The rejection reason includes the scheduler message when available.

## Direct driver

The direct driver observes systemd user units and supports `observe`, `submit`, and `cancel`. A ledger job ID has the form `direct-<12 lowercase hex digits>`, optionally followed by `_<array index>`, and its unit is `rrun-<job ID>.service`. Its run's `state/` directory holds `exit_status.<job ID>.r<restart>` and optional `attempt_started.<job ID>.r<restart>` receipts. After systemd forgets a unit, a receipt supplies its outcome; without one the outcome is unknown. The endpoint account must have a working systemd user session; `commands` can override `systemctl`. A direct driver session must load the `direct` endpoint module by including `"direct"` in `ops`. The endpoint runs under the interpreter configured in `[ssh] python`.

## Session and wire protocol

The caller owns the `rrun.common.session.Session`. Each driver declares its required endpoint module names in `endpoint_modules`: the base driver defaults to `("observe",)`; the shipped submission drivers also load `"submit"`, Slurm additionally loads `"actions"`, and the direct driver additionally loads `"direct"`. Include `driver.endpoint_modules` in `ops` when opening a session; a third-party driver can override this attribute with its required shipped modules. Use the same setup for local and SSH transports. With a loaded site profile and ledger config, open the session as follows.

```python
import rrun.endpoint as endpoint
from rrun.common.session import endpoint_modules, open_site_session
from rrun.drivers.base import load_driver

cls = load_driver(site.tables["scheduler"]["driver"])
driver = cls(site.key, capabilities=site.tables["capabilities"])
with open_site_session(
    site,
    config,
    package=endpoint.__name__,
    modules=endpoint_modules(endpoint),
    ops=list(driver.endpoint_modules),
) as session:
    observation = driver.observe(session, user=site.site["user"], since=1767225600, receipts=[], timeout=15)
```

Use one framed endpoint request for each poll. The `observe` endpoint module provides the operation `run_commands` for any driver's read-only scheduler queries. Call it with the base class method `self.request(session, "run_commands", args, timeout=timeout)`. This method forwards the timeout to `Session.request` and adds a `timeout` key to the endpoint arguments. It also bounds the controller's wait if the peer sends no reply. The timeout is a finite nonnegative number of seconds. A caller can shorten it to fit a wait deadline. A zero budget expires immediately. A request failure can raise `rrun.common.output.ToolError`, `OSError` (including `TimeoutError`), or `EOFError`. A late or cut reply supplies no evidence for the timed-out or broken poll.

The request body takes `commands`, a list of objects with `argv` and optional `env`, and an optional `receipts` list. The operation defaults to 30 seconds if the request body omits `timeout`. A command object can also provide integer `since` alongside an `-S` argument; the endpoint renders that argument in the site's local scheduler time. For example, this sends one command and one receipt source.

```json
{
  "commands": [{"argv": ["myqueue", "--user", "alice"], "env": {"LC_ALL": "C"}}],
  "receipts": [{"job_id": "37.server", "path": "/runs/example/state"}],
  "timeout": 15
}
```

Each `argv` is a nonempty list of strings, with the executable first. The endpoint invokes it directly. `env` overlays string values on the endpoint environment for that command. It runs the commands in list order, then reads receipts, using a shared time budget for the work. An empty command list reads just the requested receipts. The reply is one object, with `commands` in request order and a flat list of receipt results.

```json
{
  "commands": [{"status": 0, "stdout": "37.server ACTIVE\n", "stderr": ""}],
  "receipts": [
    {"job_id": "37.server", "path": "/runs/example/state/exit_status.37.r0", "present": true, "content": "0\n"}
  ]
}
```

- Each command result has `status` (the process return code), `stdout` (UTF-8 text with replacement for invalid bytes), and `stderr` (up to the last 8192 bytes, decoded the same way). A launch failure or budget expiration may return `status: null`, empty stdout, and a diagnostic. The session can also return a request timeout.
- Each receipt source names the full scheduler job ID, including any server suffix, and an absolute endpoint path. It can point to one file or to a run's `state/` directory. The endpoint returns matching `exit_status.<number>[.<index>].r<restart>` and `attempt_started.<number>[.<index>].r<restart>` files directly inside a directory. A directory without matching files contributes no entries. Exit receipts contain an integer status and attempt starts contain UTC epoch seconds.
- For a directory, the endpoint uses the job ID's leading digits and, if present, its Slurm-style `_index` or Torque-style `[index]`. Supply a string `receipt_key` of the form `"<number>[.<index>]"` to select files explicitly, for example `"37.2"` for task 2 of job 37. When the selector omits the index, it matches all tasks for that job number. Each shared directory is scanned once per path and each matched file is read once. Results carry the full supplied job ID for each match.
- The endpoint echoes the source's `job_id` on every result and returns the absolute `path`. For a file read successfully, `present` is true and `content` contains its UTF-8 text. A missing file or directory has `present: false` and `content: null`. A read or listing failure has `present: null`, `content: null`, and an `error` string.
- Match start and exit receipts to the supplied job ID, task, and restart. Keep the receipt in `JobEvidence` even when a scheduler row supplies the same attempt. Use the full source ID even if the scheduler has purged its row. Discovering files each poll allows a restart to appear entirely in receipts. A missing receipt is ordinary. A receipt error makes the poll incomplete.

## Returned records

Import the frozen dataclasses `Observation`, `Execution`, `Accounting`, and `Capacity` from `rrun.drivers.base`, and `JobEvidence` from `rrun.model.evidence`.

| `Observation(site, scheduler, observed_at, complete, executions, accounting, error=None)` | Meaning |
| --- | --- |
| `site` | Site key passed to the driver constructor. |
| `scheduler` | The driver's `name`. |
| `observed_at` | UTC-aware datetime when the poll began. |
| `complete` | True when every required command, receipt read, and parser succeeded. A successful snapshot with accounting marked `not_supported` is complete. |
| `executions` | Mapping from execution keys to `Execution`. The dataclass copies the mapping and makes it read-only. |
| `accounting` | An `Accounting` record from the same poll. |
| `error` | `None` on success or text identifying the failed transport, command, receipt read, or parse. |

The execution key is `(job_id, array_index, restart)`. Use the scheduler's job ID including any server or component suffix, keeping the task index in the second element. For example, job `37[2].server` at restart 1 has key `("37.server", 2, 1)`. Use `None` for a non-array job. The restart is a nonnegative integer. Preserve distinct attempts and use the highest restart for a job or task when deriving its current state. Accept an accounting row as attempt evidence only if it matches the attempt, including its recorded start. Torque's first start is restart zero, so a `start_count` of 2 identifies restart 1.

| `Execution(evidence, state, reason=None, node_list=None)` | Meaning |
| --- | --- |
| `evidence` | `JobEvidence` from this execution only. |
| `state` | A required canonical state from `rrun.model.facts.JOB_STATES`. The allowed values are `pending`, `running`, `succeeded`, `failed`, `cancelled`, or `unknown`. The driver decides this value. Later stages use it to decide outcomes. |
| `reason` | Optional scheduler reason string for this attempt. |
| `node_list` | Optional scheduler node list string from evidence accepted for this attempt. |

When merging two observations, pass both canonical states to `rrun.model.evidence.merge(scheduler, old.evidence, new.evidence, old_state=old.state, new_state=new.state)`. The merge uses the supplied states for its terminal and active checks. Callers of the three-argument form use the classifier for the shipped scheduler.

| `JobEvidence` field | Meaning and default |
| --- | --- |
| `scheduler_state` | Native scheduler state string for display, or `None`. |
| `exit_status`, `exit_signal` | Scheduler-reported exit code and signal, or `None` where unavailable. |
| `exit_receipt` | Integer status from the launcher's exit receipt, or `None`. |
| `restart` | Restart number of this attempt, matching the key when supplied. The default is `None`. |
| `started_at`, `ended_at`, `observed_at` | UTC-aware datetimes, or `None`. |
| `deleted` | True only with positive scheduler evidence of deletion. Defaults to false. |
| `notes` | Tuple of evidence notes, empty by default. |

An `Accounting(status, message=None, jobs=(), steps=())` record has status `available` for a successful query (including an empty one), `unavailable` for a failed query, or `not_supported` if the driver or site lacks accounting. For an unavailable query, preserve the diagnostic in `message`. The `jobs` and `steps` tuples hold scheduler-specific parsed rows when available.

A `Capacity(site, scheduler, observed_at, complete, summaries, error=None)` record uses the same site, driver, timestamp, completeness and error fields. `summaries` is a read-only copy of a mapping from query names to parsed summaries.

Validate the entire output of a scheduler snapshot before treating it as complete. On request failure, return an incomplete record with the error and no executions. On command, receipt, or parse failure, set `complete=False` and give the error even if other queries supplied valid evidence. A missing execution in an incomplete poll carries no evidence of disappearance. A terminal verdict for a missing job requires positive evidence such as an accounting row or an exit receipt.

## Example

A minimal queue-only driver can declare `capabilities = frozenset({"observe"})`. For a scheduler whose queue command prints one `ID STATE` row per job, send its `argv` with the selected account, check the return code, and pass stdout to a pure parser. Map native state strings such as `ACTIVE` to `running` and `DONE` to `succeeded`, retaining the original value in `JobEvidence.scheduler_state`. A job written as `42 ACTIVE` with no array or restart information becomes `{("42", None, 0): Execution(JobEvidence(scheduler_state="ACTIVE", restart=0), "running")}`. Use `Accounting("not_supported")` for a scheduler with no accounting, and pass receipt sources to the endpoint even when querying only the queue.

The runnable example queries the given account for an active or terminal snapshot over a framed local session. It preserves a matching receipt in the scheduler row's evidence and treats a nonzero receipt paired with `DONE` as `failed`. See [the toysched driver](../tests/drivers/example_driver.py).
