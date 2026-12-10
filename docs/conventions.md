# Shared Conventions

Conventions version: 1

This file is identical in HopCopy and ResearchRunLedger. Each package implements it separately and tests itself against `tests/conventions/conventions.json`. Any change is made in both repositories in the same step and raises the version.

## Sites and Configuration

- **A site is one account on one machine or cluster.** The workstation itself is a site: for the ledger, where local runs execute; for HopCopy, one end of a push or pull.
- **Each tool has its own configuration directory, named after its command, and its own state directory.**

  ```text
  ~/.config/rrun/config.toml        this workstation: aliases, where the store is, the optional transfer command
  ~/.config/rrun/sites/KEY.toml     one file per site
  ~/.config/hopcopy/config.toml     this workstation: aliases, size confirmation, history, guard
  ~/.config/hopcopy/sites/KEY.toml  one file per site
  ```

- **`config.toml` belongs to one workstation and is not shared.** Its `[alias]` maps site keys to this workstation's SSH aliases, because the same account may have a different alias on each workstation (`cluster1` on one, `cluster1-gw` through a gateway on another). On a workstation that is itself a site, that key maps to `"local"`.
- **The ledger's store is where the user chooses.** Each workstation's `config.toml` sets `[store] home = "local"` (a store on this machine, the default, so a single workstation works with no setup) or a site key (a store on another machine, reached over SSH, where the installed package answers).
  - Recommended: one store, on a machine that is always on, used by every workstation, so there is one record of what ran.
  - A user may instead keep a store per workstation. The cost: stores are never merged, each is its own record, and a run is visible only from the store that registered it.
  - Each store claims its run root on a site, and a second store is refused there. Two stores therefore need different run roots, so that one store's cleanup cannot remove a snapshot the other still uses.
  - Everything else about the store (idempotent writes, spool, journal, backup, restore, the commit sequence) is the same either way. "The home machine" in the package documents means the machine that holds the store, never a named host.
- **A site file holds facts about one account for one tool,** contains no secrets and can be shared between workstations. Since a site file belongs to one tool, its tables carry no tool prefix, and the tool refuses unknown keys.
- **Tables.** `[site]` and `[ssh]` are common vocabulary, with the same keys in both tools so they can be copied; the rest belong to one tool.

  | Table | In | Holds |
  | --- | --- | --- |
  | `[site]` | Both tools' site files | Key, title, expected `user`, `hostnames` as glob patterns so pooled login nodes match, date verified |
  | `[ssh]` | Both tools' site files | Default alias, `fresh_login`, `login_shell`, `python` |
  | `[scheduler]`, `[storage]`, `[submit]`, `[capabilities]`, `[seal]`, `[transfer]` | ResearchRunLedger | Scheduler driver, storage places, submission defaults, capabilities, seal settings, direct limit |
  | `[work]`, `[route]`, `[relay]` | HopCopy | Work directories and synchronized roots, route policy, nonsecret relay facts |
  | `[notes]` | Either, optional | Dated evidence for people; read by neither tool |

  - **The duplication is the price of independence.** The account facts are written once per tool, and each tool's `site check` validates its own file.
- **Samples use placeholder values** (site `cluster1`, user `alice`, partition `general`, paths such as `/scratch/$USER/runs`). The full site file of each tool is in the ledger's documentation and HopCopy's documentation.

  ```toml
  schema = 1

  [site]
  key = "cluster1"
  title = "Example University HPC"
  user = "alice"                        # expected account, asserted on every session
  hostnames = ["login*.cluster1.example.edu"]
  verified = "2026-12-01"

  [ssh]
  alias = "cluster1"                    # default; config.toml maps a workstation's own alias
  fresh_login = true                    # polls use a new login, never a shared connection
  login_shell = true                    # commands run under bash -l
  python = "/usr/bin/python3"           # 3.8 or newer; runs every shipped script
  ```

- **Defaults are neutral.** The store is `local`; the ledger's built-in copy has no size limit; there is no relay unless a site file has `[relay]`; retention keeps everything; there is no scheduled cleanup; run kinds are configurable (three names ship as defaults and a user may define others).
- **Capabilities replace special cases keyed on server names.** What the old code decides with a branch on a server's name becomes a site setting: login shell and fresh login in `[ssh]`; process tracking, node-local scratch, scheduler record lifetime, quota command and writer attestation in the ledger's `[capabilities]`.
- **Scheduler drivers are an interface.** Slurm and Torque ship, and a direct driver runs jobs on a Linux machine under systemd user units. The interface is documented in the ledger's documentation, so anyone can add another scheduler (PBS Pro, LSF, SGE). A driver supplies submit, observe, accounting, cancel, alter, capacity and its capability flags.
- **Identity is asserted at the start of every session, one way.** The session runs `id -un` and `hostname -f` on the site and compares them with `user` and `hostnames`. Each run and each transfer attempt freezes the account and the `hostnames` patterns, and records the host actually seen.
  - A later session must show the same account and a host that matches the patterns. It need not be the same login node, so a pool of login nodes is one site.
  - In the tools these packages grew out of, the transfer client trusts environment variables and short host names, the ledger's sync and staging check nothing, and its cleanup demands an exact host match.
- **Storage places belong to the ledger** and are resolved once and frozen as absolute paths. Its `[storage]` lists the run root and named scratch places, or names a resolver: an external command that prints the same table as JSON. Neither package imports such a tool.
  - HopCopy's work directories are its own setting, `[work] parents`, one per filesystem.
- **Synchronized folders.** HopCopy's `synced_roots` names folders kept by any sync client (OneDrive, iCloud, Syncthing).
- **Configuration precedence:** flags, then the project's file, then the site file, then built-in defaults. `config show` prints the effective settings and where each came from.

## Sessions

- **Why one set of rules.** The code audits found five different ways of running code over SSH in the tools these packages grew out of: the ledger's transport, its sync, `stage.sh`, the waiter and the transfer client. They differ in options, timeouts, connection sharing, interpreter discovery and identity checks, and the audits judged the differences accidental.
- **What each tool's session code provides** for every contact with a site:
  - an SSH option profile (BatchMode, connect timeout, keepalive) with fresh login or a shared connection chosen per site;
  - an optional login shell and the site's named interpreter;
  - the identity assertion described under [Sites and Configuration](#sites-and-configuration);
  - one session per site per operation, with the code sent once;
  - framed requests and replies with a random boundary, where only whole sections are applied, so a truncated reply is never half-used;
  - a timeout on the remote side as well as on the client side;
  - a second channel for payload bytes;
  - one error taxonomy: `unreachable`, `auth`, `host_key`, `stale_shared_connection`, `identity_mismatch`, `interpreter_missing`, `remote_timeout`. An `identity_mismatch` exits 3 (refused: the site is not the account the file names); the others exit 4 (unreachable).
- **Nothing of either tool is installed on a cluster or a transfer endpoint.** All endpoint code ships inside each package as real files, not string literals, and travels over the session, so the endpoint always runs the controller's version. The machine that holds the ledger's store is a workstation with ResearchRunLedger installed.
- **What a site needs:** SSH key login, Bash, Python 3.8 or newer, its scheduler commands (for the ledger), and on a site with a relay, rclone and its configuration. If that configuration is encrypted, HopCopy's site file names a command that prints its password (see HopCopy's documentation).

## Command Kinds and Output

- **Three kinds of command, kept apart.**
  - A *read* answers from saved state, contacts nothing and changes nothing.
  - An *observation* contacts a site, is read-only there, and stamps its answer with the time observed. (v1 called this a "probe"; the word is also a run kind.)
  - An *action* changes something and returns an identifier that survives a lost reply.
- **Names for remote things.** `SITE:PATH` for a file and `SITE:JOBID` for a scheduler job, where `SITE` is a site key. Only a registered site key before the colon counts as remote.
- **Text for people by default.** `--json` gives one envelope for every command of both tools; no command prints a different shape.

  ```json
  {"schema": 1, "ok": false, "result": null,
   "error": {"code": "credential_timeout", "message": "...", "retry": true, "fix": "hopcopy site unlock cluster1"}}
  ```

  - `error.code` is a stable string naming the specific case, `retry` says whether retrying can help, and `fix` names the command that recovers.
  - Lists carry a cursor.
  - **Streams are the one stated exception.** A command that follows something (`rrun events --follow`, `hopcopy follow`, progress under `--json`) prints one event object per line, each carrying `schema`, and ends with the standard envelope.

## Exit Codes

One table for both tools, by what the caller should do next. The specific case is the stable `error.code` (for example `credential_timeout`, `destination_exists`, `no_space`, `not_eligible`).

| Code | Class | Meaning | What to do |
| --- | --- | --- | --- |
| 0 | done | Complete and verified | Nothing |
| 1 | failed | A definite negative result: a job failed or was cancelled, expected outputs unmet, a verification mismatch, a source that changed while copying | Change something, then start again |
| 2 | usage | Bad arguments or configuration; nothing was contacted or changed | Fix the command |
| 3 | refused | A precondition or policy blocks the action (destination exists, not eligible, busy, no space, confirmation needed); nothing changed | Meet the named condition |
| 4 | unreachable | A site, the store, the relay or a credential is not available | Apply the named fix, then retry or resume |
| 5 | unknown | The outcome cannot be established from the evidence | Do not repeat; run the named reconcile command |
| 6 | incomplete | The result stands but something is still owed: cleanup pending, a write spooled and not yet acknowledged, a site not checked, part not retrieved | Run the named follow-up |
| 7 | deadline | A wait reached its limit; the work continues | Wait again |
| 9 | internal | A defect in the tool | Report it |
| 130, 143 | interrupted | Stopped by a signal | Resume by ID |

- **The tools these packages grew out of have four tables.** The ledger exits 2 for every error, and 0 for a write that was only spooled or a sync that could not check a server; the waiter has its own table; the transfer client overloads 2, 5, 6, 7 and 9; `stage.sh` has a fourth numbering (3 to 10, and 20), and rclone's own codes pass through it on an upload failure.
- **In the new packages** the two silent zeros become 6, and every overloaded case becomes one class plus its own `error.code`.
- **When several classes apply** to one command (a `wait` on several runs), the one that needs attention first is returned: unknown, then unreachable, then failed, then deadline, then incomplete.

## Callers

- **Who is calling is recorded, never invented.**
  - A person at a terminal is recorded from the login name.
  - An agent or a script identifies itself through documented environment variables (`RRUN_ACTOR`, `HOPCOPY_ACTOR`, giving tool, session and model) or the matching flags; no command requires them.
  - Recognizing particular agent tools by their own environment variables is a small optional table, not a requirement.
  - A timer is the system actor.
  - A non-interactive caller that gives no identity is recorded as an unidentified script of that user on that host; it is not refused.

## Optional Surfaces

Each is optional, implemented by each tool for itself, and built on the commands and the JSON envelope above.

- **An MCP server over stdio** (`rrun mcp`, `hopcopy mcp`) with typed tools for hosts that speak MCP.
- **`guard`** is a classifier for a proposed shell command that any agent host's hooks can call; the protected sites come from configuration, not from host names in code.
- **Notify hooks** run configured commands when something finishes, with the event as JSON on standard input, after the verdict is saved.
- **The ledger's event feed and report.** `rrun events` streams what happened to runs, and `rrun report` writes a plain self-contained HTML page with no host-specific theme.

### Hosts and Panels

- **A panel or plugin needs exactly these surfaces:** `--json`, the event feed, notify hooks, the MCP server and the report. Neither package contains code for a particular host.
- **A group's own panel is one such consumer.**

## Settled Details

- **Envelope** (OP-4): Every `--json` result is one object with exactly `schema` (1), `ok`, `result`, and `error`. `ok` is true exactly when `error` is null. A non-null `error` has exactly `code`, `message`, `retry`, and `fix`, where `fix` is a command or null. On a nonzero exit, `result` is filled where there is one and null otherwise.
- **Event lines:** Each line is one object with `schema` (1), `event` (a lowercase name), and the event's own fields; it never has `ok`. The stream ends with the envelope, which is the last line.
- **Lists:** A list result has `result.items` and `result.cursor`; the cursor is an opaque string and is null after the last page.
- **Configuration precedence in practice:** a tool without a project file skips that level. The workstation's `config.toml` `[alias]` table names this workstation's SSH alias for a site and takes the place of the site file's `[ssh] alias`, which is only the default; `"local"` means the workstation itself.
- **Observations:** An observation carries `observed_at` in UTC as `YYYY-MM-DDTHH:MM:SSZ`.
- **Callers** (OP-5): The actor variable (`RRUN_ACTOR` or `HOPCOPY_ACTOR`) and the `--actor` flag take `tool=NAME,session=ID,model=NAME`; each item is optional, with an optional `kind=system`. An unknown item, a repeated item, or an empty value is a usage error. The recorded actor has `kind` (`person`, `agent`, `script`, or `system`), `login` (from the process's user ID, never from environment variables), `host`, and `tool`, `session`, and `model` (null when not given). The kind is `system` when the value says so; otherwise it is `agent` when a value gives `model`, and `script` when a value gives no `model`. With no value, it is `person` when standard input is a terminal, else `script` with `tool` null (an unidentified script of that user on that host).
- **Session error names:** `unreachable`, `auth`, `host_key`, `stale_shared_connection`, `interpreter_missing`, and `remote_timeout` map to `unreachable`; `identity_mismatch` maps to `refused`.
