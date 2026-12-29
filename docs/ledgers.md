# Project ledgers

A ledger is one record of runs. A project uses the default ledger, which projects share, or a ledger of its own. Give it its own when you want a separate run history or need the history to travel with a synced project. Several projects can share one ledger.

| Placement | Where the store lives | Access from another workstation |
| --- | --- | --- |
| Managed | In `NAME-ID/` under `[store] ledgers` on the configured home machine | Over SSH to the home machine, which coordinates writes |
| In the project | In `.rrun/ledgers/NAME-ID/` in the project's main checkout by default | By syncing the whole directory, with one active workstation at a time |

Upgrade every workstation, the store home machine and the installations used by scripts to 0.2.0 or newer before adding `[store] ledgers` or submitting again. A 0.1.x home cannot register the new run names and rejects the new configuration key, which can appear on an SSH client as `store_unreachable`. A 0.1.x client can send commands to the default ledger even from a checkout of a bound project. Later versions add keys to the project file, which need the same care: see [new keys](sites.md#new-keys-and-older-installations).

## Choose a ledger

`rrun project init` records the choice in `.rrun/project.toml`. `rrun ledger init` changes it later.

| Ledger | With `project init` | With `ledger init` |
| --- | --- | --- |
| The default ledger | `--default-ledger`, or no flag | `--default` |
| A managed ledger of its own | `--own-ledger` | no flag |
| A ledger of its own in the project tree | none | `--in-project` |
| Another ledger | `--join LEDGER` | `--join LEDGER` |

- `LEDGER` is a managed ledger's name or `NAME-ID`, or the directory of a project, such as `..`. Joining a project that chose the default ledger chooses the default ledger.
- The default ledger is written as `name = "default"` under `[ledger]`.
- With `new_projects = "own"` under `[store]` in `config.toml`, `project init` without a flag gives a new project a ledger of its own. Inside another project, it also prints the command that joins that project's ledger instead. The default value is `"default"`.
- With that setting, `submit` and `project init` without a flag refuse a project file that states no choice, until `rrun ledger init` makes one.
- `ledger init` can be run again to change the choice. Commit the project file after each change and update every checkout.
- The choice of the default ledger names no store. On a workstation whose default store does not hold the project, `rrun` reports that it is not registered in this central ledger. `rrun ledger init --default` registers it.

## Go back to an earlier ledger

Earlier runs stay in the ledger that recorded them. After a change, `ledger init` prints `Keep:` lines that say how to reach them and how to go back.

| Earlier ledger | Reach its runs | Go back |
| --- | --- | --- |
| The default ledger | `--ledger default` | `rrun ledger init --default` |
| A managed ledger | `--ledger NAME-ID` | `rrun ledger init --join NAME-ID` |
| A ledger in the project tree | only by going back | `rrun ledger init --in-project --store-id ID` |

- `rrun ledger init` without a flag does not go back to a managed ledger: it would create one of the same name, and the name is taken.
- `ledger init` refuses to leave a ledger inside the project folder while that ledger holds runs that are unfinished or still have data on a site.

## Create a managed ledger

On the home machine, `[store] home` is `"local"`. `[store] path` points to the default ledger and `[store] ledgers` is the directory for live managed ledgers. For SSH access, install `rrun` on the home machine's SSH session `PATH` and set `[store] home` to its site key on each client. Set the store directories and the backup targets on the home machine. [Local configuration](examples/config.toml) · [SSH client configuration](examples/config-remote.toml)

From the root of an initialized Git project, run the following. You can use the [quick start](quickstart.md#create-a-project) to set up the site and project.

```bash
rrun ledger init
```

This creates a ledger on the configured home machine and registers the project before writing the binding. The name defaults to the project key. Use `--name NAME` to choose another unused name. Use `rrun ledger create NAME` to create a managed ledger for later joins.

If the binding is interrupted after managed store creation, repeating `rrun ledger init` fails because the name is taken. Find that store's ID with `rrun ledger ls` and finish with `rrun ledger init --store-id ID`. This recovery form only accepts an empty ledger or one registered to this project.

## Create a ledger in a synced project

Run the following from the root of an initialized Git project in a synced folder.

```bash
rrun ledger init --in-project
```

If binding is interrupted after in-project store creation, repeating `rrun ledger init --in-project` can create a second store with the same name. Find the original `NAME-ID` directory in `.rrun/ledgers/` in the project's main checkout and run `rrun ledger init --in-project --store-id ID` with that exact ID.

The binding's `path` names the directory containing `NAME-ID`, relative to the repository's main checkout. Linked Git worktrees share that ledger. A separate clone needs the complete `NAME-ID` directory under that path before it can use the ledger. The ledger directory ignores itself in Git, and `git clean -x` can remove it. Restore from backup if you lose it. [Example project file](examples/.rrun/project.toml)

Keep the full ledger directory available locally on each machine and include it in sync, including its hidden files and manifests. Each workstation keeps its own client state, including pending writes and the journal. Configure the same backup targets on all workstations, such as a common `rclone:` location or a `dir:` path on a shared mount. To qualify for site cleanup, a copy of the manifest must be verified on a configured backup target. A synced project folder or a retrieval on another workstation cannot satisfy that check.

Run `rrun reconcile` and `rrun backup create` from the project on the active workstation. If you schedule these commands, pause the schedule before handing over.

## Join a ledger and commit the cutover

To share an existing managed ledger, run `rrun ledger init --join NAME` from the joining project. To share the ledger of another bound project, give its directory. For example, from a nested repository run `rrun ledger init --join ..` to join the parent project's ledger. Each project needs a distinct project key in the shared ledger. A refused registration leaves the choice as it was. If a join was interrupted, repeat it.

If the project tracks the 0.1.x `rrun-project.toml`, run `git rm -- rrun-project.toml` after creating or joining the ledger. This stages the deletion for the binding commit. A checkout with both project files is refused.

Commit the binding and check the selected ledger.

```bash
git add .rrun/project.toml
git commit -m "Bind project ledger"
rrun config show
rrun ledger ls
```

Update every checkout and workstation before the next submission. The tracked binding names the ledger and pins its store ID. `rrun` refuses to open a missing database or one with a different ID. A workstation that has seen the binding also remembers it. It refuses to submit from a checkout without the binding, such as an older one, until you select the remembered ledger or `--ledger default`, or run `rrun ledger init --default` or `rrun ledger unbind`. Selecting the remembered ledger lets you rerun that exact commit without editing its project file. A checkout that still names a ledger which this workstation left with `rrun ledger init` or `rrun ledger unbind` keeps using that ledger, and does not bring it back for the other checkouts. A workstation that has never seen the binding can still submit an old checkout to the default ledger, unless its `new_projects` is `"own"`.

## Work with runs after binding

From the bound project, a new submission uses its ledger. Earlier runs stay in the default ledger. With no selector, `ls` and `summary` include both ledgers and `show` and `report` search both. Use `./HANDLE` for the project ledger or use `--ledger` to disambiguate. Check for a skipped default ledger if your home machine is unreachable. These commands show the `hello` run left in the default ledger by the [quick start](quickstart.md).

```bash
rrun ls --project example-project --all
rrun show example-project/hello
rrun --ledger default show example-project/hello
```

Commands such as `submit --resume`, `wait`, `fetch`, `cancel` and `clean` act in one ledger. Select `--ledger default` to continue work on a run left there. A managed ledger can also be selected by `--ledger NAME` or its full `NAME-ID` outside a project. An in-project ledger is accessed from a project bound to it. An event cursor belongs to one ledger. A run action owned by another session still requires `--takeover REASON`.

For either placement, run files on a site live under `ROOT/_ledgers/NAME-ID/`, and backups go under `ledgers/NAME-ID/` on each configured target. Make the target base available before backing up. On the home machine use `--all-ledgers` with `rrun reconcile`, `rrun backup create`, `rrun backup verify` or `rrun retention plan` and `rrun retention apply` to cover the default and all managed ledgers. Run `rrun service print --all-ledgers` there to regenerate the maintenance timers or see the commands to schedule.

## Hand over a synced ledger

Only one workstation should use the ledger at a time. A background waiter can write as soon as a job changes state, even while no one is typing.

1. On the outgoing workstation, stop scheduled commands for the ledger and let foreground commands finish. Use `rrun watch ls` to find local waiters for this ledger and `rrun watch stop WATCH_ID` for each. Stopping the waiter leaves the site jobs running.
2. In the project run `rrun ledger ls --json` and find the row for this ledger. Wait for `"settled": true` with no active waiters and no remaining write-ahead log (WAL). On the outgoing workstation, `"wal_folded": true` means SQLite incorporated a lingering WAL into the database during this check. If a reader or writer still holds it open, let that process finish and check again.
3. Leave the outgoing workstation idle. Wait for the sync client to finish uploading there and downloading on the receiving workstation. Confirm the whole ledger directory, including its manifests, is available locally on the receiver.
4. Before the first `rrun` command or SQLite open on the receiver, inspect the `NAME-ID` directory with a file listing. Both `store.sqlite3-wal` and `store.sqlite3-shm` must be absent. Only then run `rrun ledger ls --json` and check the bound ledger's row for `"settled": true` and `"wal_folded": false`. Keep the outgoing workstation idle until you hand back.

If either sidecar is present on receipt, or the receiver reports `"wal_folded": true`, stop and pause sync. Opening a stale WAL can replace newer data in the main database. Preserve both complete ledger directories, including any sidecars, and both local client journals. Compare the receiver's copy with the settled sender and finish syncing the confirmed copy, or restore a verified backup before resuming.

The settled row covers this workstation's waiters and the local WAL. Check foreground activity and the sync client's status yourself. SQLite locks coordinate processes on one workstation. Two workstations can both commit during the sync delay, leaving divergent copies or a silent overwrite.

## Handle a sync refusal

- `ledger_diverged` means this workstation's most recent acknowledged request is missing or at a different commit sequence. The check applies before writes, including writes from a waiter, and is suspended during restore replay. A workstation with no saved write has nothing to compare. A missing backup record is outside that check, as is an earlier lost request when that workstation's last request survives.
- `ledger_conflict` can mean an unexpected database or WAL file beside the store, or SQLite damage. The SQLite quick check runs before writing to a database whose latest request came from another client, once per observed latest request on that workstation. It cannot find a missing WAL or tell which intact copy is newest. A sync client may overwrite a file without leaving a second copy.

Stop all use of the ledger and pause sync while investigating. Preserve complete copies of the ledger directory from the affected machines, including their WALs and manifests, and keep their local journals. To keep an intact copy, place its complete `NAME-ID` directory under the binding's `path` and move stray database files and their sidecars outside that live directory. If you cannot identify a complete copy, restore a verified backup. Keep the other copies for inspection. Settle the selected ledger and sync the whole directory before resuming elsewhere. `rrun` does not merge divergent histories. Jobs recorded only in a discarded copy can still be running, and their outputs can still occupy the site. Use the scheduler and the preserved records to account for those jobs.

If the selected store lacks this workstation's acknowledged write and you accept losing that history, run the following from the project on that workstation after resolving stray files.

```bash
rrun repair diverged --accept --reason 'Keep the selected synced copy'
```

The command puts the local journal, pending writes and their acceptance record in a dated directory under that ledger's client state. It adopts the chosen copy without replaying those writes. Retain the files for investigating missing runs. If this repair was interrupted, repeat it before doing a live restore. If you want to recover missing writes from a journal, use the backup and replay procedure instead of accepting divergence.

## Restore from backup

Run backup and restore on the home machine for managed ledgers, or from the project on its active workstation for an in-project ledger. Before a live restore, stop use of the ledger. For a synced ledger, stop use on every workstation, preserve copies and complete the restore on the machine that started it.

- In a bound checkout, `rrun restore` uses the pinned store ID and finds a backup on the configured targets. Use `rrun restore BACKUP` to choose a backup by name or by path to a local backup file. A backup with a different store ID is refused.
- From outside a bound checkout on the managed home, give both the name and ID, as in `rrun --ledger example-project restore --store-id 89abcdef0123456789abcdef01234567`. Use your actual ID from the tracked binding, especially if the store is missing. For a loose backup of uncertain origin, supply the intended `--store-id`.
- Use `rrun backup verify` while the store is available, or give a local backup file explicitly when the store is missing. To inspect a restored copy in isolation, use `rrun restore --to /path/to/new-inspection-directory`. Keep that directory outside live store locations and `.rrun/`.

A live restore can proceed after a sync refusal. If you preserved any conflict files elsewhere, remove them from the live directory before starting replay. If installation was interrupted, rerun the same restore on the machine that started it. A live restore opens a replay window. Use `rrun repair replay` with the affected client journals, inspect the result for held or refused writes and missing manifests, then close the window with `rrun repair replay --close --reason REASON` once you have reviewed what can be recovered. For synced ledgers, use one workstation at a time with the quiet handover above, including during replay.

## Unbind and retire a ledger

1. Stop new submissions to the ledger, finish active work and use `rrun clean --plan` with the relevant run handles before cleaning eligible site runs. Take and verify a final backup. For an in-project ledger, settle it while the project is still bound. Record the ledger name and ID, the project bindings and the backup location for future recovery.
2. From every bound project, run `rrun ledger init --default`, commit the change to `.rrun/project.toml` and update every checkout. This routes future submissions to the default ledger. `rrun ledger unbind` removes the choice instead, which a workstation with `new_projects = "own"` does not accept at submission. On a workstation that still remembers the old binding after receiving the commit, run the same command there to clear that memory.
3. Move the retired managed directory out of `[store] ledgers` on the home machine. For an in-project ledger, save the complete directory outside the synced tree and let the removal sync. Keep archived copies outside live store locations. A new ledger can reuse the name with a new store ID and separate site roots, client state and backups.
