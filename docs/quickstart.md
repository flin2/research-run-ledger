# Quick start

Run one Slurm job from a Linux or macOS workstation. The workstation holds the ledger's SQLite store, and the Slurm site runs the job over SSH.

- Install `rrun` ([installation](../README.md#install)) and have Git with a commit identity configured.
- Have a working SSH alias called `example-cluster` for your Slurm account. The account needs Bash, Python 3.8 or newer, Slurm commands and a writable run directory shared by the login and compute nodes.
- Have a writable directory on a separate mounted filesystem for the manifest backup that `clean` requires when everything you fetch stays on the store's workstation.

## Configure the workstation and the site

Download the [example files](examples/). Set `examples` to the absolute path to that directory. Start with a fresh `rrun` configuration directory. In your copy of `config.toml`, replace `/mnt/backup-disk/rrun` in both backup entries with your backup directory. In `sites/example-cluster.toml`, replace `alice`, `login.example.org`, the Python path, the storage root and `general` with the values for your site. The site file's `hostnames` must match what `hostname -f` prints on the login host; `rrun site check` reports the name it saw. Create the storage root on the cluster; `rrun site check` fails while it does not exist. Keep the key `example-cluster` for this example. Set `process_tracking` to match your site's Slurm setup. The example keeps each job's scratch in the run folder; [site files](sites.md#scratch) lists the other places.

```bash
examples=/path/to/research-run-ledger/docs/examples
config_dir="${XDG_CONFIG_HOME:-$HOME/.config}/rrun"
mkdir -p "$config_dir/sites"
cp "$examples/config.toml" "$config_dir/config.toml"
cp "$examples/sites/example-cluster.toml" "$config_dir/sites/"
rrun site check example-cluster
```

## Create a project

Create a Git repository and register it with the ledger. `project init` writes `.rrun/project.toml`, which records the site and the [ledger choice](ledgers.md#choose-a-ledger). The payload writes one file into `DIR_OUTPUT`. Commit the project file, script and spec so `rrun submit` can stage a verified snapshot. [Runs](runs.md) describes every key of a spec and what a payload finds.

```bash
mkdir "$HOME/example-project"
cd "$HOME/example-project"
git init
rrun project init --key example-project --site example-cluster
cp "$examples/run.toml" run.toml
cat > run.sh <<'SH'
#!/bin/bash
set -eu
printf 'Hello from the run\n' > "$DIR_OUTPUT/hello.txt"
SH
chmod +x run.sh
git add .rrun/project.toml run.toml run.sh
git commit -m "Add example run"
```

## Submit, wait and retrieve

`submit` prints the run ID and scheduler job ID. The spec also labels this run `hello`, so `./hello` selects it in the current project. `wait` checks for completion and for the expected output. `fetch` verifies the sealed outputs and logs, then writes them with a `run-card.json` under `runs/` in the project. `show` reads the saved evidence from the ledger.

```bash
rrun submit run.toml
rrun wait ./hello --deadline 30m
rrun fetch ./hello
rrun show ./hello
```

## Clean the site

Back up the store and seal manifest to the configured backup directory. Review the cleanup plan, then clean and check the record. `clean` checks that the jobs have stopped and that the current seal was retrieved and has a qualifying off-disk manifest copy. The retrieved files stay in the project. `show` displays `cleaned` as the site data state.

The job that seals the outputs can still be ending when `wait` returns. If `clean` then refuses with `writer-stopped evidence is incomplete`, run `rrun reconcile` and repeat the command.

```bash
rrun backup create
rrun clean ./hello --plan
rrun clean ./hello
rrun show ./hello
```

## Give the project its own ledger

The steps above used the default ledger. To keep future runs in a managed ledger on the same workstation, bind the project and commit the changed project file. The `hello` run stays in the default ledger, and `ledger init` prints how to reach it and how to go back. From the bound project, `ls` can find it and you can select its ledger explicitly.

```bash
rrun ledger init
git add .rrun/project.toml
git commit -m "Bind example project to its own ledger"
rrun config show
rrun ls --project example-project --all
rrun --ledger default show example-project/hello
```

Update every checkout and workstation before submitting again. For a shared SSH home or a ledger that travels with a synced project tree, follow the [project ledger guide](ledgers.md).
