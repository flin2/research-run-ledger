# Quick start

Run one Slurm job from a Linux or macOS workstation. The workstation holds the ledger's SQLite store, and the Slurm site runs the job over SSH.

- Install `rrun` ([installation](../README.md#install)) and have Git with a commit identity configured.
- Have a working SSH alias called `example-cluster` for your Slurm account. The account needs Bash, Python 3.8 or newer, Slurm commands and writable run and scratch directories shared by the login and compute nodes.
- Have a writable directory on a separate mounted filesystem for the manifest backup that `clean` requires when everything you fetch stays on the store's workstation.

## Configure the workstation and the site

Download the [example files](examples/). Set `examples` to the absolute path to that directory. Start with a fresh `rrun` configuration directory. In your copy of `config.toml`, replace `/mnt/backup-disk/rrun` in both backup entries with your backup directory. In `sites/example-cluster.toml`, replace `alice`, `login.example.org`, the Python path, both storage paths and `general` with the values for your site. The site file's `hostnames` must match exactly what `hostname` prints on the login host, often a short name rather than the full domain name; `rrun site check` reports the name it saw. Keep the key `example-cluster` for this example. Set `process_tracking` to match your site's Slurm setup.

```bash
examples=/path/to/research-run-ledger/docs/examples
config_dir="${XDG_CONFIG_HOME:-$HOME/.config}/rrun"
mkdir -p "$config_dir/sites"
cp "$examples/config.toml" "$config_dir/config.toml"
cp "$examples/sites/example-cluster.toml" "$config_dir/sites/"
rrun site check example-cluster
```

## Create a project

Create a Git repository and register it with the ledger. The payload writes one file into the run directory. Commit the project file, script and spec so `rrun submit` can stage a verified snapshot.

```bash
mkdir "$HOME/example-project"
cd "$HOME/example-project"
git init
rrun project init --key example-project --site example-cluster
cp "$examples/run.toml" run.toml
cat > run.sh <<'SH'
#!/bin/bash
set -eu
printf 'Hello from the run\n' > "$DIR_RUN/output/hello.txt"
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

```bash
rrun backup create
rrun clean ./hello --plan
rrun clean ./hello
rrun show ./hello
```

## Give the project its own ledger

The steps above used the default ledger. To keep future runs in a managed ledger on the same workstation, bind the project and commit the changed project file. The `hello` run stays in the default ledger. From the bound project, `ls` can find it and you can select its ledger explicitly.

```bash
rrun ledger init
git add .rrun/project.toml
git commit -m "Bind example project to its own ledger"
rrun config show
rrun ls --project example-project --all
rrun --ledger default show example-project/hello
```

Update every checkout and workstation before submitting again. For a shared SSH home or a ledger that travels with a synced project tree, follow the [project ledger guide](ledgers.md).
