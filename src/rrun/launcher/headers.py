# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Generate short Bash scheduler headers."""

import os
import shlex


def header(driver, *, python, run_dir, job_name, directives, options=()):
    """Return a header whose interpreter failure is itself an exit receipt; `options` are the interpreter's."""
    if driver not in {"slurm", "torque", "direct"}:
        raise ValueError("unknown driver")
    if not os.path.isabs(python) or not os.path.isabs(run_dir):
        raise ValueError("interpreter and run directory must be absolute")
    if not isinstance(directives, (tuple, list)) or any("\n" in line or "\r" in line for line in directives):
        raise ValueError("directives must be single lines")
    if driver == "slurm":
        ident = """job=${SLURM_ARRAY_JOB_ID:-${SLURM_JOB_ID:-}}
index=${SLURM_ARRAY_TASK_ID:-}
restart=${SLURM_RESTART_COUNT:-0}
[[ $job =~ ^[0-9]+$ && $restart =~ ^[0-9]+$ && ( -z $index || $index =~ ^[0-9]+$ ) ]] || exit 1
stem=$job${index:+.$index}.r$restart
task=$job${index:+.$index}"""
    elif driver == "torque":
        ident = """raw=${PBS_JOBID:-}
[[ $raw =~ ^([0-9]+)(\\[([0-9]*)\\])?(\\.[A-Za-z0-9_.-]+)?$ ]] || exit 1
job=${BASH_REMATCH[1]}
index=${PBS_ARRAYID:-${PBS_ARRAY_INDEX:-${BASH_REMATCH[3]}}}
restart=${PBS_RESTART_COUNT-0}
[[ $restart =~ ^[0-9]+$ && ( -z $index || $index =~ ^[0-9]+$ ) ]] || exit 1
stem=$job${index:+.$index}.r$restart
task=$job${index:+.$index}"""
    else:
        ident = """job=${RRUN_DIRECT_JOB_ID:-}
restart=${RRUN_DIRECT_RESTART_COUNT:-0}
[[ $job =~ ^direct-[0-9a-f]{12}(_[0-9]+)?$ && $restart =~ ^[0-9]+$ ]] || exit 1
stem=$job.r$restart
task=$job"""
    py, run, name = map(shlex.quote, (python, run_dir, job_name))
    if driver == "torque":
        failure = r"""automatic=0
if [[ ! ${PBS_RESTART_COUNT+x} ]]; then
  automatic=1
  restart=0
  suffix=$job${index:+.$index}
  for file in "$run/state/attempt_started.$suffix.r"* "$run/state/exit_status.$suffix.r"*; do
    [[ -e $file || -L $file ]] || continue
    count=${file##*.r}
    if [[ $count =~ ^[0-9]+$ ]] && (( 10#$count >= restart )); then restart=$((10#$count + 1)); fi
  done
fi
while :; do
  stem=$job${index:+.$index}.r$restart
  attempt=$run/state/attempt_started.$stem
  if (set -C; : > "$attempt") 2>/dev/null; then break; fi
  if (( automatic )) && [[ -e $attempt || -L $attempt ]]; then
    restart=$((restart + 1))
  else
    printf 'launcher error: cannot claim attempt %s\n' "$stem"
    exit 1
  fi
done
if ! date +%s > "$attempt"; then
  printf 'launcher error: cannot write attempt %s\n' "$stem"
  (set -C; printf '1\n' > "$run/state/exit_status.$stem") || :
  exit 1
fi""".splitlines()
    else:
        failure = []
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            *directives,
            "set -u",
            ident,
            f"run={run}",
            # One log per job or array task: a Torque rerun learns its restart number only when it claims the attempt.
            'exec >> "$run/state/launcher.$task.log" 2>&1',
            f"if {py} -c 'pass'; then",
            "  shopt -s execfail",
            f'  exec {" ".join([py, *map(shlex.quote, options)])} "$run/launcher.py" "$run" {name}',
            "fi",
            'printf "launcher interpreter could not start\\n"',
            *failure,
            '(set -C; printf "127\\n" > "$run/state/exit_status.$stem")',
            "exit 127",
            "",
        ]
    )


def seal_header(driver, *, python, run_dir, job_name, directives):
    """Render the independent seal job using already-rendered directives."""
    if driver not in {"slurm", "torque", "direct"}:
        raise ValueError("unknown driver")
    if not os.path.isabs(python) or not os.path.isabs(run_dir):
        raise ValueError("interpreter and run directory must be absolute")
    if not isinstance(directives, (tuple, list)) or any("\n" in line or "\r" in line for line in directives):
        raise ValueError("directives must be single lines")
    py, run, name = map(shlex.quote, (python, run_dir, job_name))
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            *directives,
            "set -u",
            f"export RRUN_SEAL_JOB={name}",
            f"exec {py} {run}/seal.py {run}",
            "",
        ]
    )
