# Scheduler fixtures

All fixtures are anonymized. Scheduler versions are unknown.

- `slurm/accounting-capture-*` contains recorded accounting output; `slurm/framed-capture-*` contains its original capture format.
- `slurm/requeue-*` contains two accounting executions for a purged job, `slurm/array-*` contains a failed task among successful tasks, `slurm/queue-*` contains live queue rows, and `slurm/unavailable-*` records an accounting error.
- `torque/capture-*` contains recorded output. One mixed-output capture has diagnostic text interleaved with the XML, and two running captures contain multiple XML documents. The corresponding mixed stdout capture is one complete document. `torque/purged-*` is an empty complete snapshot and `torque/truncated-*` is deliberately incomplete.
- `direct/units-*` contains systemd property blocks. `direct/receipts-*` uses the scheduler exit-file listing as a temporary stand-in; R1.3 owns direct execution receipts and their mapping to units.

The Torque captures replace identifying job IDs' server suffixes, queue names, execution hosts, names, owners, groups, servers, hosts and paths with neutral values. Unparsed fields containing free text or identifying details are neutralized: `Variable_List`, `submit_args`, and any host or path values within `cpuset_string`, `memset_string`, `hostlist.0`, `Error_Path`, `Output_Path`, `init_work_dir`, and `Shell_Path_List`. Other unparsed fields generalized during sanitization are `Checkpoint`, `Join_Path`, `Keep_Files`, `Mail_Points`, `Rerunable`, `fault_tolerant`, `queue_type`, and `thread_usage_policy.0` where their values are not among standard forms.
