# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Small POSIX scheduler used exclusively by tests."""

import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

ROOT = Path(os.environ["RRUN_STANDIN_STATE"])
TERMINAL = {"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "NODE_FAIL", "PREEMPTED"}


@contextlib.contextmanager
def locked(scheduler):
    directory = ROOT / scheduler
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield directory


def records(directory):
    return [json.loads(path.read_text()) for path in sorted(directory.glob("job-*.json"))]


def latest(rows):
    current = {}
    for row in rows:
        identity = (row["id"], row["index"])
        if identity not in current or row["restart"] > current[identity]["restart"]:
            current[identity] = row
    return list(current.values())


def save(directory, row):
    path = directory / f"job-{row['id']}-{row['index']}-{row['restart']}.json"
    temp = path.with_suffix(f".{os.getpid()}.tmp")
    temp.write_text(json.dumps(row))
    os.replace(temp, path)


def key(row):
    return (row["id"], row["index"], row["restart"])


def get(directory, identity):
    return next((row for row in records(directory) if key(row) == identity), None)


def spawn(scheduler, row):
    proc = subprocess.Popen(
        [sys.executable, __file__, "_worker", scheduler, str(row["id"]), str(row["index"]), str(row["restart"])],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    with locked(scheduler) as directory:
        current = get(directory, key(row))
        if current:
            current["supervisor"] = proc.pid
            save(directory, current)


def worker(scheduler, identity):
    while True:
        with locked(scheduler) as directory:
            row = get(directory, identity)
            if row is None or row["state"] != "PENDING":
                return
            rows = records(directory)
            relations = row.get("dependencies", [])
            ready = True
            for relation in relations:
                parents = [r for r in latest(rows) if str(r["id"]) == relation["id"]]
                parent_states = TERMINAL if relation["kind"].startswith("afterany") else {"COMPLETED"}
                if row.get("kill_on_invalid_dep") and any(
                    r["state"] in TERMINAL and r["state"] not in parent_states for r in parents
                ):
                    row.update(state="CANCELLED", end=time.time())
                    save(directory, row)
                    return
                if not parents or not all(r["state"] in parent_states for r in parents):
                    ready = False
            running = sum(r["state"] == "RUNNING" and r["id"] == row["id"] for r in rows)
            if ready and not row["hold"] and (not row["throttle"] or running < row["throttle"]):
                env = os.environ.copy()
                env.update(row.get("variables", {}))
                if scheduler == "slurm":
                    env.update(SLURM_JOB_ID=str(row["id"]), SLURM_RESTART_COUNT=str(row["restart"]))
                    if row["index"] is not None:
                        env["SLURM_ARRAY_TASK_ID"] = str(row["index"])
                else:
                    env["PBS_JOBID"] = job_id(row, "torque")
                    if row["index"] is not None:
                        env["PBS_ARRAYID"] = str(row["index"])

                def outpath(value, stream):
                    if scheduler == "torque" and os.path.isdir(value):
                        index = "" if row["index"] is None else "." + str(row["index"])
                        value = os.path.join(value, f"{row['name']}.{stream}{row['id']}{index}")
                    return (
                        value.replace("%A", str(row["id"]))
                        .replace("%a", str(row["index"]))
                        .replace("%j", str(row["id"]))
                    )

                try:
                    with open(outpath(row["out"], "o"), "ab") as stdout, open(outpath(row["err"], "e"), "ab") as stderr:
                        header = Path(row["script"]).read_bytes().split(b"\n", 1)[0]
                        interpreter = shlex.split(header[2:].decode()) if header.startswith(b"#!") else ["/bin/sh"]
                        proc = subprocess.Popen(
                            [*interpreter, row["script"]],
                            cwd=row["cwd"],
                            env=env,
                            stdout=stdout,
                            stderr=stderr,
                            start_new_session=True,
                        )
                except OSError:
                    row.update(state="FAILED", exit=1, end=time.time())
                    save(directory, row)
                    return
                row.update(state="RUNNING", pid=proc.pid, start=time.time())
                save(directory, row)
                break
        time.sleep(0.05)
    status = proc.wait()
    with locked(scheduler) as directory:
        row = get(directory, identity)
        if row and row["state"] not in TERMINAL:
            row.update(
                state="COMPLETED" if status == 0 else "FAILED",
                exit=max(status, 0),
                sig=max(-status, 0),
                end=time.time(),
            )
            save(directory, row)


def array(spec):
    if not spec:
        return [None], 0
    parts = spec.split("%")
    throttle = int(parts[1]) if len(parts) == 2 else 0
    result = []
    for part in parts[0].split(","):
        match = re.fullmatch(r"(\d+)(?:-(\d+)(?::(\d+))?)?", part)
        if not match:
            raise ValueError("invalid array specification")
        first, last, step = int(match[1]), int(match[2] or match[1]), int(match[3] or 1)
        if not step or last < first or last - first > 10000:
            raise ValueError("invalid array specification")
        result.extend(range(first, last + 1, step))
    if len(result) != len(set(result)) or (len(parts) == 2 and throttle <= 0):
        raise ValueError("invalid array specification")
    return result, throttle


def accepted_resources(scheduler, script):
    """Model the scheduler's accepted constraints, including explicit test adjustments."""
    if scheduler == "slurm":
        values = {
            "CPUs/Task": "1",
            "NumCPUs": "1",
            "NumTasks": "1",
            "NumNodes": "1",
            "MinMemoryNode": "8192M",
            "TimeLimit": "40:00:00",
            "Partition": "general",
        }
        mapping = {
            "cpus-per-task": "CPUs/Task",
            "nodes": "NumNodes",
            "ntasks": "NumTasks",
            "mem": "MinMemoryNode",
            "time": "TimeLimit",
            "partition": "Partition",
            "account": "Account",
            "qos": "QOS",
        }
        for line in Path(script).read_text().splitlines():
            match = re.fullmatch(r"#SBATCH --([a-z-]+)=(\S+)", line.strip())
            if match and match[1] in mapping:
                values[mapping[match[1]]] = match[2]
        values["NumCPUs"] = str(int(values["CPUs/Task"]) * int(values["NumTasks"]))
    else:
        values = {
            "Resource_List.nodes": "1:ppn=4",
            "Resource_List.mem": "8gb",
            "Resource_List.walltime": "40:00:00",
            "queue": "general",
        }
        for line in Path(script).read_text().splitlines():
            match = re.fullmatch(r"#PBS -l (nodes|mem|walltime)=(\S+)", line.strip())
            if match:
                values["Resource_List." + match[1]] = match[2]
            match = re.fullmatch(r"#PBS -(q|A) (\S+)", line.strip())
            if match:
                values["queue" if match[1] == "q" else "Account_Name"] = match[2]
    overrides = json.loads(os.environ.get("RRUN_STANDIN_ACCEPTED_JSON", "{}"))
    if not isinstance(overrides, dict):
        raise ValueError("invalid accepted resource overrides")
    for key, value in overrides.items():
        if value is None:
            values.pop(key, None)
        else:
            values[key] = str(value)
    return values


def parse_dependencies(spec):
    dependencies = []
    for expression in spec.split(",") if spec else ():
        kind, *ids = expression.split(":")
        if kind not in {"afterok", "afterany", "afterokarray", "afteranyarray"} or not ids:
            raise ValueError("invalid dependency")
        for identifier in ids:
            match = re.fullmatch(r"(\d+)(?:_\d+|\[(\d*)\])?(?:\.server)?", identifier)
            if match is None or (kind.endswith("array") and match[2] != ""):
                raise ValueError("invalid dependency job ID")
            dependencies.append({"kind": kind, "id": match[1]})
    return dependencies


def set_dependencies(row, spec):
    dependencies = parse_dependencies(spec)
    row["dependencies"] = dependencies
    row["dependency"] = dependencies[0]["id"] if dependencies else ""


def submit(scheduler, args):
    opts = {"array": "", "dependency": "", "name": "job", "comment": "", "out": "", "err": "", "variables": ""}
    resources = {"nodes": "1:ppn=4", "mem": "8gb", "walltime": "40:00:00"}
    submit_args = shlex.join(args)
    names = {
        "--array": "array",
        "--dependency": "dependency",
        "--kill-on-invalid-dep": "kill_on_invalid_dep",
        "--job-name": "name",
        "--comment": "comment",
        "--output": "out",
        "--error": "err",
        "--nodelist": "nodelist",
        "--nodes": "nodes",
        "--ntasks": "ntasks",
        "-t": "array",
        "-W": "dependency",
        "-N": "name",
        "-o": "out",
        "-e": "err",
        "-l": "resources",
        "-v": "variables",
    }
    if scheduler == "slurm":
        names = {key: value for key, value in names.items() if key.startswith("--")}
    else:
        names = {key: value for key, value in names.items() if not key.startswith("--")}
    parsable = False
    script = None
    while args:
        arg = args.pop(0)
        if arg == "--parsable" and scheduler == "slurm":
            parsable = True
        elif arg.startswith("-"):
            opt, eq, value = arg.partition("=")
            if opt not in names:
                raise ValueError(f"unrecognized option '{arg}'")
            if not eq:
                if not args:
                    raise ValueError(f"option requires an argument: {opt}")
                value = args.pop(0)
            if names[opt] == "resources":
                for item in value.split(","):
                    name, sep, resource = item.partition("=")
                    if not sep or name not in resources or not resource:
                        raise ValueError("invalid resource specification")
                    resources[name] = resource
            else:
                opts[names[opt]] = value
        elif script is None:
            script = str(Path(arg).resolve())
        else:
            raise ValueError("unexpected argument")
    if not script or not Path(script).is_file():
        raise ValueError("job script not found")
    accepted = accepted_resources(scheduler, script)
    cpu_limit = os.environ.get("RRUN_STANDIN_CPU_LIMIT")
    if scheduler == "slurm" and cpu_limit and int(accepted.get("CPUs/Task", 1)) > int(cpu_limit):
        raise ValueError("CPUs per task exceed the site limit of " + cpu_limit)
    dependencies = parse_dependencies(opts["dependency"].removeprefix("depend="))
    dependency = dependencies[0]["id"] if dependencies else ""
    variables = {}
    if opts["variables"]:
        for item in opts["variables"].split(","):
            key, sep, value = item.partition("=")
            if not sep or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                raise ValueError("invalid variable specification")
            variables[key] = value
    indexes, throttle = array(opts["array"])
    with locked(scheduler) as directory:
        counter = directory / "counter"
        jid = int(counter.read_text()) + 1 if counter.exists() else 1
        counter.write_text(str(jid))
        rows = []
        for index in indexes:
            row = dict(
                id=jid,
                index=index,
                restart=0,
                state="PENDING",
                dependency=dependency,
                dependencies=dependencies,
                kill_on_invalid_dep=opts.get("kill_on_invalid_dep") == "yes",
                variables=variables,
                throttle=throttle,
                hold=False,
                script=script,
                cwd=os.getcwd(),
                name=opts["name"],
                comment=opts["comment"],
                owner=os.environ.get("RRUN_STANDIN_USER", "alice"),
                out=opts["out"] or os.devnull,
                err=opts["err"] or os.devnull,
                submit=time.time(),
                start=None,
                end=None,
                exit=0,
                sig=0,
                pid=None,
                resources=resources,
                accepted=accepted,
                submit_args=submit_args,
            )
            save(directory, row)
            rows.append(row)
    for row in rows:
        spawn(scheduler, row)
    print(
        (str(jid) if parsable else f"Submitted batch job {jid}")
        if scheduler == "slurm"
        else f"{jid}{'[]' if opts['array'] else ''}.server"
    )


def selected(row, spec):
    m = re.fullmatch(r"(\d+)(?:_(\d+)|\[(\d*)\])?(?:\.server)?", spec)
    return bool(m and row["id"] == int(m[1]) and (not (m[2] or m[3]) or row["index"] == int(m[2] or m[3])))


def cancel(scheduler, args):
    if not args:
        raise ValueError("missing job id")
    groups = []
    with locked(scheduler) as directory:
        rows = records(directory)
        for spec in args:
            matches = [r for r in rows if selected(r, spec) and r["state"] not in TERMINAL]
            if not matches:
                raise ValueError(f"invalid job id {spec}")
            for row in matches:
                if row["pid"]:
                    try:
                        os.killpg(row["pid"], signal.SIGTERM)
                        groups.append(row["pid"])
                    except ProcessLookupError:
                        pass
                row.update(state="CANCELLED", end=time.time(), sig=signal.SIGTERM)
                save(directory, row)
    if groups:
        time.sleep(0.1)
        for pid in groups:
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def job_id(row, scheduler):
    index = row["index"]
    if scheduler == "slurm":
        return str(row["id"]) + (f"_{index}" if index is not None else "")
    return str(row["id"]) + (f"[{index}]" if index is not None else "") + ".server"


def duration(start, end):
    seconds = max(0, int((end or time.time()) - start)) if start else 0
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def torque_job(root, row):
    """Emit the ordered fields in the recorded Torque job capture."""
    job = ET.SubElement(root, "Job")

    def put(tag, value):
        ET.SubElement(job, tag).text = str(value)

    def group(tag, fields):
        element = ET.SubElement(job, tag)
        for name, value in fields:
            ET.SubElement(element, name).text = str(value)
        return element

    resources = row["resources"]
    started = row["start"] is not None
    ended = row["end"] is not None
    put("Job_Id", job_id(row, "torque"))
    put("Job_Name", row["name"])
    put("Job_Owner", os.environ.get("RRUN_STANDIN_USER", "alice") + "@server")
    if started:
        group(
            "resources_used",
            [
                ("cput", "00:00:00"),
                ("energy_used", "0"),
                ("mem", "0kb"),
                ("vmem", "0kb"),
                ("walltime", duration(row["start"], row["end"])),
            ],
        )
    put("job_state", {"PENDING": "Q", "RUNNING": "R", "COMPLETED": "C", "FAILED": "C", "CANCELLED": "C"}[row["state"]])
    put("queue", "general")
    put("server", "server")
    put("Checkpoint", "u")
    put("ctime", int(row["submit"]))
    put("Error_Path", row["err"])
    if started:
        put("exec_host", "node001/0")
    put("Join_Path", "oe")
    put("Keep_Files", "n")
    put("Mail_Points", "a")
    put("mtime", int(row["end"] or row["start"] or row["submit"]))
    put("Output_Path", row["out"])
    put("Priority", "0")
    put("qtime", int(row["submit"]))
    put("Rerunable", "True")
    nodes = resources["nodes"]
    count = re.match(r"\d+", nodes)
    group(
        "Resource_List",
        [
            ("nodes", nodes),
            ("mem", resources["mem"]),
            ("walltime", resources["walltime"]),
            ("nodect", count[0] if count else "1"),
        ],
    )
    if started:
        put("session_id", row["pid"])
    put("Shell_Path_List", row["script"])
    put("Variable_List", ",".join(f"{key}={value}" for key, value in row.get("variables", {}).items()) or "general")
    put("euser", os.environ.get("RRUN_STANDIN_USER", "alice"))
    put("egroup", "lab1")
    put("queue_type", "general")
    put("etime", int(row["submit"]))
    put("submit_args", row["submit_args"])
    if row["index"] is not None:
        put("job_array_id", row["index"])
    if started:
        put("start_time", int(row["start"]))
        group("Walltime", [("Remaining", "0")])
        put("start_count", row["restart"] + 1)
        put("fault_tolerant", "False")
        put("job_radix", "0")
        put("submit_host", "server")
        put("init_work_dir", row["cwd"])
        put("request_version", "1")
        req = group(
            "req_information",
            [
                ("task_count.0", "1"),
                ("lprocs.0", "4"),
                ("total_memory.0", "0kb"),
                ("memory.0", "0kb"),
                ("thread_usage_policy.0", "allowthreads"),
                ("hostlist.0", "node001"),
            ],
        )
        task = ET.SubElement(req, "task_usage.0.task.0")
        for tag, value in [("cpu_list", "0"), ("mem_list", "0"), ("cores", "0"), ("threads", "4"), ("host", "server")]:
            ET.SubElement(task, tag).text = value
        put("cpuset_string", "node001:0")
        put("memset_string", "node001:0")
    if ended:
        put("comp_time", int(row["end"]))
        put("exit_status", 256 + row["sig"] if row["sig"] else row["exit"])


def query(scheduler, command, args):
    if command in {"squeue", "qstat"} and args == ["--version"]:
        print(command + " stand-in")
        return 0
    if (
        command == "squeue"
        and len(args) == 4
        and args[0] == "--noheader"
        and args[1].startswith("--jobs=")
        and args[2:] == ["--states=RUNNING", "--format=%A"]
    ):
        with locked("slurm") as directory:
            for row in latest(records(directory)):
                if selected(row, args[1].split("=")[1]) and row["state"] == "RUNNING":
                    print(slurm_allocation(row))
        return 0
    lookup_user, lookup_jobs = None, None
    if command == "sacct" and len(args) == 9:
        if args[5] == "-u":
            lookup_user = args[6]
            args = args[:5] + args[7:]
        elif args[5] == "-j":
            lookup_jobs = args[6].split(",")
            args = args[:5] + args[7:]
    if command == "squeue":
        # The stand-in has no hidden partitions, so "all of them" lists what the default does.
        args = [arg for arg in args if arg != "-a"]
    if command == "squeue" and not (
        len(args) == 6 and args[:3] == ["-h", "-r", "-u"] and args[4] == "-o" and args[5] in ("%i|%T|%r", "%i|%k")
    ):
        raise ValueError("unsupported query options")
    if command == "qstat" and args not in (["-x", "-t"], ["-f"]) and not (len(args) == 2 and args[0] == "-f"):
        raise ValueError("unsupported query options")
    if command == "sacct":
        if len(args) != 7 or args[:4] != ["-n", "-P", "--duplicates", "-S"] or args[5] != "-o":
            raise ValueError("unsupported query options")
        fields = args[6].removesuffix(",Restarts")
        restarts = fields != args[6]
        if fields not in {
            "JobIDRaw,Comment",
            "JobIDRaw,JobID,State,ExitCode,Submit,Start,End,NodeList,NNodes,Elapsed",
            "JobIDRaw,JobID,Elapsed,TotalCPU,MaxRSS,AllocTRES,ReqTRES,State",
        } or (fields == "JobIDRaw,Comment" and restarts):
            raise ValueError("unsupported query options")
        if restarts and os.environ.get("RRUN_STANDIN_SLURM_NO_RESTARTS") == "1":
            raise ValueError('Invalid field requested: "Restarts"')
        try:
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", args[4]):
                raise ValueError("invalid start time")
            bound = time.mktime(time.strptime(args[4], "%Y-%m-%dT%H:%M:%S"))
        except (ValueError, OverflowError):
            raise ValueError("invalid accounting start time")
    if command == "sacct" and os.environ.get("RRUN_STANDIN_ACCOUNTING", "1") == "0":
        print("Slurm accounting storage is disabled", file=sys.stderr)
        return 1
    with locked(scheduler) as directory:
        rows = records(directory)
    if command == "squeue":
        delay = float(os.environ.get("RRUN_STANDIN_SLURM_PURGE", "0"))
        for row in latest(rows):
            if row["state"] not in TERMINAL or (row["end"] and time.time() - row["end"] < delay):
                if args[5] == "%i|%k":
                    if row.get("owner", "alice") == args[3]:
                        print(f"{job_id(row, scheduler)}|{row['comment']}")
                else:
                    reason = "None" if row["state"] != "PENDING" else "Dependency" if row["dependency"] else "Resources"
                    print(f"{job_id(row, scheduler)}|{row['state']}|{reason}")
    elif command == "sacct":
        history = os.environ.get("RRUN_STANDIN_SLURM_HISTORY")
        if history and fields == "JobIDRaw,JobID,State,ExitCode,Submit,Start,End,NodeList,NNodes,Elapsed":
            count, end = map(int, history.split(":"))
            if end >= bound and lookup_jobs is None:
                for jid in range(1000000, 1000000 + count):
                    suffix = f"COMPLETED|0:0|{end - 60}|{end - 60}|{end}|node001|1|00:01:00"
                    print(f"{jid}|{jid}|{suffix}" + ("|0" if restarts else ""))
        for row in rows:
            if (row["end"] and row["end"] < bound) or (
                lookup_jobs is not None and not any(selected(row, job) for job in lookup_jobs)
            ):
                continue
            jid = job_id(row, scheduler)
            if args[6] == "JobIDRaw,Comment":
                if lookup_user is None or row.get("owner", "alice") == lookup_user:
                    print(f"{jid}|{row['comment']}")
                continue

            def stamp(value):
                return str(int(value)) if value else "Unknown"

            elapsed = duration(row["start"], row["end"])
            restart_column = f"|{row['restart']}" if restarts else ""
            if fields == "JobIDRaw,JobID,Elapsed,TotalCPU,MaxRSS,AllocTRES,ReqTRES,State":
                cpus = re.search(r"ppn=(\d+)", row["resources"]["nodes"])
                tres = "cpu={},mem={}".format(cpus[1] if cpus else "1", row["resources"]["mem"])
                suffix = f"{elapsed}|00:00:00|0K|{tres}|{tres}|{row['state']}{restart_column}"
                print(f"{jid}|{jid}|{suffix}")
                if row["start"]:
                    print(f"{jid}.batch|{jid}.batch|{suffix}")
                continue
            node = os.environ.get("RRUN_STANDIN_NODE", "node001") if row["start"] else ""
            suffix = (
                f"{row['state']}|{row['exit']}:{row['sig']}|"
                f"{stamp(row['submit'])}|{stamp(row['start'])}|{stamp(row['end'])}|"
                f"{node}|{1 if row['start'] else 0}|{elapsed}{restart_column}"
            )
            print(f"{jid}|{jid}|{suffix}")
            if row["start"]:
                print(f"{jid}.batch|{jid}.batch|{suffix}")
    elif command == "qstat" and args[0] == "-f":
        for row in latest(rows):
            if len(args) == 2 and not selected(row, args[1]):
                continue
            variables = ",".join(f"{k}={v}" for k, v in row.get("variables", {}).items())
            jid = str(row["id"]) + ("[]" if row["index"] is not None else "") + ".server"
            state = {"PENDING": "Q", "RUNNING": "R"}.get(row["state"], "C")
            print(f"Job Id: {jid}\n    Job_Owner = {row.get('owner', 'alice')}@server\n    job_state = {state}")
            print(f"    Variable_List = {variables}")
            for name, value in row.get("accepted", {}).items():
                print(f"    {name} = {value}")
    else:
        root = ET.Element("Data")
        delay = float(os.environ.get("RRUN_STANDIN_TORQUE_PURGE", "inf"))
        for row in latest(rows):
            if not row["end"] or time.time() - row["end"] < delay:
                torque_job(root, row)
        print('<?xml version="1.0"?>')
        print(ET.tostring(root, encoding="unicode"))
    return 0


def control(args):
    if args == ["show", "config"]:
        print("ProctrackType = proctrack/cgroup")
        return
    if len(args) == 4 and args[:3] == ["-o", "show", "node"]:
        print("NodeName={} State={}".format(args[3], os.environ.get("RRUN_STANDIN_NODE_STATE", "IDLE")))
        return
    if args == ["show", "partition", "-o"]:
        print("PartitionName=general Nodes=node[001-002] State=UP")
        return
    if len(args) < 2:
        raise ValueError("missing scontrol arguments")
    cmd = args[0]
    if cmd == "show" and len(args) == 4 and args[1:3] == ["job", "-o"]:
        with locked("slurm") as directory:
            matches = [r for r in latest(records(directory)) if selected(r, args[3])]
        if not matches:
            raise ValueError("invalid job id")
        for row in matches:
            fields = " ".join(f"{k}={v}" for k, v in row.get("accepted", {}).items())
            print(f"JobId={job_id(row, 'slurm')} {fields}")
        return
    if cmd == "show" and len(args) == 3 and args[1] == "job":
        with locked("slurm") as directory:
            matches = [r for r in latest(records(directory)) if selected(r, args[2])]
        if not matches:
            raise ValueError("invalid job id")
        for row in matches:
            print(
                f"JobId={job_id(row, 'slurm')} JobName={row['name']} JobState={row['state']} "
                f"Comment={row['comment']} ArrayTaskThrottle={row['throttle']}"
            )
        return
    if cmd == "update":
        values = dict(x.split("=", 1) for x in args[1:])
        if set(values) not in ({"JobId", "ArrayTaskThrottle"}, {"JobId", "Dependency"}):
            raise ValueError("invalid update")
        target = values["JobId"]
    elif cmd in {"hold", "release", "requeue"} and len(args) == 2:
        target = args[1]
    else:
        raise ValueError("unsupported scontrol command")
    with locked("slurm") as directory:
        rows = records(directory)
        matches = [
            r
            for r in rows
            if selected(r, target)
            and r["restart"] == max(x["restart"] for x in rows if x["id"] == r["id"] and x["index"] == r["index"])
        ]
        if not matches:
            raise ValueError("invalid job id")
        new = []
        for row in matches:
            if cmd == "requeue":
                if row["state"] not in TERMINAL:
                    if row["pid"]:
                        try:
                            os.killpg(row["pid"], signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    row.update(state="CANCELLED", end=time.time(), sig=signal.SIGKILL)
                    save(directory, row)
                row = dict(
                    row, restart=row["restart"] + 1, state="PENDING", start=None, end=None, pid=None, exit=0, sig=0
                )
                new.append(row)
            elif cmd == "update" and "ArrayTaskThrottle" in values and row["index"] is not None:
                if row["state"] not in TERMINAL:
                    row["throttle"] = int(values["ArrayTaskThrottle"])
            elif row["state"] == "PENDING":
                if cmd == "update":
                    set_dependencies(row, values["Dependency"])
                else:
                    row["hold"] = cmd == "hold"
            save(directory, row)
    for row in new:
        spawn("slurm", row)


def alter_torque(command, args):
    if command in {"qhold", "qrls"} and len(args) == 1:
        target = args[0]
    elif command == "qalter" and len(args) == 3:
        option, value, target = args
        if not (
            option == "-W"
            and value.startswith("depend=")
            and value != "depend="
            or option == "-t"
            and re.fullmatch(r"%[1-9][0-9]*", value)
            and "[]" in target
        ):
            raise ValueError("invalid qalter flags")
    else:
        raise ValueError("unsupported alteration")
    with locked("torque") as directory:
        rows = [row for row in latest(records(directory)) if selected(row, target) and row["state"] == "PENDING"]
        if not rows:
            raise ValueError("no pending jobs")
        for row in rows:
            if command in {"qhold", "qrls"}:
                row["hold"] = command == "qhold"
            elif option == "-t":
                row["throttle"] = int(value[1:])
            else:
                set_dependencies(row, value.removeprefix("depend="))
            save(directory, row)


def rerun_torque(args):
    if len(args) != 1:
        raise ValueError("qrerun requires one job id")
    with locked("torque") as directory:
        rows = [row for row in latest(records(directory)) if selected(row, args[0])]
        if not rows:
            raise ValueError("invalid job id")
        new = []
        for row in rows:
            if row["state"] not in TERMINAL:
                if row["pid"]:
                    try:
                        os.killpg(row["pid"], signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                row.update(state="CANCELLED", end=time.time(), sig=signal.SIGKILL)
                save(directory, row)
            restarted = dict(
                row, restart=row["restart"] + 1, state="PENDING", start=None, end=None, pid=None, exit=0, sig=0
            )
            save(directory, restarted)
            new.append(restarted)
    for row in new:
        spawn("torque", row)


def slurm_allocation(row):
    if row["index"] is None:
        return str(row["id"])
    return str(1_000_000_000 + 100_000 * row["id"] + row["index"])


def run_step(args):
    if len(args) < 5 or not args[0].startswith("--jobid=") or args[1:4] != ["--overlap", "--ntasks=1", "--"]:
        raise ValueError("unsupported srun options")
    identifier = args[0].split("=", 1)[1]
    with locked("slurm") as directory:
        running = any(
            row["state"] == "RUNNING" and slurm_allocation(row) == identifier for row in latest(records(directory))
        )
    if not running:
        raise ValueError("no running allocation")
    return subprocess.run(args[4:], env={**os.environ, "SLURM_JOB_ID": identifier}).returncode


def main():
    command, args = sys.argv[1], sys.argv[2:]
    if command == "_worker":
        worker(args[0], (int(args[1]), None if args[2] == "None" else int(args[2]), int(args[3])))
        return 0
    scheduler = "slurm" if command in {"sbatch", "squeue", "sacct", "scancel", "scontrol", "sinfo"} else "torque"
    try:
        if command in {"sbatch", "qsub"}:
            submit(scheduler, args)
        elif command in {"scancel", "qdel"}:
            cancel(scheduler, args)
        elif command == "qstat" and args == ["-Q", "-f"]:
            print("Queue: general\n    queue_type = Execution\n    enabled = True\n    started = True")
        elif command in {"squeue", "sacct", "qstat"}:
            return query(scheduler, command, args)
        elif command == "srun":
            return run_step(args)
        elif command == "scontrol":
            control(args)
        elif command in {"qhold", "qrls", "qalter"}:
            alter_torque(command, args)
        elif command == "qrerun":
            rerun_torque(args)
        elif (
            command == "sacctmgr"
            and len(args) in (6, 7)
            and args[:5] == ["-n", "-P", "show", "assoc", "where"]
            and args[5].startswith("user=")
            and (
                len(args) == 6
                or args[6] == "format=Cluster,Account,User,Partition,QOS,GrpJobs,MaxJobs,MaxSubmitJobs,MaxWall"
            )
        ):
            print(f"cluster1|research|{args[5][5:]}|general|normal|100|20|50|2-00:00:00")
        elif command == "sinfo" and args == ["-h", "-o", "%P|%t|%D"]:
            print("general|idle|2")
        elif command == "sinfo" and not args:
            print("PARTITION AVAIL TIMELIMIT NODES STATE NODELIST\ngeneral up infinite 2 idle node[001-002]")
        elif command == "pbsnodes" and args == ["-x"]:
            print(
                "<Data><Node><name>node001</name><state>free</state></Node><Node><name>node002</name><state>free</state></Node></Data>"
            )
        else:
            raise ValueError("unsupported command or options")
    except (ValueError, OSError) as exc:
        print(f"{command}: error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
