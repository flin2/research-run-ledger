# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Parse the compact capacity formats requested by the endpoint."""

import re
import xml.etree.ElementTree as ET

from . import SchedulerOutputError


def slurm_sinfo(text):
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        fields = line.split("|")
        if len(fields) != 3 or not fields[2].isdigit():
            raise SchedulerOutputError("slurm", "invalid sinfo output")
        rows.append({"partition": fields[0], "state": fields[1], "nodes": int(fields[2])})
    return tuple(rows)


def slurm_partitions(text):
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        pairs = re.findall(r"(?:^|\s)([A-Za-z][A-Za-z0-9_]*)=(\S*)", line)
        row = dict(pairs)
        if "PartitionName" not in row:
            raise SchedulerOutputError("slurm", "invalid partition output")
        rows.append(row)
    return tuple(rows)


def slurm_associations(text):
    fields = ("cluster", "account", "user", "partition", "qos", "group_jobs", "max_jobs", "max_submit_jobs", "max_wall")
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        values = line.split("|")
        if len(values) != len(fields):
            raise SchedulerOutputError("slurm", "invalid association output")
        rows.append(dict(zip(fields, values)))
    return tuple(rows)


def torque_nodes(text):
    try:
        root = ET.fromstring(text)
        if root.tag != "Data" or any(child.tag != "Node" for child in root):
            raise ValueError("expected Data/Node XML")
        return tuple({child.tag: child.text or "" for child in node} for node in root)
    except (ET.ParseError, ValueError) as exc:
        raise SchedulerOutputError("torque", "invalid pbsnodes XML") from exc


def torque_queues(text):
    rows = []
    current = None
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("Queue: "):
            current = {"name": line[7:].strip()}
            rows.append(current)
        elif current is not None and " = " in line:
            key, value = line.split(" = ", 1)
            current[key] = value
        else:
            raise SchedulerOutputError("torque", "invalid qstat queue output")
    return tuple(rows)
