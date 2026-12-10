# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import hashlib
import time


def echo(args, ctx):
    return args


def test_value(args, ctx):
    return ctx.hello["test"].get(args["name"])


def sleep(args, ctx):
    time.sleep(args["seconds"])
    return {"seconds": args["seconds"]}


def touch(args, ctx):
    with open(args["path"], "wb") as stream:
        stream.write(b"created")
    return {}


def stop_at(args, ctx):
    ctx.checkpoint(args["name"])
    return {"name": args["name"]}


def fail(args, ctx):
    raise ValueError("deliberate failure")


def pull(args, ctx):
    connection = ctx.channel(args["token"])
    digest = hashlib.sha256()
    remaining = args["size"]
    count = 0
    try:
        while remaining:
            data = connection.recv(min(65536, remaining))
            if not data:
                raise ValueError("channel ended before all bytes arrived")
            digest.update(data)
            count += len(data)
            remaining -= len(data)
    finally:
        connection.close()
    return {"sha256": digest.hexdigest(), "count": count}


def push(args, ctx):
    connection = ctx.channel(args["token"])
    digest = hashlib.sha256()
    remaining = args["size"]
    offset = 0
    try:
        while remaining:
            size = min(65536, remaining)
            data = bytes((offset + index) % 251 for index in range(size))
            connection.sendall(data)
            digest.update(data)
            offset += size
            remaining -= size
        connection.shutdown(1)
        if args.get("ack_eof") and connection.recv(1) != b"\0":
            raise ValueError("expected an acknowledgement after EOF")
        time.sleep(args.get("close_delay", 0))
    finally:
        connection.close()
    return {"sha256": digest.hexdigest(), "count": offset}


OPS = {
    "echo": echo,
    "test_value": test_value,
    "sleep": sleep,
    "touch": touch,
    "stop_at": stop_at,
    "fail": fail,
    "pull": pull,
    "push": push,
}
