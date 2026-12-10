# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

from rrun.endpoint.server import Dispatcher


def test_dispatcher_calls_operations_without_transport():
    hello = {"protocol": 1, "checkpoints": ["test"]}

    def inspect(args, context):
        return {"args": args, "hello": context.hello, "deadline": context.deadline}

    dispatcher = Dispatcher({"inspect": inspect}, hello)
    reply = dispatcher.handle(
        {"id": 7, "op": "inspect", "args": {"value": "ok"}, "deadline_seconds": None},
        deadline=123.5,
    )
    assert reply == {
        "id": 7,
        "ok": True,
        "result": {"args": {"value": "ok"}, "hello": hello, "deadline": 123.5},
    }


def test_dispatcher_reports_channel_unavailable_in_process():
    dispatcher = Dispatcher({"channel": lambda args, context: context.channel("token")}, {"protocol": 1})
    reply = dispatcher.handle({"id": 8, "op": "channel", "args": {}, "deadline_seconds": None})
    assert reply["error"]["code"] == "channel_unavailable"
