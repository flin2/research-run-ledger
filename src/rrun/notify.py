# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Run configured hooks with the event-feed object plus ``hook_event`` on stdin.

Delivery is at least once: a crash after success but before its record is saved can repeat the hook.

Hooks can deduplicate using the stable ``event_id`` in the payload.
"""

from contextlib import contextmanager
import fcntl
import json
import subprocess

from rrun.client.client import _raise_reply_error
from rrun.common.checkpoints import checkpoint
from rrun.common.sites import ABSENT
from rrun.store.handover import HANDOVER_ERRORS

TIMEOUT_SECONDS = 30


def _result(reply):
    if not reply.get("ok"):
        error = reply.get("error")
        if isinstance(error, dict) and error.get("code") in HANDOVER_ERRORS:
            _raise_reply_error(reply)
        raise RuntimeError(str(reply.get("error", "notification store request failed")))
    return reply["result"]


@contextmanager
def _lock(client):
    with open(client.state_dir / "notify.lock", "a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def deliver(client, config):
    """Attempt eligible hooks once each, with a maximum of three attempts."""
    if config is None:
        return []
    commands = {
        group + "." + name: command
        for group, values in config.values.get("notify", {}).items()
        for name, command in values.items()
        if command is not ABSENT
    }
    if not commands:
        return []
    failures = []
    try:
        with _lock(client):
            items = _result(client.query("notify.pending", {"hooks": list(commands), "client_id": client.client_id}))[
                "items"
            ]
            for item in items:
                event, delivery = item["event"], item["delivery"]
                key = {"event_id": event["event_id"], "hook_event": event["hook_event"]}
                if delivery is None:
                    checkpoint("notify.saved")
                    claim = _result(client.write("notify.claim", key))
                    if not claim["claimed"]:
                        continue
                    delivery = claim["delivery"]
                attempt = delivery["attempts"] + 1
                error = None
                try:
                    completed = subprocess.run(
                        commands[event["hook_event"]],
                        input=json.dumps(event),
                        text=True,
                        capture_output=True,
                        timeout=TIMEOUT_SECONDS,
                        check=False,
                    )
                    if completed.returncode:
                        error = "exit {}: {}".format(completed.returncode, completed.stderr[:1024])
                except (OSError, subprocess.TimeoutExpired) as exc:
                    error = str(exc)
                recorded = _result(client.write("notify.record", {**key, "attempt": attempt, "error": error}))
                if not recorded["recorded"]:
                    raise RuntimeError("notification result was not recorded")
                if error:
                    failures.append({**key, "attempt": attempt, "error": error})
    except Exception as exc:
        if getattr(exc, "code", None) in HANDOVER_ERRORS:
            raise
        failures.append({"error": str(exc) or type(exc).__name__})
    return failures
