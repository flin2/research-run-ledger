# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Durable journal of acknowledged writes for replay after store restoration."""

from copy import deepcopy
import os
from pathlib import Path
import re
from typing import Any

from rrun.client._files import atomic_json, ensure_directory, fsync_directory, read_json_object
from rrun.store.schema import format_time


_NAME_RE = re.compile(
    r"^\d{8}T\d{6}\.\d{6}Z-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
    r"[0-9a-f]{4}-[0-9a-f]{12}\.json$"
)


def _journal_request(request: dict[str, Any]) -> dict[str, Any]:
    saved = deepcopy(request)
    if saved.get("op") == "manifest.put":
        args = saved.get("args")
        if isinstance(args, dict):
            args.pop("manifest_b64", None)
    return saved


def _reply_expired(reply: dict[str, Any]) -> bool:
    if reply.get("ok") is True:
        return reply.get("result") == {"reply_expired": True}
    error = reply.get("error")
    return isinstance(error, dict) and error.get("code") == "request_reply_expired"


class Journal:
    """Keep one durable entry per acknowledged request, without pruning."""

    def __init__(self, state_dir: str | os.PathLike[str]) -> None:
        self.state_dir = Path(state_dir)
        self.dir = self.state_dir / "journal"
        ensure_directory(self.dir)

    def _existing(self, request_id: str) -> Path | None:
        suffix = "-{}.json".format(request_id)
        for path in self.dir.iterdir():
            if _NAME_RE.fullmatch(path.name) and path.name.endswith(suffix):
                return path
        return None

    def record(self, name: str, request: dict[str, Any], reply: dict[str, Any]) -> Path:
        """Write an acknowledged write once, keyed by its request ID."""
        if _NAME_RE.fullmatch(name) is None:
            raise ValueError("journal name does not match the frozen spool filename format")
        request_id = request.get("request_id")
        commit_seq = reply.get("commit_seq")
        if not isinstance(request_id, str) or name.split("-", 1)[1] != request_id + ".json":
            raise ValueError("journal filename does not match request ID")
        if reply.get("request_id") != request_id:
            raise ValueError("journal reply does not match request ID")
        if type(commit_seq) is not int or commit_seq < 1:
            raise ValueError("acknowledged reply must have a positive commit sequence")
        entry = {
            "request": _journal_request(request),
            "reply": reply,
            "commit_seq": commit_seq,
            "acknowledged_at": format_time(),
        }
        if "replay_window" in reply:
            entry["replay_window"] = reply["replay_window"]
        existing = self._existing(request_id)
        if existing is None:
            destination = self.dir / name
            try:
                atomic_json(destination, entry, replace=False)
            except FileExistsError:
                existing = destination
            else:
                return destination

        saved = read_json_object(existing)
        saved_reply = saved.get("reply")
        same_reply = saved_reply == reply or (
            _reply_expired(reply)
            and isinstance(saved_reply, dict)
            and saved_reply.get("request_id") == request_id
            and saved_reply.get("ok") is reply.get("ok")
        )
        if saved.get("request") != entry["request"] or saved.get("commit_seq") != commit_seq or not same_reply:
            raise RuntimeError("journal request ID {} has different acknowledged content".format(request_id))
        fsync_directory(self.dir)
        return existing

    def entries(self) -> list[dict[str, Any]]:
        """Return journal entries ordered by their store commit sequence."""
        entries = []
        for path in sorted(self.dir.iterdir()):
            if _NAME_RE.fullmatch(path.name):
                entries.append(read_json_object(path))
        return sorted(entries, key=lambda entry: entry["commit_seq"])
