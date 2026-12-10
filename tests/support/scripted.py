# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""A deterministic transport for session framing and failure tests."""

import io
import os
import subprocess
import threading
import time
from collections.abc import Mapping
from typing import Any

from rrun.endpoint import framing


class _ScriptedProcess:
    def __init__(
        self,
        *,
        identity: Mapping[str, Any] | None,
        replies: Mapping[str, Any] | None,
        stderr: bytes,
        exit_code: int,
        exit_on_hello: bool,
        never_hello: bool,
        never_reply: bool,
        cut_reply: bool,
        closing_reason: str | None,
        hello_delay: float,
    ) -> None:
        read_fd, self._write_fd = os.pipe()
        self.stdout = os.fdopen(read_fd, "rb", buffering=-1)
        self.stdin = _ScriptedStdin(self)
        self.stderr = io.BytesIO(stderr)
        self.returncode: int | None = None
        self._done = threading.Event()
        self._write_lock = threading.Lock()
        self._closed_output = False
        self._buffer = bytearray()
        self._cursor = 0
        self.boundary: str | None = None
        self.frames: list[tuple[str, dict[str, Any]]] = []
        self.identity = {"protocol": 1, "user": "alice", "host": "node.example", **(identity or {})}
        self.replies = {} if replies is None else dict(replies)
        self.exit_code = exit_code
        self.exit_on_hello = exit_on_hello
        self.never_hello = never_hello
        self.never_reply = never_reply
        self.cut_reply = cut_reply
        self.closing_reason = closing_reason
        self.hello_delay = hello_delay

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        if not self._done.wait(timeout):
            raise subprocess.TimeoutExpired("scripted", timeout)
        return self.returncode if self.returncode is not None else 0

    def kill(self) -> None:
        self._finish(-9)

    def _write(self, data: bytes) -> None:
        with self._write_lock:
            if self._closed_output:
                return
            try:
                offset = 0
                while offset < len(data):
                    offset += os.write(self._write_fd, data[offset:])
            except (BrokenPipeError, OSError):
                pass

    def _finish(self, status: int) -> None:
        with self._write_lock:
            if not self._closed_output:
                self._closed_output = True
                try:
                    os.close(self._write_fd)
                except OSError:
                    pass
        if not self._done.is_set():
            self.returncode = status
            self._done.set()

    def _consume(self, data: bytes) -> None:
        self._buffer.extend(data)
        if self.boundary is None:
            end = self._buffer.find(b"\n")
            if end < 0:
                return
            self.boundary = bytes(self._buffer[:end]).decode("ascii", "replace")
            self._cursor = end + 1
        while self.boundary is not None and self._cursor < len(self._buffer):
            stream = io.BytesIO(bytes(self._buffer[self._cursor :]))
            try:
                frame = framing.FrameReader(stream, self.boundary).read()
            except framing.FrameError:
                return
            if frame is None:
                return
            self._cursor += stream.tell()
            self._handle(frame[0], frame[1])
            if self._done.is_set():
                return

    def _handle(self, kind: str, value: dict[str, Any]) -> None:
        self.frames.append((kind, value))
        if kind == "hello":
            if self.never_hello:
                return
            if self.exit_on_hello:
                self._finish(self.exit_code)
                return
            hello = dict(self.identity)
            if value.get("attach") is not None:
                hello["attached"] = True

            def send_hello() -> None:
                if self.hello_delay:
                    time.sleep(self.hello_delay)
                self._write(framing.encode(self.boundary, "hello", hello))

            if self.hello_delay:
                threading.Thread(target=send_hello, name="scripted-hello", daemon=True).start()
            else:
                send_hello()
        elif kind == "request":
            if self.closing_reason:
                self._write(framing.encode(self.boundary, "closing", {"reason": self.closing_reason}))
                self._finish(self.exit_code)
                return
            if self.never_reply:
                return
            request_id = value.get("id")
            outcome = self.replies.get(value.get("op"), {"ok": True, "result": {}})
            if callable(outcome):
                outcome = outcome(value)
            if isinstance(outcome, dict) and isinstance(outcome.get("ok"), bool):
                reply = {"id": request_id, **outcome}
            else:
                reply = {"id": request_id, "ok": True, "result": outcome}
            encoded = framing.encode(self.boundary, "reply", reply)
            if self.cut_reply:
                self._write(encoded[:-4])
                self._finish(self.exit_code)
            else:
                self._write(encoded)
        elif kind == "close":
            self._finish(0)


class _ScriptedStdin:
    def __init__(self, process: _ScriptedProcess) -> None:
        self.process = process
        self.closed = False

    def write(self, data: bytes) -> int:
        if self.closed:
            raise BrokenPipeError("scripted stdin is closed")
        self.process._consume(data)
        return len(data)

    def flush(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


class ScriptedTransport:
    """A process factory that returns scripted frames and process outcomes."""

    def __init__(
        self,
        *,
        identity: Mapping[str, Any] | None = None,
        replies: Mapping[str, Any] | None = None,
        stderr: bytes | str = b"",
        exit_code: int = 1,
        exit_on_hello: bool = False,
        never_hello: bool = False,
        never_reply: bool = False,
        cut_reply: bool = False,
        closing_reason: str | None = None,
        hello_delay: float = 0,
        alias: str = "fake",
        python: str = "python3",
    ) -> None:
        self.identity = identity
        self.replies = replies
        self.stderr = stderr.encode("utf-8") if isinstance(stderr, str) else stderr
        self.exit_code = exit_code
        self.exit_on_hello = exit_on_hello
        self.never_hello = never_hello
        self.never_reply = never_reply
        self.cut_reply = cut_reply
        self.closing_reason = closing_reason
        self.hello_delay = hello_delay
        self.alias = alias
        self.python = python
        self.processes: list[_ScriptedProcess] = []

    def start(self) -> _ScriptedProcess:
        process = _ScriptedProcess(
            identity=self.identity,
            replies=self.replies,
            stderr=self.stderr,
            exit_code=self.exit_code,
            exit_on_hello=self.exit_on_hello,
            never_hello=self.never_hello,
            never_reply=self.never_reply,
            cut_reply=self.cut_reply,
            closing_reason=self.closing_reason,
            hello_delay=self.hello_delay,
        )
        self.processes.append(process)
        return process
