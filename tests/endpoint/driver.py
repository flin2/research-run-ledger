# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Small controller used by the endpoint process tests."""

import importlib.util
import os
import queue
import subprocess
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENDPOINT_DIR = ROOT / "src" / "rrun" / "endpoint"
TESTOPS_PATH = Path(__file__).with_name("testops.py")
_FRAMING_SPEC = importlib.util.spec_from_file_location("endpoint_test_framing", ENDPOINT_DIR / "framing.py")
FRAMING = importlib.util.module_from_spec(_FRAMING_SPEC)
_FRAMING_SPEC.loader.exec_module(FRAMING)


class FrameInbox:
    def __init__(self, stream, boundary):
        self._queue = queue.Queue()
        self._reader = FRAMING.FrameReader(stream, boundary)
        self._thread = threading.Thread(target=self._run, name="frame-inbox", daemon=True)
        self._thread.start()

    def _run(self):
        try:
            while True:
                frame = self._reader.read()
                self._queue.put(frame)
                if frame is None:
                    return
        except BaseException as exc:
            self._queue.put(exc)

    def read(self, timeout=10):
        try:
            frame = self._queue.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError("timed out waiting for endpoint frame") from exc
        if isinstance(frame, BaseException):
            raise frame
        return frame


class EndpointProcess:
    def __init__(self, process, boundary, first_frame=None, attached=False, read_replies=True):
        self.process = process
        self.boundary = boundary
        self.first_frame = first_frame
        self.attached = attached
        self.inbox = FrameInbox(process.stdout, boundary) if read_replies and not attached else None
        self._next_id = 1

    def send_frame(self, kind, value):
        frame = FRAMING.encode(self.boundary, kind, value)
        _write_all(self.process.stdin, frame)

    def request(self, op, args=None, deadline_seconds=None):
        request_id = self._next_id
        self._next_id += 1
        self.send_frame(
            "request",
            {"id": request_id, "op": op, "args": {} if args is None else args, "deadline_seconds": deadline_seconds},
        )
        return request_id

    def read_frame(self, timeout=10):
        if self.inbox is None:
            raise RuntimeError("attached channels carry raw bytes after their greeting")
        try:
            return self.inbox.read(timeout)
        except TimeoutError:
            self.terminate()
            raise

    def read_initial(self, timeout=10):
        if self.first_frame is not None:
            frame = self.first_frame
            self.first_frame = None
            return frame
        result_queue = queue.Queue()

        def read_one():
            try:
                result_queue.put(FRAMING.FrameReader(self.process.stdout, self.boundary).read())
            except BaseException as exc:
                result_queue.put(exc)

        threading.Thread(target=read_one, name="initial-frame", daemon=True).start()
        try:
            frame = result_queue.get(timeout=timeout)
        except queue.Empty as exc:
            self.terminate()
            raise TimeoutError("timed out waiting for initial endpoint frame") from exc
        if isinstance(frame, BaseException):
            raise frame
        return frame

    def write_stdin(self, data):
        _write_all(self.process.stdin, data)

    def close_stdin(self):
        if self.process.stdin is not None:
            self.process.stdin.close()

    def read_raw(self, size, timeout=10):
        result_queue = queue.Queue()

        def read_exact():
            try:
                parts = []
                remaining = size
                while remaining:
                    part = self.process.stdout.read(remaining)
                    if not part:
                        raise EOFError("attached channel ended before all bytes arrived")
                    parts.append(part)
                    remaining -= len(part)
                result_queue.put(b"".join(parts))
            except BaseException as exc:
                result_queue.put(exc)

        threading.Thread(target=read_exact, name="raw-reader", daemon=True).start()
        try:
            result = result_queue.get(timeout=timeout)
        except queue.Empty as exc:
            self.terminate()
            raise TimeoutError("timed out reading attached channel bytes") from exc
        if isinstance(result, BaseException):
            raise result
        return result

    def read_to_end(self, timeout=10):
        result_queue = queue.Queue()

        def read_all():
            try:
                result_queue.put(self.process.stdout.read())
            except BaseException as exc:
                result_queue.put(exc)

        threading.Thread(target=read_all, name="end-reader", daemon=True).start()
        try:
            result = result_queue.get(timeout=timeout)
        except queue.Empty as exc:
            self.terminate()
            raise TimeoutError("timed out waiting for the attached channel to end") from exc
        if isinstance(result, BaseException):
            raise result
        return result

    def wait(self, timeout=10):
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            self.terminate()
            raise TimeoutError("endpoint process did not exit") from exc

    def close(self, timeout=10):
        if self.process.poll() is None and self.process.stdin is not None:
            try:
                self.send_frame("close", {})
            except (BrokenPipeError, OSError):
                pass
        return self.wait(timeout)

    def terminate(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=5)


def _write_all(stream, data):
    offset = 0
    while offset < len(data):
        count = stream.write(data[offset:])
        if count is None:
            return
        if count <= 0:
            raise OSError("pipe accepted no bytes")
        offset += count
    stream.flush()


def _read_initial(process, boundary, timeout=10):
    result_queue = queue.Queue()

    def read_one():
        try:
            result_queue.put(FRAMING.FrameReader(process.stdout, boundary).read())
        except BaseException as exc:
            result_queue.put(exc)

    threading.Thread(target=read_one, name="initial-frame", daemon=True).start()
    try:
        result = result_queue.get(timeout=timeout)
    except queue.Empty as exc:
        process.kill()
        process.wait(timeout=5)
        raise TimeoutError("timed out waiting for endpoint hello") from exc
    if isinstance(result, BaseException):
        raise result
    return result


def start_session(
    interpreter,
    package,
    *,
    cwd,
    home=None,
    env_overrides=None,
    hello_overrides=None,
    attach=None,
    code_protocol=1,
    send_hello=True,
    wait_for_initial=True,
    read_replies=True,
    socket_stdio=None,
):
    """Start an endpoint with its code and hello frames."""
    boundary = FRAMING.new_boundary()
    modules = {
        "framing": (ENDPOINT_DIR / "framing.py").read_text(encoding="utf-8"),
        "server": (ENDPOINT_DIR / "server.py").read_text(encoding="utf-8"),
        "testops": TESTOPS_PATH.read_text(encoding="utf-8"),
    }
    code = {"protocol": code_protocol, "package": package, "modules": modules, "entry": "server", "ops": ["testops"]}
    loader_source = (ENDPOINT_DIR / "loader.py").read_text(encoding="utf-8")
    environment = os.environ.copy()
    if home is not None:
        environment["HOME"] = str(home)
    if env_overrides:
        environment.update(env_overrides)
    child_stdio = subprocess.PIPE if socket_stdio is None else socket_stdio[1]
    process = subprocess.Popen(
        [interpreter, "-I", "-c", loader_source],
        stdin=child_stdio,
        stdout=child_stdio,
        stderr=subprocess.PIPE,
        cwd=str(cwd),
        env=environment,
        bufsize=0,
    )
    if socket_stdio is not None:
        controller, child = socket_stdio
        child.close()
        process.stdin = controller.makefile("wb", buffering=0)
        process.stdout = controller.makefile("rb", buffering=0)
    _write_all(process.stdin, (boundary + "\n").encode("ascii"))
    _write_all(process.stdin, FRAMING.encode(boundary, "code", code))
    if send_hello:
        hello = {"protocol": 1, "idle_seconds": None, "checkpoints": [], "attach": attach, "test": {}}
        if hello_overrides:
            hello.update(hello_overrides)
        _write_all(process.stdin, FRAMING.encode(boundary, "hello", hello))
    first_frame = None
    if wait_for_initial:
        first_frame = _read_initial(process, boundary)
    return EndpointProcess(
        process, boundary, first_frame=first_frame, attached=attach is not None, read_replies=read_replies
    )
