# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Controller side of the framed endpoint session."""

import base64
import errno
import fnmatch
import importlib
import math
import os
import queue
import re
import secrets
import shlex
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from ..endpoint import framing, server
from . import checkpoints
from .checkpoints import endpoint_checkpoints, stopped_at_endpoint, test_items
from .output import SESSION_ERRORS, ToolError

_ALIAS_RE = re.compile(r"^[A-Za-z0-9_.@-]+$")
_PYTHON_FORBIDDEN_RE = re.compile(r'["\x60\\!\x00-\x1f\x7f-\x9f]')
_PYTHON_LITERAL_DOLLAR_RE = re.compile(r"[$](?![A-Za-z_]|\{[A-Za-z_][A-Za-z0-9_]*\})")
_UNSUPPORTED_PYTHON_RE = re.compile(
    r"Unknown option.*-I|unknown option -- I|SyntaxError|python 3\.8 or newer is required", re.IGNORECASE
)
_MISSING_COMMAND_RE = re.compile(r"command not found|No such file or directory", re.IGNORECASE)
_HOST_KEY_RE = re.compile(
    r"Host key verification failed|REMOTE HOST IDENTIFICATION HAS CHANGED|"
    r"No [A-Z0-9]+ host key is known|host key .* (has changed|is not known)",
    re.IGNORECASE,
)
_AUTH_RE = re.compile(
    r"Permission denied|Too many authentication failures|agent refused|sign_and_send_pubkey|no mutual signature",
    re.IGNORECASE,
)
_STALE_RE = re.compile(r"mux_client|[Cc]ontrol ?[Ss]ocket|ControlPath|master (is dead|refused)", re.IGNORECASE)
_STDERR_LIMIT = 64 * 1024
_NO_FRAME = object()


def ssh_argv(
    alias: str,
    *,
    fresh_login: bool,
    login_shell: bool,
    python: str,
    ssh: str = "ssh",
    ssh_config: str | os.PathLike[str] | None = None,
    extra_options: tuple[str, ...] | list[str] = (),
    control_path: str | None = None,
    attached: bool = False,
) -> list[str]:
    """Return the one SSH invocation profile used for endpoint sessions."""
    if not isinstance(alias, str) or _ALIAS_RE.fullmatch(alias) is None or alias.startswith("-"):
        raise ToolError("config_invalid", f"invalid SSH alias {alias!r}", exit_class="usage")
    command = remote_command(python, login_shell=login_shell)
    argv = [
        ssh,
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=20",
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
    ]
    if control_path is not None:
        master = "no" if attached else "yes"
        # OpenSSH parses -o values as configuration lines and expands percent tokens in paths.
        path = control_path.replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"')
        argv.extend(["-o", f"ControlMaster={master}", "-o", f'ControlPath="{path}"'])
        if not attached:
            argv.extend(["-o", "ControlPersist=no"])
    elif fresh_login:
        argv.extend(["-o", "ControlMaster=no", "-o", "ControlPath=none"])
    if ssh_config is not None:
        argv.extend(["-F", os.fspath(ssh_config)])
    argv.extend(extra_options)
    argv.extend([alias, command])
    return argv


def loader_source() -> str:
    """Read the standalone loader without importing it."""
    path = Path(__file__).resolve().parent.parent / "endpoint" / "loader.py"
    return path.read_text(encoding="utf-8")


def loader_command(python: str) -> str:
    """Build a shell-safe one-line command that executes the bundled loader."""
    if not isinstance(python, str) or not python or _PYTHON_FORBIDDEN_RE.search(python):
        raise ToolError("config_invalid", f"invalid interpreter in ssh.python: {python!r}", exit_class="usage")
    if python.startswith("~/"):
        python = "$HOME/" + python[2:]
    # Leave simple variable references expandable and quote other dollar signs literally.
    python = _PYTHON_LITERAL_DOLLAR_RE.sub("\"'$'\"", python)
    encoded = base64.b64encode(loader_source().encode("utf-8")).decode("ascii")
    return f"\"{python}\" -I -c \"import base64;exec(compile(base64.b64decode('{encoded}'),'<loader>','exec'))\""


def remote_command(python: str, *, login_shell: bool) -> str:
    """Return the command string interpreted by the site's login shell."""
    command = "exec " + loader_command(python)
    if login_shell:
        return "bash -l -c " + shlex.quote(command)
    return command


def endpoint_modules(package_module: Any) -> dict[str, str]:
    """Read endpoint module sources from an imported package directory."""
    package_paths = getattr(package_module, "__path__", None)
    directory = Path(next(iter(package_paths))) if package_paths else Path(package_module.__file__).resolve().parent
    modules = {}
    for path in sorted(directory.glob("*.py")):
        if path.name in {"__init__.py", "loader.py"}:
            continue
        modules[path.stem] = path.read_text(encoding="utf-8")
    return modules


class _StderrTail:
    def __init__(self, stream: Any) -> None:
        self._data = bytearray()
        self._lock = threading.Lock()
        self._stream = stream
        self._thread = threading.Thread(target=self._drain, name="session-stderr", daemon=True)
        self._thread.start()

    def _drain(self) -> None:
        read = getattr(self._stream, "read1", self._stream.read)
        while True:
            try:
                chunk = read(8192)
            except (OSError, ValueError):
                return
            if not chunk:
                return
            with self._lock:
                self._data.extend(chunk)
                if len(self._data) > _STDERR_LIMIT:
                    del self._data[: len(self._data) - _STDERR_LIMIT]

    def text(self) -> str:
        with self._lock:
            raw = bytes(self._data)
        return raw.decode("utf-8", "replace")

    def last_line(self) -> str:
        lines = self.text().splitlines()
        return lines[-1].strip() if lines else ""

    def join(self) -> None:
        self._thread.join(timeout=0.5)


def _write_all(stream: Any, data: bytes) -> None:
    offset = 0
    while offset < len(data):
        count = stream.write(data[offset:])
        if count is None:
            offset = len(data)
        elif count <= 0:
            raise OSError("stream accepted no bytes")
        else:
            offset += count
    flush = getattr(stream, "flush", None)
    if flush is not None:
        flush()


def _read_first(stream: Any, boundary: str, timeout: float) -> tuple[Any, framing.FrameReader]:
    reader = framing.FrameReader(stream, boundary)
    result: queue.Queue[Any] = queue.Queue(maxsize=1)

    def read_one() -> None:
        try:
            result.put(reader.read())
        except BaseException as exc:
            result.put(exc)

    threading.Thread(target=read_one, name="session-hello", daemon=True).start()
    try:
        value = result.get(timeout=timeout)
    except queue.Empty:
        return _NO_FRAME, reader
    if isinstance(value, BaseException):
        return value, reader
    return value, reader


def _stop_process(process: Any) -> None:
    if process is None:
        return
    try:
        if process.poll() is None:
            process.kill()
    except (OSError, ProcessLookupError):
        pass
    try:
        process.wait(timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        pass


def _session_tool_error(code: str, alias: str, message: str, *, fix: str | None = None) -> ToolError:
    exit_class = SESSION_ERRORS[code]
    retry = exit_class == "unreachable"
    return ToolError(code, message, exit_class=exit_class, retry=retry, fix=fix)


def _prehello_error(
    alias: str,
    python: str,
    process: Any,
    stderr: _StderrTail | None,
    *,
    reason: str | None = None,
) -> ToolError:
    if stderr is not None:
        stderr.join()
    if reason == "hello_timeout":
        code = "unreachable"
    else:
        status = process.poll() if process is not None else None
        if status is None and process is not None:
            try:
                status = process.wait(timeout=0.2)
            except (OSError, subprocess.TimeoutExpired):
                _stop_process(process)
                status = process.poll()
        err = "" if stderr is None else stderr.text()
        if status == 90 or _UNSUPPORTED_PYTHON_RE.search(err):
            code = "interpreter_missing"
        elif status in (126, 127) or (
            _MISSING_COMMAND_RE.search(err)
            and Path(python.replace("${", "").replace("$", "").replace("~", "")).name.lower() in err.lower()
        ):
            code = "interpreter_missing"
        elif status == 255 and _HOST_KEY_RE.search(err):
            code = "host_key"
        elif status == 255 and _AUTH_RE.search(err):
            code = "auth"
        elif status == 255 and _STALE_RE.search(err):
            code = "stale_shared_connection"
        else:
            code = "unreachable"
    tail = "" if stderr is None else stderr.last_line()
    status = process.poll() if process is not None else None
    detail = tail or reason or (f"exit {status}" if status is not None else "no hello reply")
    message = f"could not start a session with alias {alias!r}: {detail}"
    if code == "stale_shared_connection":
        fix = f"ssh -O exit {alias}"
    elif code == "interpreter_missing":
        fix = "check [ssh] python in the site file"
    else:
        fix = f"ssh {alias} true"
    return _session_tool_error(code, alias, message, fix=fix)


def host_matches(host: object, patterns: list[str]) -> bool:
    """Whether a host matches one of the patterns. Host names have no case."""
    return isinstance(host, str) and any(fnmatch.fnmatchcase(host.lower(), pattern.lower()) for pattern in patterns)


def _identity_mismatch(user: str, hostnames: list[str], hello: dict[str, Any]) -> ToolError | None:
    actual_user = hello.get("user")
    actual_host = hello.get("host")
    if actual_user == user and host_matches(actual_host, hostnames):
        return None
    expected = f"user {user!r}, hostnames {hostnames!r}"
    seen = f"user {actual_user!r}, host {actual_host!r}"
    return _session_tool_error(
        "identity_mismatch",
        "",
        f"site identity mismatch: expected {expected}; saw {seen}",
        fix="check [site] user and hostnames in the site file",
    )


class Channel:
    """Raw byte stream carried by an attached endpoint process."""

    def __init__(self, process: Any, token: str) -> None:
        self.process = process
        self.token = token
        self._closed_write = False

    def write(self, data: bytes) -> int:
        if self._closed_write:
            raise ValueError("channel write side is closed")
        _write_all(self.process.stdin, data)
        return len(data)

    def read(self, size: int) -> bytes:
        stream = self.process.stdout
        read = getattr(stream, "read1", stream.read)
        return read(size)

    def close_write(self) -> None:
        if not self._closed_write:
            self._closed_write = True
            if self.process.stdin is not None:
                self.process.stdin.close()

    def close(self) -> None:
        self.close_write()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            _stop_process(self.process)


class _SocketChannel(Channel):
    def __init__(self, connection: socket.socket, token: str) -> None:
        self._connection = connection
        self.token = token
        self._closed_write = False

    def write(self, data: bytes) -> int:
        if self._closed_write:
            raise ValueError("channel write side is closed")
        self._connection.sendall(data)
        return len(data)

    def read(self, size: int) -> bytes:
        return self._connection.recv(size)

    def close_write(self) -> None:
        if not self._closed_write:
            self._closed_write = True
            try:
                self._connection.shutdown(socket.SHUT_WR)
            except OSError as exc:
                if exc.errno != errno.ENOTCONN:
                    raise

    def close(self) -> None:
        self._closed_write = True
        self._connection.close()


class _InProcessChannelBroker:
    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self._connections: dict[str, socket.socket] = {}

    def open_channel(self) -> Channel:
        token = secrets.token_hex(16)
        controller, endpoint = socket.socketpair()
        with self._lock:
            self._connections[token] = endpoint
        return _SocketChannel(controller, token)

    def channel(self, token: str, timeout_seconds: float) -> socket.socket:
        with self._lock:
            connection = self._connections.pop(token, None) if isinstance(token, str) else None
        if connection is None:
            raise server.OpError("channel_refused", "channel token was not issued or has already been used")
        return connection

    def close_all(self) -> None:
        with self._lock:
            for connection in self._connections.values():
                connection.close()
            self._connections.clear()


class Session:
    """One control session with concurrent request and payload-channel support."""

    def __init__(self) -> None:
        self.hello: dict[str, Any] = {}
        self.alias = "local"
        self.python = "python3"
        self.transport: Any = None
        self._process: Any = None
        self._boundary: str | None = None
        self._writer: framing.FrameWriter | None = None
        self._reader: framing.FrameReader | None = None
        self._stderr: _StderrTail | None = None
        self._pending: dict[int, queue.Queue[Any]] = {}
        self._pending_lock = threading.RLock()
        self._send_lock = threading.RLock()
        self._next_id = 1
        self._reader_failure: BaseException | str | None = None
        self._closing_reason: str | None = None
        self._reader_thread: threading.Thread | None = None
        self._keepalive_stop = threading.Event()
        self._error_classes: dict[str, str] = {}
        self._dispatcher: Any = None
        self._broker: _InProcessChannelBroker | None = None
        self._ssh_directory: tempfile.TemporaryDirectory | None = None
        self._channels: list[Channel] = []

    @classmethod
    def open(
        cls,
        transport: Any,
        *,
        user: str,
        hostnames: list[str],
        package: str,
        modules: dict[str, str],
        ops: list[str],
        error_classes: dict[str, str] | None = None,
        idle_seconds: float | None = 600,
        hello_timeout: float = 60,
    ) -> "Session":
        from .transport import InProcessTransport, SSHTransport

        if isinstance(transport, InProcessTransport):
            return cls._open_inprocess(
                transport,
                user=user,
                hostnames=hostnames,
                package=package,
                ops=ops,
                error_classes=error_classes,
            )

        session = cls()
        session.transport = transport
        session._error_classes = {} if error_classes is None else dict(error_classes)
        session.alias = getattr(transport, "alias", "local")
        session.python = getattr(transport, "python", "python3")
        session._package = package
        session._modules = modules
        session._ops = ops
        session._idle_seconds = idle_seconds
        session._user = user
        session._hostnames = hostnames
        try:
            if isinstance(transport, SSHTransport):
                session._ssh_directory = transport.session_directory()
            process, boundary, writer, reader, stderr, hello = session._start_endpoint(
                alias=session.alias,
                python=session.python,
                package=package,
                modules=modules,
                ops=ops,
                idle_seconds=idle_seconds,
                hello_timeout=hello_timeout,
                attach=None,
            )
        except OSError as exc:
            session.close()
            raise _prehello_error(session.alias, session.python, None, None, reason=str(exc)) from exc
        except BaseException:
            session.close()
            raise
        session._process = process
        session._boundary = boundary
        session._writer = writer
        session._reader = reader
        session._stderr = stderr
        session.hello = hello
        mismatch = _identity_mismatch(user, hostnames, hello)
        if mismatch is not None:
            session.close()
            raise mismatch
        session._reader_thread = threading.Thread(target=session._read_replies, name="session-replies", daemon=True)
        session._reader_thread.start()
        if idle_seconds:
            threading.Thread(
                target=session._keepalive,
                args=(min(idle_seconds / 3, 60),),
                name="session-keepalive",
                daemon=True,
            ).start()
        return session

    def _start_endpoint(
        self,
        *,
        alias: str,
        python: str,
        package: str,
        modules: dict[str, str],
        ops: list[str],
        idle_seconds: float | None,
        hello_timeout: float,
        attach: dict[str, str] | None,
    ) -> tuple[Any, str, framing.FrameWriter, framing.FrameReader, _StderrTail, dict[str, Any]]:
        try:
            if self._ssh_directory is None:
                process = self.transport.start()
            else:
                control_path = os.path.join(self._ssh_directory.name, "cm")
                process = self.transport.start(control_path=control_path, attached=attach is not None)
        except OSError as exc:
            raise _prehello_error(alias, python, None, None, reason=str(exc)) from exc
        stderr = _StderrTail(process.stderr)
        boundary = framing.new_boundary()
        writer = framing.FrameWriter(process.stdin, boundary)
        try:
            _write_all(process.stdin, (boundary + "\n").encode("ascii"))
            writer.write(
                "code",
                {
                    "protocol": framing.PROTOCOL_VERSION,
                    "package": package,
                    "modules": modules,
                    "entry": "server",
                    "ops": ops,
                },
            )
            writer.write(
                "hello",
                {
                    "protocol": framing.PROTOCOL_VERSION,
                    "idle_seconds": idle_seconds,
                    "checkpoints": endpoint_checkpoints(),
                    "test": test_items(),
                    "attach": attach,
                },
            )
        except (BrokenPipeError, OSError, ValueError) as exc:
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason=str(exc)) from exc
        frame, reader = _read_first(process.stdout, boundary, hello_timeout)
        if frame is _NO_FRAME:
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason="hello_timeout")
        if isinstance(frame, BaseException):
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason=str(frame)) from frame
        if frame is None:
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason="stream ended before hello")
        kind, hello = frame
        if kind != "hello" or not isinstance(hello, dict):
            reason = (
                hello.get("reason", "unexpected first frame")
                if kind == "closing" and isinstance(hello, dict)
                else "unexpected first frame"
            )
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason=reason)
        if hello.get("protocol") != framing.PROTOCOL_VERSION:
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason="unsupported hello protocol")
        if attach is not None and hello.get("attached") is not True:
            _stop_process(process)
            raise _prehello_error(alias, python, process, stderr, reason="attached hello was not confirmed")
        return process, boundary, writer, reader, stderr, hello

    @classmethod
    def _open_inprocess(
        cls,
        transport: Any,
        *,
        user: str,
        hostnames: list[str],
        package: str,
        ops: list[str],
        error_classes: dict[str, str] | None,
    ) -> "Session":
        package_module = importlib.import_module(package)
        registry = server.operation_registry({"package": package_module.__name__, "ops": ops})
        identity = server.identity()
        session = cls()
        session.transport = transport
        session.alias = "local"
        session._error_classes = {} if error_classes is None else dict(error_classes)
        session.hello = identity
        mismatch = _identity_mismatch(user, hostnames, identity)
        if mismatch is not None:
            raise mismatch
        dispatch_hello = {
            **identity,
            "checkpoints": endpoint_checkpoints(),
            "test": test_items(),
        }
        session._broker = _InProcessChannelBroker(session._pending_lock)
        session._dispatcher = server.Dispatcher(
            registry,
            dispatch_hello,
            broker=session._broker,
            checkpoint_callback=checkpoints.endpoint_checkpoint,
        )
        return session

    def _keepalive(self, interval: float) -> None:
        while not self._keepalive_stop.wait(interval):
            try:
                self.request("ping", timeout=60)
            except ToolError:
                return

    def _read_replies(self) -> None:
        try:
            while True:
                frame = self._reader.read()
                if frame is None:
                    self._fail_reader("stream ended")
                    return
                kind, value = frame
                if kind == "reply":
                    request_id = value.get("id")
                    with self._pending_lock:
                        waiter = self._pending.get(request_id)
                    if waiter is not None:
                        waiter.put(value)
                elif kind == "closing":
                    reason = value.get("reason")
                    self._fail_reader(f"closing: {reason}" if reason else "closing")
                    return
                elif kind == "checkpoint":
                    stopped_at_endpoint(str(value.get("name", "unknown")))
                else:
                    self._fail_reader(f"unexpected frame {kind!r}")
                    return
        except BaseException as exc:
            self._fail_reader(exc)

    def _fail_reader(self, error: BaseException | str) -> None:
        with self._pending_lock:
            if self._reader_failure is not None:
                return
            self._reader_failure = error
            for waiter in self._pending.values():
                waiter.put(_NO_FRAME)

    def _disconnected_error(self, deadline: float | None) -> ToolError:
        if isinstance(self._reader_failure, ToolError):
            return self._reader_failure
        if deadline is not None and time.monotonic() >= deadline:
            code = "remote_timeout"
        else:
            code = "unreachable"
        reason = self._reader_failure
        detail = self._closing_reason
        if isinstance(reason, str) and reason.startswith("closing:"):
            detail = reason.partition(":")[2].strip()
        elif isinstance(reason, BaseException):
            detail = str(reason)
        message = f"session with alias {self.alias!r} ended before the reply"
        if detail:
            message += f" ({detail})"
        return _session_tool_error(code, self.alias, message)

    def request(self, op: str, args: dict[str, Any] | None = None, *, timeout: float | None = None) -> Any:
        if self._broker is not None:
            with self._pending_lock:
                request_id = self._next_id
                self._next_id += 1
            reply = self._dispatcher.handle(
                {"id": request_id, "op": op, "args": {} if args is None else args, "deadline_seconds": None}
            )
            return self._result_from_reply(reply)
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or timeout < 0
            or not math.isfinite(timeout)
        ):
            raise ToolError(
                "config_invalid", "request timeout must be a finite nonnegative number or null", exit_class="usage"
            )
        waiter: queue.Queue[Any] = queue.Queue(maxsize=2)
        started = time.monotonic()
        deadline = None if timeout is None else started + timeout
        with self._pending_lock:
            request_id = self._next_id
            self._next_id += 1
            if self._reader_failure is not None:
                raise self._disconnected_error(deadline)
            self._pending[request_id] = waiter
        try:
            try:
                with self._send_lock:
                    self._writer.write(
                        "request",
                        {
                            "id": request_id,
                            "op": op,
                            "args": {} if args is None else args,
                            "deadline_seconds": timeout,
                        },
                    )
            except (BrokenPipeError, OSError, ValueError) as exc:
                self._fail_reader(exc)
            wait_for = None if deadline is None else deadline + 10 - time.monotonic()
            if wait_for is not None and wait_for <= 0:
                raise queue.Empty
            reply = waiter.get(timeout=wait_for)
        except queue.Empty:
            _stop_process(self._process)
            self._fail_reader("client request timeout")
            raise _session_tool_error(
                "remote_timeout",
                self.alias,
                f"request {op!r} to alias {self.alias!r} received no reply within {timeout + 10:g} seconds",
            ) from None
        finally:
            with self._pending_lock:
                self._pending.pop(request_id, None)
        if reply is _NO_FRAME:
            raise self._disconnected_error(deadline)
        return self._result_from_reply(reply)

    def _result_from_reply(self, reply: dict[str, Any]) -> Any:
        if not isinstance(reply, dict) or not isinstance(reply.get("ok"), bool):
            raise ToolError("internal", "endpoint returned a malformed reply", exit_class="internal")
        if reply["ok"]:
            return reply.get("result")
        error = reply.get("error")
        if not isinstance(error, dict) or not isinstance(error.get("code"), str):
            raise ToolError("internal", "endpoint returned a malformed error reply", exit_class="internal")
        code = error["code"]
        message = error.get("message", code)
        if not isinstance(message, str):
            message = str(message)
        exit_class = SESSION_ERRORS.get(code, self._error_classes.get(code, "internal"))
        return_error = ToolError(code, message, exit_class=exit_class, retry=exit_class == "unreachable")
        raise return_error

    def open_channel(self, timeout: float = 30) -> Channel:
        if self._broker is not None:
            try:
                channel = self._broker.open_channel()
            except OSError as exc:
                raise ToolError(
                    "channel_unavailable", f"could not open a second channel: {exc}", exit_class="internal"
                ) from exc
            self._channels.append(channel)
            return channel
        address = self.request("channel_open", timeout=timeout)
        if not isinstance(address, dict) or not isinstance(address.get("token"), str):
            raise ToolError("internal", "endpoint returned a malformed channel address", exit_class="internal")
        process, _boundary, _writer, _reader, _stderr, hello = self._start_endpoint(
            alias=self.alias,
            python=self.python,
            package=self._package,
            modules=self._modules,
            ops=self._ops,
            idle_seconds=self._idle_seconds,
            hello_timeout=timeout,
            attach=address,
        )
        mismatch = _identity_mismatch(self._user, self._hostnames, hello)
        if mismatch is not None:
            _stop_process(process)
            raise mismatch
        channel = Channel(process, address["token"])
        self._channels.append(channel)
        return channel

    def close(self) -> int | None:
        self._keepalive_stop.set()
        try:
            for channel in self._channels:
                channel.close()
        finally:
            self._channels.clear()
            if self._broker is not None:
                self._broker.close_all()
            status = self._close_control()
        return status

    def _close_control(self) -> int | None:
        try:
            process = self._process
            if process is None:
                return None
            if process.poll() is None:
                try:
                    with self._send_lock:
                        self._writer.write("close", {})
                except (OSError, ValueError):
                    pass
            try:
                return process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                _stop_process(process)
                return process.poll()
        finally:
            if self._ssh_directory is not None:
                self._ssh_directory.cleanup()
                self._ssh_directory = None

    def __enter__(self) -> "Session":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()


def open_site_session(
    site: Any,
    config: Any,
    *,
    package: str,
    modules: dict[str, str],
    ops: list[str],
    error_classes: dict[str, str] | None = None,
    transport: Any = None,
    **kwargs: Any,
) -> Session:
    """Open a site session after selecting its effective local or SSH alias."""
    from .transport import transport_for_site

    selected = transport if transport is not None else transport_for_site(site, config)
    return Session.open(
        selected,
        user=site.site["user"],
        hostnames=site.site["hostnames"],
        package=package,
        modules=modules,
        ops=ops,
        error_classes=error_classes,
        **kwargs,
    )
