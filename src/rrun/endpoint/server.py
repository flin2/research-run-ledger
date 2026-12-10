# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Endpoint session dispatcher and framed control server."""

import hmac
import importlib
import json
import math
import os
import pwd
import re
import secrets
import select
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback

from . import framing

PROTOCOL_VERSION = 1
EXIT_CLOSED = framing.EXIT_CLOSED
EXIT_CHECKPOINT = framing.EXIT_CHECKPOINT
EXIT_PROTOCOL = framing.EXIT_PROTOCOL
EXIT_REMOTE_TIMEOUT = framing.EXIT_REMOTE_TIMEOUT
EXIT_IDLE = framing.EXIT_IDLE
CHANNEL_ACCEPT_TIMEOUT = 30
CHANNEL_CLOSE_CHECK_MS = 100
_OP_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_checkpoint_names = ()
_checkpoint_writer = None


class OpError(Exception):
    """A failure an operation intends to report to its caller."""

    def __init__(self, code, message, detail=None):
        if not isinstance(code, str) or _OP_RE.fullmatch(code) is None:
            raise ValueError("operation error code is invalid")
        self.code = code
        self.message = str(message)
        self.detail = detail
        super().__init__(self.message)


class ProtocolError(Exception):
    """A valid frame carried a message outside the session protocol."""


def checkpoint(name):
    """Stop at a requested checkpoint in a framed session.

    Endpoint modules should call ``ctx.checkpoint``, which also works in process;
    this module function only works in a framed session.
    """
    if name in _checkpoint_names and _checkpoint_writer is not None:
        _checkpoint_writer.write("checkpoint", {"name": name})
        os._exit(EXIT_CHECKPOINT)


class RequestContext:
    def __init__(self, hello, deadline, broker=None, checkpoint_callback=None):
        self.hello = hello
        self.deadline = deadline
        self._broker = broker
        self._checkpoint_callback = checkpoint_callback

    def checkpoint(self, name):
        if self._checkpoint_callback is not None:
            self._checkpoint_callback(name)

    def channel(self, token, timeout_seconds=30):
        if self._broker is None:
            raise OpError("channel_unavailable", "a second channel is unavailable in this transport")
        return self._broker.channel(token, timeout_seconds)


class Dispatcher:
    """Dispatch requests without imposing a transport or thread model."""

    def __init__(self, ops, hello, broker=None, checkpoint_callback=None):
        self.ops = dict(ops)
        self.hello = hello
        self.broker = broker
        self.checkpoint_callback = checkpoint_callback

    def handle(self, request_dict, deadline=None):
        request_id = request_dict.get("id")
        op_name = request_dict.get("op")
        args = request_dict.get("args")
        try:
            if deadline is None:
                seconds = request_dict.get("deadline_seconds")
                if seconds is not None:
                    deadline = time.monotonic() + seconds
            context = RequestContext(self.hello, deadline, self.broker, self.checkpoint_callback)
            operation = self.ops.get(op_name)
            if operation is None:
                raise OpError("unknown_op", f"unknown operation: {op_name}")
            result = operation(args, context)
            reply = {"id": request_id, "ok": True, "result": result}
            json.dumps(reply, ensure_ascii=False, allow_nan=False)
            return reply
        except OpError as exc:
            reply = {
                "id": request_id,
                "ok": False,
                "error": {"code": exc.code, "message": exc.message, "detail": exc.detail},
            }
            try:
                json.dumps(reply, ensure_ascii=False, allow_nan=False)
            except (TypeError, ValueError):
                return _internal_reply(request_id, TypeError("operation error detail is not JSON serializable"), "")
            return reply
        except Exception as exc:
            return _internal_reply(request_id, exc, traceback.format_exc())


class ChannelBroker:
    """Create one-use local sockets for payload operations."""

    def __init__(self):
        self._lock = threading.RLock()
        self._listeners = {}

    def new_channel(self):
        token = secrets.token_hex(16)
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        temp_dir = None
        socket_path = None
        try:
            if sys.platform.startswith("linux"):
                name = "s-" + secrets.token_hex(16)
                listener.bind("\0" + name)
                address = "abstract:" + name
            else:
                temp_dir = tempfile.mkdtemp()
                socket_path = os.path.join(temp_dir, "s")
                if len(os.fsencode(socket_path)) > 100:
                    os.rmdir(temp_dir)
                    temp_dir = tempfile.mkdtemp(dir="/tmp")
                    socket_path = os.path.join(temp_dir, "s")
                if len(os.fsencode(socket_path)) > 100:
                    raise OSError("temporary socket path exceeds 100 bytes")
                listener.bind(socket_path)
                address = "path:" + socket_path
            listener.listen(1)
            entry = {
                "listener": listener,
                "socket_path": socket_path,
                "temp_dir": temp_dir,
                "ready": threading.Event(),
                "connection": None,
                "candidate": None,
                "error": None,
                "claimed": False,
                "cancelled": False,
                "listener_cleaned": False,
            }
            with self._lock:
                self._listeners[token] = entry
            threading.Thread(target=self._accept, args=(token, entry), name="channel-accept", daemon=True).start()
            return {"address": address, "token": token}
        except BaseException:
            with self._lock:
                self._listeners.pop(token, None)
            self._cleanup_entry(
                {
                    "listener": listener,
                    "socket_path": socket_path,
                    "temp_dir": temp_dir,
                    "listener_cleaned": False,
                    "candidate": None,
                    "connection": None,
                },
                close_connection=True,
            )
            raise

    def _cleanup_entry(self, entry, close_connection=False):
        with self._lock:
            if entry.get("listener_cleaned"):
                listener = None
                socket_path = None
                temp_dir = None
            else:
                entry["listener_cleaned"] = True
                listener = entry.get("listener")
                socket_path = entry.get("socket_path")
                temp_dir = entry.get("temp_dir")
            connections = []
            if close_connection:
                for name in ("candidate", "connection"):
                    connection = entry.get(name)
                    if connection is not None:
                        connections.append(connection)
                        entry[name] = None
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass
        if socket_path and os.path.exists(socket_path):
            try:
                os.unlink(socket_path)
            except OSError:
                pass
        if temp_dir and os.path.isdir(temp_dir):
            try:
                os.rmdir(temp_dir)
            except OSError:
                pass
        for connection in connections:
            try:
                connection.close()
            except OSError:
                pass

    def _record_failure(self, entry, error):
        with self._lock:
            if not entry["cancelled"] and entry["error"] is None:
                entry["error"] = error
            entry["candidate"] = None
            entry["ready"].set()

    def _accept(self, token, entry):
        connection = None
        try:
            listener = entry["listener"]
            listener.settimeout(CHANNEL_ACCEPT_TIMEOUT)
            connection, _ = listener.accept()
            connection.settimeout(CHANNEL_ACCEPT_TIMEOUT)
            with self._lock:
                if entry["cancelled"]:
                    raise OpError("channel_refused", "channel was closed")
                entry["candidate"] = connection
            if sys.platform.startswith("linux"):
                credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
                _peer_pid, peer_uid, _peer_gid = struct.unpack("3i", credentials)
                if peer_uid != os.getuid():
                    raise OpError("channel_refused", "channel peer belongs to another user")
            supplied = bytearray()
            while len(supplied) <= 128 and not supplied.endswith(b"\n"):
                part = connection.recv(1)
                if not part:
                    break
                supplied.extend(part)
            expected = (token + "\n").encode("ascii")
            if not hmac.compare_digest(bytes(supplied), expected):
                raise OpError("channel_refused", "channel token was refused")
            connection.sendall(b"ok\n")
            connection.settimeout(None)
            with self._lock:
                if entry["cancelled"]:
                    raise OpError("channel_refused", "channel was closed")
                entry["candidate"] = None
                entry["connection"] = connection
                entry["ready"].set()
                connection = None
        except (socket.timeout, BlockingIOError):
            self._record_failure(
                entry,
                OpError("channel_timeout", f"no channel connection arrived within {CHANNEL_ACCEPT_TIMEOUT} seconds"),
            )
        except OpError as exc:
            self._record_failure(entry, exc)
        except (OSError, ValueError, struct.error) as exc:
            self._record_failure(entry, OpError("channel_refused", f"channel connection was refused: {exc}"))
        finally:
            if connection is not None:
                try:
                    connection.close()
                except OSError:
                    pass
            self._cleanup_entry(entry)

    def channel(self, token, timeout_seconds=30):
        if not isinstance(token, str) or not _valid_seconds(timeout_seconds, allow_none=False):
            raise OpError("channel_refused", "invalid channel token or timeout")
        with self._lock:
            entry = self._listeners.get(token)
            if entry is None or entry["claimed"]:
                raise OpError("channel_refused", "channel token was not issued or has already been used")
            entry["claimed"] = True
        ready = entry["ready"].wait(timeout_seconds)
        with self._lock:
            if not ready and not entry["ready"].is_set():
                if self._listeners.get(token) is entry:
                    self._listeners.pop(token, None)
                entry["cancelled"] = True
                error = OpError("channel_timeout", f"no channel outcome arrived within {timeout_seconds} seconds")
                entry["error"] = error
                entry["ready"].set()
                connection = None
            else:
                error = entry["error"]
                connection = entry["connection"]
                if self._listeners.get(token) is entry:
                    self._listeners.pop(token, None)
                if entry["cancelled"] and error is None:
                    error = OpError("channel_refused", "channel was closed")
                if error is None and connection is not None:
                    entry["connection"] = None
                elif error is None:
                    error = OpError("channel_refused", "channel connection was not available")
        self._cleanup_entry(entry, close_connection=error is not None)
        if error is not None:
            raise error
        return connection

    def close_all(self):
        with self._lock:
            entries = list(self._listeners.values())
            self._listeners.clear()
            for entry in entries:
                entry["cancelled"] = True
                if entry["error"] is None:
                    entry["error"] = OpError("channel_refused", "channel broker was closed")
                entry["ready"].set()
        for entry in entries:
            self._cleanup_entry(entry, close_connection=True)


def _internal_reply(request_id, exception, detail):
    return {
        "id": request_id,
        "ok": False,
        "error": {
            "code": "endpoint_internal",
            "message": f"{type(exception).__name__}: {exception}",
            "detail": detail,
        },
    }


def _ping(args, context):
    return {}


def _channel_open(args, context):
    try:
        return context._broker.new_channel()
    except OpError:
        raise
    except (OSError, ValueError) as exc:
        raise OpError("channel_unavailable", f"could not open a second channel: {exc}") from exc


def operation_registry(code):
    operations = {"ping": _ping, "channel_open": _channel_open}
    package = code["package"]
    for module_name in code["ops"]:
        full_name = (
            module_name
            if module_name == package or module_name.startswith(package + ".")
            else package + "." + module_name
        )
        module = importlib.import_module(full_name)
        additions = getattr(module, "OPS", None)
        if not isinstance(additions, dict):
            raise ProtocolError("operation module must define an OPS dictionary")
        for name, operation in additions.items():
            if not isinstance(name, str) or _OP_RE.fullmatch(name) is None or not callable(operation):
                raise ProtocolError("operation registry contains an invalid name or callable")
            if name in operations:
                raise ProtocolError(f"operation name is defined more than once: {name}")
            operations[name] = operation
    return operations


_operation_registry = operation_registry


def endpoint_home(account=None):
    """Return the absolute environment home or the account's home directory."""
    home = os.environ.get("HOME", "")
    if os.path.isabs(home):
        return home
    if account is None:
        account = pwd.getpwuid(os.getuid())
    return account.pw_dir


def identity():
    user = subprocess.check_output(["id", "-un"], stderr=subprocess.DEVNULL).decode("utf-8", "replace").strip()
    try:
        host = subprocess.check_output(["hostname", "-f"], stderr=subprocess.DEVNULL).decode("utf-8", "replace").strip()
        if not host:
            raise OSError("hostname -f returned an empty name")
        host_source = "hostname -f"
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        host = socket.getfqdn()
        host_source = "getfqdn"
    return {
        "protocol": PROTOCOL_VERSION,
        "python": "{}.{}.{}".format(*sys.version_info[:3]),
        "user": user,
        "host": host,
        "host_source": host_source,
        "home": endpoint_home(),
        "pid": os.getpid(),
    }


_identity = identity


def _valid_seconds(value, allow_none=True):
    if value is None:
        return allow_none
    if not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0:
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _validate_hello(value):
    if set(value) != {"protocol", "idle_seconds", "checkpoints", "attach", "test"}:
        raise ProtocolError("hello fields are malformed")
    if type(value.get("protocol")) is not int or value.get("protocol") != PROTOCOL_VERSION:
        raise ProtocolError("unsupported protocol")
    if not _valid_seconds(value.get("idle_seconds")):
        raise ProtocolError("idle_seconds must be a nonnegative number or null")
    checkpoints = value.get("checkpoints")
    if not isinstance(checkpoints, list) or any(not isinstance(name, str) for name in checkpoints):
        raise ProtocolError("checkpoints must be a list of names")
    test = value.get("test")
    if not isinstance(test, dict) or any(
        not isinstance(name, str) or not isinstance(item, str) for name, item in test.items()
    ):
        raise ProtocolError("test must be an object of string values")
    attach = value.get("attach")
    if attach is not None and (
        not isinstance(attach, dict)
        or set(attach) != {"address", "token"}
        or not isinstance(attach.get("address"), str)
        or not isinstance(attach.get("token"), str)
    ):
        raise ProtocolError("attach must be null or contain an address and token")
    return value


def _validate_request(value):
    if set(value) != {"id", "op", "args", "deadline_seconds"}:
        raise ProtocolError("request fields are malformed")
    request_id = value.get("id")
    if not isinstance(request_id, int) or isinstance(request_id, bool):
        raise ProtocolError("request id must be an integer")
    if not isinstance(value.get("op"), str) or _OP_RE.fullmatch(value["op"]) is None:
        raise ProtocolError("request operation name is malformed")
    if not isinstance(value.get("args"), dict):
        raise ProtocolError("request args must be an object")
    if not _valid_seconds(value.get("deadline_seconds")):
        raise ProtocolError("deadline_seconds must be a nonnegative number or null")
    return request_id


def _timeout_reply(request_id, op_name, seconds):
    message = f"operation {op_name} exceeded its {seconds} second deadline"
    return {
        "id": request_id,
        "ok": False,
        "error": {"code": "remote_timeout", "message": message, "detail": None},
    }


def _write_reply(writer, reply, exit_status=None):
    try:
        writer.write("reply", reply)
    except (OSError, ValueError):
        return EXIT_PROTOCOL
    return exit_status


def _attach_socket(address, token):
    if address.startswith("abstract:") and sys.platform.startswith("linux"):
        target = "\0" + address[len("abstract:") :]
    elif address.startswith("path:"):
        target = address[len("path:") :]
    else:
        raise ValueError("unsupported channel address")
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        connection.settimeout(30)
        connection.connect(target)
        connection.sendall((token + "\n").encode("ascii"))
        reply = bytearray()
        while len(reply) < 8 and not reply.endswith(b"\n"):
            part = connection.recv(1)
            if not part:
                break
            reply.extend(part)
        if bytes(reply) != b"ok\n":
            raise OSError("channel token was refused")
        connection.settimeout(None)
        return connection
    except BaseException:
        connection.close()
        raise


def _write_all(stream, data):
    offset = 0
    while offset < len(data):
        count = stream.write(data[offset:])
        if count is None:
            return
        if count <= 0:
            raise OSError("stream accepted no bytes")
        offset += count
    stream.flush()


def _relay(connection, source, destination):
    failures = []
    read_source = getattr(source, "read1", None)
    if read_source is None:
        read_source = source.read

    def input_to_socket():
        try:
            # Over SSH the workstation sees end of stream only when this process exits.
            # So stop waiting for stdin once the op has closed the socket entirely, not just half-closed it.
            # poll() cannot wait for that: macOS reports a half-close as POLLHUP, and POLLOUT is ready at once.
            # Linux and macOS give a POLLOUT registration POLLHUP only after a full close; check it while stdin is idle.
            stdin_ready = select.poll()
            stdin_ready.register(source, select.POLLIN)
            peer_state = select.poll()
            peer_state.register(connection, select.POLLOUT)
            while True:
                if not stdin_ready.poll(CHANNEL_CLOSE_CHECK_MS):
                    if any(events & (select.POLLHUP | select.POLLERR) for _fd, events in peer_state.poll(0)):
                        return
                    continue
                data = read_source(65536)
                if not data:
                    break
                connection.sendall(data)
            try:
                connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass
        except BaseException as exc:
            failures.append(exc)
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def socket_to_output():
        try:
            while True:
                data = connection.recv(65536)
                if not data:
                    break
                _write_all(destination, data)
            fd = destination.fileno()
            if stat.S_ISSOCK(os.fstat(fd).st_mode):
                # When stdin shares the socket, closing stdout alone cannot send EOF.
                destination.flush()
                with socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM) as output_socket:
                    output_socket.shutdown(socket.SHUT_WR)
            destination.close()
            # Python's standard streams do not own their descriptors.
            os.close(fd)
        except BaseException as exc:
            failures.append(exc)
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    input_thread = threading.Thread(target=input_to_socket, name="channel-input", daemon=True)
    output_thread = threading.Thread(target=socket_to_output, name="channel-output", daemon=True)
    input_thread.start()
    output_thread.start()
    input_thread.join()
    output_thread.join()
    connection.close()
    if failures:
        sys.stderr.write(f"channel relay failed: {failures[0]}\n")


class _Monitor:
    def __init__(self, writer, condition, pending, idle_seconds, get_last_frame, get_queued, broker):
        self.writer = writer
        self.condition = condition
        self.pending = pending
        self.idle_seconds = idle_seconds
        self.get_last_frame = get_last_frame
        self.get_queued = get_queued
        self.broker = broker
        self.stopping = False

    def stop(self):
        with self.writer.lock:
            self.stopping = True
            self.condition.notify_all()

    def run(self):
        while True:
            with self.writer.lock:
                if self.stopping:
                    return
                now = time.monotonic()
                for request_id, item in list(self.pending.items()):
                    deadline = item["deadline"]
                    finished_at = item["finished_at"]
                    if deadline is not None and deadline <= now and (finished_at is None or finished_at > deadline):
                        status = _write_reply(
                            self.writer, _timeout_reply(request_id, item["op"], item["seconds"]), EXIT_REMOTE_TIMEOUT
                        )
                        self.broker.close_all()
                        os._exit(status)
                if (
                    self.idle_seconds is not None
                    and not self.pending
                    and self.get_queued() == 0
                    and not getattr(self, "closing", False)
                    and now - self.get_last_frame() >= self.idle_seconds
                ):
                    self.writer.write("closing", {"reason": "idle"})
                    self.broker.close_all()
                    os._exit(EXIT_IDLE)
                wait_for = 0.1
                deadlines = [item["deadline"] for item in self.pending.values() if item["deadline"] is not None]
                if deadlines:
                    wait_for = min(wait_for, max(0.001, min(deadlines) - now))
                if self.idle_seconds is not None and not self.pending and self.get_queued() == 0:
                    wait_for = min(wait_for, max(0.001, self.idle_seconds - (now - self.get_last_frame())))
                self.condition.wait(timeout=wait_for)


def serve(boundary, code):
    global _checkpoint_names, _checkpoint_writer
    input_stream = sys.stdin.buffer
    output_stream = sys.stdout.buffer
    sys.stdout = sys.stderr
    # Terminate any banner line left incomplete by the login shell.
    output_stream.write(b"\n")
    reader = framing.FrameReader(input_stream, boundary)
    writer = framing.FrameWriter(output_stream, boundary)

    try:
        operations = _operation_registry(code)
    except BaseException as exc:
        sys.stderr.write(f"protocol error: {exc}\n")
        writer.write("closing", {"reason": "protocol", "message": str(exc)})
        return EXIT_PROTOCOL

    try:
        first = reader.read()
    except framing.FrameError as exc:
        sys.stderr.write(f"protocol error: {exc}\n")
        return EXIT_PROTOCOL
    if first is None or first[0] != "hello":
        message = "first session frame must be hello"
        writer.write("closing", {"reason": "protocol", "message": message})
        return EXIT_PROTOCOL
    hello_received_at = time.monotonic()
    try:
        hello = _validate_hello(first[1])
    except ProtocolError as exc:
        writer.write("closing", {"reason": "protocol", "message": str(exc)})
        return EXIT_PROTOCOL

    broker = ChannelBroker()
    _checkpoint_names = tuple(hello["checkpoints"])
    _checkpoint_writer = writer

    if hello["attach"] is not None:
        try:
            connection = _attach_socket(hello["attach"]["address"], hello["attach"]["token"])
        except BaseException as exc:
            writer.write("closing", {"reason": "attach_refused", "message": str(exc)})
            return EXIT_PROTOCOL
        try:
            greeting = _identity()
        except BaseException as exc:
            connection.close()
            writer.write("closing", {"reason": "protocol", "message": str(exc)})
            return EXIT_PROTOCOL
        greeting["attached"] = True
        writer.write("hello", greeting)
        _relay(connection, input_stream, output_stream)
        return EXIT_CLOSED

    try:
        greeting = _identity()
    except BaseException as exc:
        writer.write("closing", {"reason": "protocol", "message": str(exc)})
        return EXIT_PROTOCOL
    writer.write("hello", greeting)

    condition = threading.Condition(writer.lock)
    pending = {}
    seen_ids = set()
    last_frame = [hello_received_at]
    queued = [0]
    closing = [False]
    slots = threading.Semaphore(8)

    def get_last_frame():
        return last_frame[0]

    def get_queued():
        return queued[0]

    monitor = _Monitor(writer, condition, pending, hello["idle_seconds"], get_last_frame, get_queued, broker)
    monitor_thread = threading.Thread(target=monitor.run, name="session-watchdog", daemon=True)
    monitor_thread.start()

    exit_code = EXIT_CLOSED
    while True:
        try:
            frame = reader.read()
        except framing.FrameError as exc:
            sys.stderr.write(f"protocol error: {exc}\n")
            exit_code = EXIT_PROTOCOL
            break
        if frame is None:
            with writer.lock:
                closing[0] = True
                monitor.closing = True
                condition.notify_all()
            break
        received_at = time.monotonic()
        kind, value = frame
        with writer.lock:
            last_frame[0] = received_at
            condition.notify_all()
        if kind == "close":
            with writer.lock:
                closing[0] = True
                monitor.closing = True
                condition.notify_all()
            break
        if kind != "request":
            writer.write("closing", {"reason": "protocol", "message": "expected a request or close frame"})
            exit_code = EXIT_PROTOCOL
            break
        try:
            request_id = _validate_request(value)
        except ProtocolError as exc:
            writer.write("closing", {"reason": "protocol", "message": str(exc)})
            exit_code = EXIT_PROTOCOL
            break
        if request_id in seen_ids:
            writer.write("closing", {"reason": "protocol", "message": "request id was reused"})
            exit_code = EXIT_PROTOCOL
            break
        seen_ids.add(request_id)
        seconds = value["deadline_seconds"]
        deadline = None if seconds is None else received_at + seconds
        with writer.lock:
            queued[0] += 1
            condition.notify_all()
        slots.acquire()
        item = {"op": value["op"], "seconds": seconds, "deadline": deadline, "finished_at": None}
        with writer.lock:
            queued[0] -= 1
            pending[request_id] = item
            condition.notify_all()

        dispatcher = Dispatcher(operations, hello, broker, checkpoint)

        def run_request(
            request=value,
            identifier=request_id,
            item=item,
            request_dispatcher=dispatcher,
        ):
            deadline = item["deadline"]
            reply = None
            try:
                if deadline is None or time.monotonic() < deadline:
                    reply = request_dispatcher.handle(request, deadline)
            except BaseException as exc:
                reply = _internal_reply(identifier, exc, traceback.format_exc())
            finished_at = time.monotonic()
            item["finished_at"] = finished_at
            with writer.lock:
                try:
                    if deadline is not None and finished_at >= deadline:
                        status = _write_reply(
                            writer, _timeout_reply(identifier, item["op"], item["seconds"]), EXIT_REMOTE_TIMEOUT
                        )
                    else:
                        status = _write_reply(writer, reply)
                finally:
                    pending.pop(identifier, None)
                    condition.notify_all()
                    slots.release()
                if status is not None:
                    broker.close_all()
                    os._exit(status)

        worker = threading.Thread(target=run_request, name=f"request-{request_id}", daemon=True)
        worker.start()

    if exit_code == EXIT_PROTOCOL:
        monitor.stop()
        broker.close_all()
        return exit_code

    with writer.lock:
        closing[0] = True
        monitor.closing = True
        condition.notify_all()
        while pending:
            condition.wait()
    monitor.stop()
    monitor_thread.join(timeout=1)
    broker.close_all()
    _checkpoint_names = ()
    _checkpoint_writer = None
    return EXIT_CLOSED
