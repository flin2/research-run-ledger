# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Binary, whole-frame JSON transport for endpoint sessions."""

import json
import re
import secrets
import threading

MAX_FRAME = 64 * 1024 * 1024
MAX_NOISE = 1024 * 1024
PROTOCOL_VERSION = 1

EXIT_CLOSED = 0
EXIT_CHECKPOINT = 86
EXIT_OLD_PYTHON = 90
EXIT_PROTOCOL = 91
EXIT_REMOTE_TIMEOUT = 92
EXIT_IDLE = 93

_BOUNDARY_RE = re.compile(r"^[0-9a-f]{32}$")
_KIND_RE = re.compile(r"^[a-z][a-z_]*$")


class FrameError(Exception):
    """A frame was malformed or ended before it was complete."""


def new_boundary():
    """Return a fresh session boundary."""
    return secrets.token_hex(16)


def _check_boundary(boundary):
    if not isinstance(boundary, str) or _BOUNDARY_RE.fullmatch(boundary) is None:
        raise ValueError("boundary must be 32 lowercase hexadecimal characters")


def encode(boundary, kind, obj):
    """Encode one object frame."""
    _check_boundary(boundary)
    if not isinstance(kind, str) or _KIND_RE.fullmatch(kind) is None:
        raise ValueError("invalid frame kind")
    if not isinstance(obj, dict):
        raise TypeError("frame body must be an object")
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(body) > MAX_FRAME:
        raise ValueError("frame body exceeds MAX_FRAME")
    return (f"{boundary} {kind} {len(body)}\n").encode("ascii") + body + (f"\n{boundary} end\n").encode("ascii")


def _read_exact(stream, size):
    pieces = []
    remaining = size
    while remaining:
        piece = stream.read(remaining)
        if not piece:
            raise FrameError("frame body ended before its declared length")
        pieces.append(piece)
        remaining -= len(piece)
    return b"".join(pieces)


class FrameReader:
    """Read complete frames from a binary stream."""

    def __init__(self, stream, boundary):
        _check_boundary(boundary)
        self.stream = stream
        self.boundary = boundary
        self._prefix = (boundary + " ").encode("ascii")
        self._header_re = re.compile(
            rb"^" + re.escape(boundary.encode("ascii")) + rb" ([a-z][a-z_]*) (0|[1-9][0-9]*)\n$"
        )

    def read(self):
        """Return ``(kind, object)`` or ``None`` at a clean end of stream."""
        noise = 0
        while True:
            line = self.stream.readline()
            if line == b"":
                return None
            if not line.startswith(self._prefix):
                noise += len(line)
                if noise > MAX_NOISE:
                    raise FrameError("too much noise before a frame")
                continue
            match = self._header_re.fullmatch(line)
            if match is None:
                raise FrameError("malformed frame header")
            kind = match.group(1).decode("ascii")
            length_text = match.group(2)
            if len(length_text) > len(str(MAX_FRAME)):
                raise FrameError("frame body exceeds MAX_FRAME")
            length = int(length_text)
            if length > MAX_FRAME:
                raise FrameError("frame body exceeds MAX_FRAME")
            body = _read_exact(self.stream, length)
            end_line = _read_exact(self.stream, len(self.boundary) + 6)
            expected_end = (f"\n{self.boundary} end\n").encode("ascii")
            if end_line != expected_end:
                raise FrameError("malformed frame end line")
            try:
                value = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError) as exc:
                raise FrameError("frame body is not UTF-8 JSON") from exc
            if not isinstance(value, dict):
                raise FrameError("frame body must be a JSON object")
            return kind, value


class FrameWriter:
    """Write whole frames, serializing concurrent writers with one lock."""

    def __init__(self, stream, boundary):
        _check_boundary(boundary)
        self.stream = stream
        self.boundary = boundary
        self.lock = threading.RLock()

    def write(self, kind, obj):
        frame = encode(self.boundary, kind, obj)
        with self.lock:
            offset = 0
            while offset < len(frame):
                count = self.stream.write(frame[offset:])
                if count is None:
                    offset = len(frame)
                elif count <= 0:
                    raise OSError("frame stream accepted no bytes")
                else:
                    offset += count
            self.stream.flush()
