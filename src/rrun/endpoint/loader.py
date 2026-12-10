# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
# ruff: noqa: E402, UP032, UP036

import sys

if sys.version_info < (3, 8):
    sys.stderr.write("python 3.8 or newer is required, found {}.{}\n".format(sys.version_info[0], sys.version_info[1]))
    raise SystemExit(90)

sys.dont_write_bytecode = True

import importlib.abc
import importlib.util
import json
import os
import re
import traceback

MAX_FRAME = 64 * 1024 * 1024
MAX_NOISE = 1024 * 1024
PROTOCOL_VERSION = 1


class ProtocolError(Exception):
    pass


def fail(message):
    sys.stderr.write("protocol error: {}\n".format(message))
    raise SystemExit(91)


def read_exact(stream, size):
    parts = []
    remaining = size
    while remaining:
        part = stream.read(remaining)
        if not part:
            raise ProtocolError("cut frame")
        parts.append(part)
        remaining -= len(part)
    return b"".join(parts)


def read_frame(stream, boundary):
    prefix = boundary + " "
    header_re = re.compile(r"^{} ([a-z][a-z_]*) (0|[1-9][0-9]*)\n$".format(re.escape(boundary)))
    noise = 0
    while True:
        line = stream.readline()
        if line == b"":
            raise ProtocolError("missing code frame")
        if not line.startswith(prefix.encode("ascii")):
            noise += len(line)
            if noise > MAX_NOISE:
                raise ProtocolError("too much noise before a frame")
            continue
        try:
            header = line.decode("ascii")
        except UnicodeDecodeError as exc:
            raise ProtocolError("non-ASCII frame header") from exc
        match = header_re.fullmatch(header)
        if match is None:
            raise ProtocolError("malformed frame header")
        if match.group(1) != "code":
            raise ProtocolError("first frame must be code")
        if len(match.group(2)) > len(str(MAX_FRAME)):
            raise ProtocolError("frame body exceeds MAX_FRAME")
        length = int(match.group(2))
        if length > MAX_FRAME:
            raise ProtocolError("frame body exceeds MAX_FRAME")
        body = read_exact(stream, length)
        end_line = read_exact(stream, len(boundary) + 6)
        if end_line != ("\n{} end\n".format(boundary)).encode("ascii"):
            raise ProtocolError("malformed frame end line")
        try:
            code = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            raise ProtocolError("code frame is not UTF-8 JSON") from exc
        if not isinstance(code, dict):
            raise ProtocolError("code frame body must be an object")
        return code


def valid_module_name(name):
    return isinstance(name, str) and name and all(part.isidentifier() for part in name.split("."))


def install_modules(package, modules):
    sources = {}
    package_names = set()
    parts = package.split(".")
    for index in range(1, len(parts) + 1):
        package_names.add(".".join(parts[:index]))
    for name, source in modules.items():
        if not valid_module_name(name) or not isinstance(source, str):
            raise ProtocolError("invalid module name or source")
        if name == package or name.startswith(package + "."):
            full_name = name
        else:
            full_name = package + "." + name
        sources[full_name] = source
        parent = full_name.rpartition(".")[0]
        while parent and parent != package:
            package_names.add(parent)
            parent = parent.rpartition(".")[0]
        package_names.add(package)

    class SourceLoader(importlib.abc.Loader):
        def __init__(self, fullname):
            self.fullname = fullname

        def create_module(self, spec):
            return None

        def exec_module(self, module):
            if self.fullname in package_names and self.fullname not in sources:
                module.__path__ = []
                module.__package__ = self.fullname
                return
            source = sources[self.fullname]
            module.__file__ = "<memory:{}>".format(self.fullname)
            exec(compile(source, module.__file__, "exec"), module.__dict__)

        def is_package(self, fullname):
            return fullname in package_names and fullname not in sources

    class SourceFinder(importlib.abc.MetaPathFinder):
        def find_spec(self, fullname, path=None, target=None):
            if fullname in sources or (fullname in package_names and fullname not in sources):
                loader = SourceLoader(fullname)
                return importlib.util.spec_from_loader(fullname, loader, is_package=loader.is_package(fullname))
            return None

    sys.meta_path.insert(0, SourceFinder())


def main():
    current = os.path.realpath(os.getcwd())
    sys.path[:] = [
        entry
        for entry in sys.path
        if entry not in ("", os.getcwd()) and (not entry or os.path.realpath(entry) != current)
    ]
    stream = sys.stdin.buffer
    try:
        boundary_line = stream.readline(34)
        if len(boundary_line) != 33 or not boundary_line.endswith(b"\n"):
            raise ProtocolError("invalid session boundary")
        boundary_bytes = boundary_line[:-1]
        if re.fullmatch(rb"[0-9a-f]{32}", boundary_bytes) is None:
            raise ProtocolError("invalid session boundary")
        boundary = boundary_bytes.decode("ascii")
        code = read_frame(stream, boundary)
        if type(code.get("protocol")) is not int or code.get("protocol") != PROTOCOL_VERSION:
            raise ProtocolError("unsupported protocol")
        package = code.get("package")
        modules = code.get("modules")
        entry = code.get("entry")
        ops = code.get("ops")
        if not valid_module_name(package) or not isinstance(modules, dict):
            raise ProtocolError("invalid code package or modules")
        if (
            not valid_module_name(entry)
            or not isinstance(ops, list)
            or any(not valid_module_name(item) for item in ops)
        ):
            raise ProtocolError("invalid entry or operation module list")
        install_modules(package, modules)
    except (ProtocolError, OSError, ValueError, RecursionError) as exc:
        fail(str(exc))

    full_entry = entry if entry == package or entry.startswith(package + ".") else package + "." + entry
    try:
        module = importlib.import_module(full_entry)
        serve = module.serve
        result = serve(boundary, code)
    except SystemExit:
        raise
    except BaseException:
        traceback.print_exc(file=sys.stderr)
        return 91
    return result


import importlib

if __name__ == "__main__":
    raise SystemExit(main())
