# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Local HopCopy stand-in with one persisted attempt per request ID."""

import argparse
from datetime import UTC, datetime
import fcntl
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import pwd
import re
import shlex
import socket
import stat


class Rejected(Exception):
    def __init__(self, exit_code, code, message):
        super().__init__(message)
        self.exit_code = exit_code
        self.code = code


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Rejected(2, "usage", message)


def parse_args(argv):
    parser = Parser(prog="hopcopy")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("version", "copy", "resume", "receipt"):
        command = commands.add_parser(name)
        command.add_argument("--json", action="store_true", required=True)
        if name in ("resume", "receipt"):
            command.add_argument("attempt")
        if name == "receipt":
            command.add_argument("--files", action="store_true", required=True)
        if name == "copy":
            command.add_argument("source")
            command.add_argument("destination")
            command.add_argument("--run", required=True)
            command.add_argument("--project", required=True)
            command.add_argument("--request-id", required=True)
            command.add_argument("--files-from", type=Path)
            command.add_argument("--if-exists", choices=["same", "refuse"], default="refuse")
            command.add_argument("--read-only", action="store_true")
            command.add_argument("--yes-large", action="store_true")
    return parser.parse_args(argv)


def reply(result, exit_code=0, code=None, message=None, *, retry=False, fix=None):
    error = None if code is None else {"code": code, "message": message, "retry": retry, "fix": fix}
    print(json.dumps({"schema": 1, "ok": error is None, "result": result, "error": error}))
    return exit_code


def operand(value):
    # A labelled operand still addresses a local path in this stand-in.
    site, colon, path = value.partition(":")
    if not colon or not re.fullmatch(r"[\w-]+", site):
        site, path = "local", value
    path = Path(os.path.abspath(path))
    return {"site": site, "path": str(path)}


def selection(source, files_from):
    if files_from is None:
        return tree_paths(source)
    if not source.is_dir() or source.is_symlink():
        raise Rejected(2, "selection_invalid", "--files-from needs a source directory.")
    try:
        names = files_from.read_text().splitlines()
    except OSError as exc:
        raise Rejected(2, "selection_invalid", str(exc)) from exc
    entries = set()
    for name in filter(None, names):
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts:
            raise Rejected(2, "selection_invalid", f"Invalid selection: {name}")
        for parent in reversed(relative.parents):
            directory = source / parent
            if directory.is_symlink() or not directory.is_dir():
                raise Rejected(3, "selection_missing", f"Selection has no directory ancestor: {parent}")
            entries.add(parent)
        if not (source / relative).exists() and not (source / relative).is_symlink():
            raise Rejected(3, "selection_missing", f"Selection is missing: {name}")
        entries.add(relative)
    return sorted(entries)


def tree_paths(root, relative=Path(".")):
    yield relative
    path = root / relative
    if not path.is_symlink() and path.is_dir():
        for child in sorted(path.iterdir()):
            yield from tree_paths(root, relative / child.name)


def file_entry(root, relative):
    path = root / relative
    mode = path.lstat().st_mode
    entry = {"path": relative.as_posix()}
    if stat.S_ISLNK(mode):
        return dict(entry, type="symlink", target=os.readlink(path))
    mode_bits = stat.S_IMODE(mode)
    if stat.S_ISDIR(mode):
        return dict(entry, type="directory", mode=mode_bits)
    if not stat.S_ISREG(mode):
        raise Rejected(3, "unsupported_source", f"Unsupported entry: {path}")
    with path.open("rb") as stream:
        return dict(
            entry,
            type="file",
            mode=mode_bits,
            size=os.fstat(stream.fileno()).st_size,
            sha256=file_digest(stream, "sha256").hexdigest(),
        )


def make_read_only(root, paths):
    for relative in reversed(paths):
        path = root / relative
        if not path.is_symlink():
            path.chmod(stat.S_IMODE(path.stat().st_mode) & ~0o222)


def matches(source, destination, paths, read_only):
    if paths != list(tree_paths(destination)):
        return False
    for relative in paths:
        original = file_entry(source, relative)
        existing = file_entry(destination, relative)
        if read_only and "mode" in original:
            original["mode"] &= ~0o222
        if original != existing:
            return False
    return True


def receipt(result, files, read_only):
    account = os.environ.get("RRUN_HOPCOPY_ACCOUNT", pwd.getpwuid(os.getuid()).pw_name)
    host = os.environ.get("RRUN_HOPCOPY_HOST", socket.gethostname())
    document = json.dumps({"schema": 1, "entries": files}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return {
        "attempt": result["attempt"],
        "byte_count": sum(entry.get("size", 0) for entry in files),
        "destination": dict(result["destination"], account=account, host=host),
        "file_count": sum(entry["type"] == "file" for entry in files),
        "manifest_sha256": sha256((document + "\n").encode()).hexdigest(),
        "origin": {
            "actor": {"host": host, "kind": "script", "login": account, "model": None, "session": None, "tool": None},
            "workstation": host,
        },
        "read_only": read_only,
        "schema": 1,
        "source": dict(result["source"], account=account, host=host),
        "verified_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def save(path, record):
    temporary = path.with_suffix(".pending")
    temporary.write_text(json.dumps(record))
    temporary.replace(path)


def result_for(args):
    return {
        "attempt": None,
        "cleanup": "none",
        "destination": operand(args.destination),
        "next": None,
        "outcome": None,
        "phase": None,
        "receipt": None,
        "request_id": args.request_id,
        "route": "direct",
        "route_reason": "small_payload",
        "source": operand(args.source),
    }


def open_attempt(record_path, args):
    result = result_for(args)
    source = Path(result["source"]["path"])
    destination = Path(result["destination"]["path"])
    try:
        if not source.exists() and not source.is_symlink():
            raise Rejected(3, "unsupported_source", f"Source is missing: {source}")
        if not destination.parent.is_dir():
            raise Rejected(3, "destination_parent_missing", f"Destination needs a directory parent: {destination}")
        if not source.is_symlink() and destination.parent.resolve().is_relative_to(source.resolve()):
            raise Rejected(3, "destination_not_writable", "The destination is inside the source.")
        paths = sorted(selection(source, args.files_from))
        if not paths:
            result.update(outcome="nothing_selected", route=None, route_reason=None)
        elif destination.exists() or destination.is_symlink():
            if args.if_exists != "same" or not matches(source, destination, paths, args.read_only):
                raise Rejected(3, "destination_exists", f"Destination exists: {destination}")
            result["outcome"] = "already_present"
    except Rejected as exc:
        refusal = [exc.exit_code, exc.code, str(exc)]
        save(record_path, {"result": None, "refusal": refusal})
        return reply(None, *refusal)
    if paths:
        result.update(attempt=record_path.stem, phase="created", next=f"hopcopy resume {record_path.stem}")
    record = {"result": result, "paths": [p.as_posix() for p in paths], "read_only": args.read_only}
    save(record_path, record)
    if result["outcome"] == "nothing_selected":
        return reply(result)
    return finish(record_path, record, initial=True)


def copy_entries(source, staged, paths, remaining):
    for relative in paths:
        original, target = source / relative, staged / relative
        mode = original.lstat().st_mode
        if stat.S_ISLNK(mode):
            if not target.is_symlink():
                target.symlink_to(os.readlink(original))
        elif stat.S_ISDIR(mode):
            target.mkdir(exist_ok=True)
        elif stat.S_ISREG(mode):
            with original.open("rb") as src, target.open("ab") as dst:
                src.seek(dst.tell())
                while block := src.read(65536 if remaining is None else min(65536, remaining)):
                    dst.write(block)
                    if remaining is not None:
                        remaining -= len(block)
                if remaining == 0:
                    return False
        else:
            raise Rejected(3, "unsupported_source", f"Unsupported entry: {original}")
    for relative in reversed(paths):
        original, target = source / relative, staged / relative
        if not target.is_symlink() and not (relative == Path(".") and target.is_dir()):
            target.chmod(stat.S_IMODE(original.stat().st_mode))
    return True


def finish(record_path, record, *, initial=False):
    result = record["result"]
    source = Path(result["source"]["path"])
    destination = Path(result["destination"]["path"])
    paths = list(map(Path, record["paths"]))
    read_only = record["read_only"]
    resume = f"hopcopy resume {shlex.quote(result['attempt'])}"
    stop_after = os.environ.get("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES") if initial else None
    remaining = int(stop_after) if stop_after is not None else None
    try:
        if result["outcome"] != "already_present":
            stage = destination.parent / f".hopcopy-{result['attempt']}"
            stage.mkdir(mode=0o700, exist_ok=True)
            staged = stage / "payload"
            if not copy_entries(source, staged, paths, remaining):
                return reply(result, 130, "interrupted", "interrupted by SIGINT", retry=True)
            if destination.exists() or destination.is_symlink():
                raise Rejected(3, "destination_exists", f"Destination exists: {destination}")
            staged.rename(destination)
            if destination.is_dir() and not destination.is_symlink():
                destination.chmod(stat.S_IMODE(source.stat().st_mode))
            if read_only:
                make_read_only(destination, paths)
            stage.rmdir()
            result.update(outcome="published", phase="cleaned", cleanup="done")
        files = [file_entry(destination, path) for path in tree_paths(destination)]
        result["next"] = None
        result["receipt"] = receipt(result, files, read_only)
        record["files"] = files
        save(record_path, record)
    except Rejected as exc:
        return reply(result, exc.exit_code, exc.code, str(exc))
    except OSError as exc:
        return reply(result, 5, "publication_uncertain", str(exc), fix=resume)
    exit_override = os.environ.get("RRUN_HOPCOPY_POST_PUBLISH_EXIT") if initial else None
    if exit_override == "5":
        return reply(
            dict(result, outcome=None, phase="verified", cleanup="none", receipt=None, next=resume),
            5,
            "publication_uncertain",
            "publication uncertain",
            fix=resume,
        )
    if exit_override == "6":
        cleanup = f"hopcopy cleanup {shlex.quote(result['attempt'])}"
        return reply(
            dict(result, phase="published", cleanup="pending", next=cleanup),
            6,
            "cleanup_pending",
            "cleanup pending",
            fix=cleanup,
        )
    return reply(result)


def run_command(state, args):
    if args.command == "copy":
        attempt = sha256(args.request_id.encode()).hexdigest()
    else:
        attempt = args.attempt
        if not re.fullmatch("[0-9a-f]{64}", attempt):
            return reply(None, 2, "attempt_not_found", f"Unknown attempt: {attempt}")
    path = state / f"{attempt}.json"
    if not path.exists():
        if args.command == "copy":
            return open_attempt(path, args)
        missing = {"receipt": None, "files": None} if args.command == "receipt" else None
        return reply(missing, 2, "attempt_not_found", f"Unknown attempt: {attempt}")
    record = json.loads(path.read_text())
    result = record["result"]
    if args.command == "receipt":
        files = record.get("files")
        if files is None:
            return reply({"receipt": None, "files": None}, 6, "attempt_open", "Attempt is still open.", retry=True)
        if os.environ.get("RRUN_HOPCOPY_TAMPER_RECEIPT") == "1":
            file = next((entry for entry in files if entry["type"] == "file"), None)
            if file is None:
                files[0]["path"] = "tampered"
            else:
                file["sha256"] = "0" * 64
        return reply({"receipt": result["receipt"], "files": files})
    if "refusal" in record:
        return reply(result, *record["refusal"])
    if result["receipt"] is not None or result["outcome"] == "nothing_selected":
        return reply(result)
    if args.command == "resume":
        return finish(path, record)
    return reply(result, 6, "attempt_open", "Attempt is still open.", fix=f"hopcopy resume {attempt}")


def local_copy(argv):
    try:
        args = parse_args(argv)
        if args.command == "version":
            return reply({"contract_version": 1, "conventions_version": 1, "package_version": "0.1.0.dev0"})
        state_dir = os.environ.get("RRUN_HOPCOPY_STATE_DIR")
        if not state_dir:
            raise Rejected(2, "usage", "Set RRUN_HOPCOPY_STATE_DIR for local copy mode.")
        state = Path(state_dir)
        if not re.fullmatch(r"[0-9]+", os.environ.get("RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES", "0")):
            raise Rejected(2, "usage", "RRUN_HOPCOPY_INTERRUPT_AFTER_BYTES needs a non-negative byte count.")
        state.mkdir(parents=True, exist_ok=True)
        with (state / "lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            return run_command(state, args)
    except Rejected as exc:
        return reply(None, exc.exit_code, exc.code, str(exc))
    except OSError as exc:
        return reply(None, 9, "internal", str(exc))
