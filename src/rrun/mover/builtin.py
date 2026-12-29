# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Verified snapshot and retrieval copies using the built-in mover."""

import errno
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess
import tempfile
import threading

from rrun.codes import LedgerError
from rrun.common.checkpoints import checkpoint
from rrun.common.config import effective_alias
from rrun.common.output import ToolError
from rrun.common.sites import claim_arguments
from rrun.common.transport import SSHTransport
from rrun.endpoint import manifest, stage
from rrun.mover.base import select_mover
from rrun.model.manifest import compare, subset


ERROR_CLASSES = {
    "root_claimed": "refused",
    "snapshot_damaged": "refused",
    "snapshot_mismatch": "refused",
    "staging_invalid": "refused",
    "archive_invalid": "refused",
}


def _request(session, operation, args):
    try:
        return session.request(operation, args)
    except ToolError as exc:
        if exc.code in ERROR_CLASSES:
            raise LedgerError(exc.code, exc.message) from exc
        raise


def _stream_snapshot(session, args, source):
    channel = session.open_channel()
    result = {}

    def receive():
        try:
            result["reply"] = _request(session, "stage_receive", {**args, "channel_token": channel.token})
        except BaseException as exc:
            result["error"] = exc

    worker = threading.Thread(target=receive, daemon=True)
    worker.start()
    send_error = None
    try:
        stage.pack_stream(channel, str(source), args["manifest"])
    except BaseException as exc:
        send_error = exc
    finally:
        channel.close_write()
        worker.join()
        channel.close()
    if "error" in result:
        raise result["error"]
    if isinstance(send_error, stage.OpError):
        raise LedgerError(send_error.code, send_error.message) from send_error
    if send_error is not None:
        raise send_error


def _rsync_options(session):
    transport = session.transport
    control_path = None if session._ssh_directory is None else os.path.join(session._ssh_directory.name, "cm")
    ssh = transport._argv(control_path=control_path, attached=True)
    remote_shell = shlex.join(ssh[:-2])
    env = os.environ.copy()
    if transport.env is not None:
        env.update(transport.env)
    return remote_shell, env


def _rsync(session, source, destination):
    remote_shell, env = _rsync_options(session)
    remote = session.transport.alias + ":" + destination.rstrip("/") + "/"
    try:
        subprocess.run(
            [
                "rsync",
                "-a",
                "--checksum",
                "--partial",
                "--delete",
                "--chmod=Du+rwx,Dgo-rwx,Fgo-rwx,Fu+rw",
                "--protect-args",
                "-e",
                remote_shell,
                os.fspath(source).rstrip("/") + "/",
                remote,
            ],
            check=True,
            env=env,
        )
    except subprocess.CalledProcessError as exc:
        raise LedgerError("copy_failed", "rsync snapshot copy failed with status {}".format(exc.returncode)) from exc


def _rsync_retrieve(session, source, destination, entries):
    remote_shell, env = _rsync_options(session)
    remote = session.transport.alias + ":" + source.rstrip("/") + "/"
    names = b"".join(entry["path"].encode("utf-8") + b"\0" for entry in entries)
    try:
        subprocess.run(
            [
                "rsync",
                "-a",
                "--checksum",
                "--safe-links",
                "--chmod=Du+rwx,Dgo-rwx,Fgo-rwx,Fu+rw",
                "--from0",
                "--files-from=-",
                "--protect-args",
                "-e",
                remote_shell,
                remote,
                str(destination) + "/",
            ],
            input=names,
            check=True,
            env=env,
        )
    except subprocess.CalledProcessError as exc:
        raise LedgerError("copy_failed", "rsync retrieval failed with status {}".format(exc.returncode)) from exc


def _use_rsync(session):
    if not isinstance(session.transport, SSHTransport):
        return False
    env = os.environ.copy()
    if session.transport.env is not None:
        env.update(session.transport.env)
    executable = shutil.which("rsync", path=env.get("PATH"))
    if executable is None:
        return False
    env["LC_ALL"] = "C"
    try:
        result = subprocess.run(
            [executable, "--version"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            timeout=5,
            check=False,
            env=env,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    output = result.stdout
    if result.returncode != 0 or "openrsync" in output.lower():
        return False
    version = re.search(r"\brsync\s+(?:version\s+)?([0-9]+)\.([0-9]+)\.([0-9]+)\b", output, re.IGNORECASE)
    return (
        version is not None
        and tuple(int(part) for part in version.groups()) >= (3, 0, 0)
        and _request(session, "stage_capabilities", {})["rsync"]
    )


def place_snapshot(snapshot, *, site, config, session, root, store_id, project, token, size_checked=False):
    """Place a SnapshotTree using the frozen root and persistent staging token."""
    if not size_checked and select_mover(snapshot.byte_total, site, config) == "transfer":
        raise LedgerError("transfer_unavailable", "the configured transfer command mover is not yet available")
    args = {
        "root": root,
        "store_id": store_id,
        "project": project,
        "snapshot": snapshot.directory_name,
        "token": token,
        "manifest": snapshot.manifest,
        **claim_arguments(site),
    }
    prepared = _request(session, "stage_prepare", args)
    if prepared["status"] == "reused":
        return prepared
    if effective_alias(site, config).value == "local":
        destination = prepared["path"]
        if manifest.build_manifest(destination) != manifest.normalize_manifest(snapshot.manifest):
            reset = _request(session, "stage_reset", args)
            if reset["status"] == "reused":
                return reset
            shutil.copytree(snapshot.root, reset["path"], symlinks=True, dirs_exist_ok=True)
            os.chmod(reset["path"], 0o700)
    else:
        if _use_rsync(session):
            if not _request(session, "stage_copy_state", args)["verified"]:
                _rsync(session, snapshot.root, prepared["path"])
        else:
            try:
                _stream_snapshot(session, args, snapshot.root)
            except Exception:
                current = _request(session, "stage_prepare", args)
                if current["status"] == "reused":
                    return current
                raise
    return _request(session, "stage_publish", args)


def _copy_selected(source, target, entries):
    for entry in entries:
        name = entry["path"]
        stage._parents_safe(source, name)
        src = os.path.join(source, *name.split("/"))
        dst = os.path.join(target, *name.split("/"))
        info = os.lstat(src)
        if entry["type"] == "dir" and stat.S_ISDIR(info.st_mode):
            os.mkdir(dst, 0o700)
        elif entry["type"] == "symlink" and stat.S_ISLNK(info.st_mode):
            link = os.readlink(src)
            if os.path.isabs(link) or not stage._inside(source, os.path.join(os.path.dirname(src), link)):
                raise LedgerError("archive_invalid", "source symlink escapes run: {}".format(name))
            os.symlink(link, dst)
        elif entry["type"] == "file" and stat.S_ISREG(info.st_mode):
            descriptor = os.open(src, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            with os.fdopen(descriptor, "rb") as inp, open(dst, "xb") as out:
                if not stat.S_ISREG(os.fstat(inp.fileno()).st_mode):
                    raise LedgerError("retrieval_mismatch", "source entry changed during copy: {}".format(name))
                shutil.copyfileobj(inp, out)
            os.chmod(dst, 0o755 if info.st_mode & 0o100 else 0o644)
        else:
            raise LedgerError("retrieval_mismatch", "source entry changed: {}".format(name))


def _stream_retrieve(session, root, entries, destination):
    channel = session.open_channel()
    result = {}

    def send():
        try:
            result["reply"] = _request(
                session, "retrieval_send", {"root": root, "manifest": entries, "channel_token": channel.token}
            )
        except BaseException as exc:
            result["error"] = exc

    worker = threading.Thread(target=send, daemon=True)
    worker.start()
    try:
        stage.unpack_stream(channel, str(destination))
    except BaseException as exc:
        channel.close()
        worker.join()
        if isinstance(exc, stage.OpError):
            raise LedgerError(exc.code, exc.message) from exc
        raise
    else:
        channel.close_write()
        worker.join()
        channel.close()
    if "error" in result:
        raise result["error"]


def retrieve(*, site, config, session, run_directory, sealed_manifest, destination, selected=None, size_checked=False):
    """Retrieve a seal or selected paths into a verified, never-replaced destination."""
    entries = manifest.normalize_manifest(sealed_manifest)
    if any(entry["path"].split("/", 1)[0] not in ("output", "logs") for entry in entries):
        raise ValueError("sealed manifest contains paths outside output or logs")
    if selected is not None:
        entries = subset(entries, selected)
    if not size_checked:
        size = sum(entry["size"] for entry in entries if entry["type"] == "file")
        if select_mover(size, site, config) == "transfer":
            raise LedgerError("transfer_unavailable", "the configured transfer command mover is not yet available")
    dest = Path(destination).absolute()
    if os.path.lexists(dest):
        try:
            same = manifest.build_manifest(dest) == entries
        except manifest.EndpointManifestError:
            same = False
        if same:
            return {"status": "reused", "path": str(dest)}
        raise LedgerError("destination_exists", "retrieval destination already exists and differs: {}".format(dest))
    dest.parent.mkdir(parents=True, exist_ok=True)
    temp = Path(tempfile.mkdtemp(prefix=".rrun-fetch-", dir=dest.parent))
    try:
        if effective_alias(site, config).value == "local":
            _copy_selected(run_directory, str(temp), entries)
        elif _use_rsync(session):
            _rsync_retrieve(session, run_directory, temp, entries)
        else:
            _stream_retrieve(session, run_directory, entries, temp)
        checkpoint("fetch.copied")
        actual = manifest.build_manifest(temp)
        if actual != entries:
            missing, extra, mismatched = compare(entries, actual)
            limit = 1000
            raise LedgerError(
                "retrieval_mismatch",
                "retrieved files do not match the sealed manifest",
                missing=missing[:limit],
                extra=extra[:limit],
                mismatched=mismatched[:limit],
                omitted={
                    name: max(0, len(paths) - limit)
                    for name, paths in (("missing", missing), ("extra", extra), ("mismatched", mismatched))
                },
            )
        try:
            stage._rename_no_replace(str(temp), str(dest))
        except OSError as exc:
            if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                raise
            try:
                same = manifest.build_manifest(dest) == entries
            except manifest.EndpointManifestError:
                same = False
            if not same:
                raise LedgerError(
                    "destination_exists", "retrieval destination already exists and differs: {}".format(dest)
                ) from exc
            return {"status": "reused", "path": str(dest)}
        checkpoint("fetch.renamed")
        return {"status": "retrieved", "path": str(dest)}
    finally:
        if temp.exists():
            stage._remove_tree(str(temp))
