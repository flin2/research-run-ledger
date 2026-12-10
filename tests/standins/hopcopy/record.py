#!/usr/bin/env python3
# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Record HopCopy envelopes against isolated, local test directories.

Run at the gate with the real HopCopy test launcher and disposable directories.
The script prepares XDG config and state for a workstation and a local stand-in site.
"""

import argparse
import fcntl
import json
import os
from pathlib import Path
import pwd
import shlex
import shutil
import signal
import subprocess
import sys
import time
from uuid import uuid4

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures/hopcopy"
SITE = "compute"
COPY_OPTIONS = ["--run", "fixture-run", "--project", "fixture-project", "--request-id"]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hopcopy", type=Path, required=True, help="Path to the real HopCopy executable")
    parser.add_argument("--state-dir", type=Path, required=True, help="Disposable XDG state home")
    parser.add_argument("--config-dir", type=Path, required=True, help="Disposable XDG configuration home")
    parser.add_argument("--source-dir", type=Path, required=True)
    parser.add_argument("--destination-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--compare", action="store_true", help="Compare the recorded cases with the checked-in fixtures"
    )
    return parser.parse_args(argv)


def _normalized_argv(argv):
    argv = list(argv)
    if argv[0] == "copy":
        argv[1:3] = ["{src}", "{dst}"]
        for flag in ("--request-id", "--project", "--run", "--files-from"):
            if flag in argv:
                argv[argv.index(flag) + 1] = f"{{{flag[2:]}}}"
    elif argv[0] in {"resume", "receipt"}:
        argv[1] = "{attempt}"
    return argv


def _normalize_fields(node):
    # Entry paths, modes, counts and content hashes describe the test payload and stay comparable.
    for field in ("attempt", "request_id", "verified_at", "package_version", "manifest_sha256", "workstation"):
        if isinstance(node.get(field), str):
            node[field] = "{" + field + "}"
    if {"path", "site"} <= node.keys():
        for field in ("path", "site", "account", "host"):
            if isinstance(node.get(field), str):
                node[field] = "{" + field + "}"
    if {"kind", "login", "host", "session"} <= node.keys():
        for field in ("login", "host", "session", "model", "tool"):
            if isinstance(node.get(field), str):
                node[field] = "{" + field + "}"
    return node


def _normalized_output(case, include_progress):
    lines = [json.loads(line) for line in case["stdout_lines"]]
    envelope = lines[-1]
    error = envelope["error"]
    if error:
        result = envelope["result"] or {}
        replacements = {result.get("attempt"): "{attempt}", result.get("request_id"): "{request_id}"}
        for side in ("source", "destination"):
            endpoint = result.get(side) or {}
            if endpoint.get("path"):
                replacements[endpoint["path"]] = "{" + side + "}"
        sites = {endpoint["site"] for side in ("source", "destination") if (endpoint := result.get(side))}
        replacements.update({site: "{site}" for site in sites})
        argv = case["argv"]
        if argv[0] == "copy":
            replacements.update(zip(argv[1:3], ("{src}", "{dst}")))
            for flag in ("--run", "--project", "--request-id", "--files-from"):
                if flag in argv:
                    replacements[argv[argv.index(flag) + 1]] = "{" + flag[2:] + "}"
        if isinstance(error["message"], str):
            error["message"] = "{message}"
        if isinstance(error["fix"], str):
            tokens = shlex.split(error["fix"])
            error["fix"] = [replacements.get(token, token) for token in tokens]
    if (result := envelope["result"]) and result.get("attempt") and isinstance(result.get("next"), str):
        result["next"] = result["next"].replace(result["attempt"], "{attempt}")
    envelope = json.loads(json.dumps(envelope), object_hook=_normalize_fields)
    result = envelope["result"]
    if result and isinstance(result.get("files"), list):
        result["files"].sort(key=lambda entry: entry["path"])
    progress = set()
    if include_progress:
        for event in lines[:-1]:
            if isinstance(event.get("time"), str):
                event["time"] = "{time}"
            if type(event.get("bytes_done")) is int:
                event["bytes_done"] = "{bytes_done}"
            progress.add(json.dumps(_normalize_fields(event), sort_keys=True))
    return envelope, progress


def compare_fixtures(expected, recorded):
    """Return differences after normalizing per-run identities, locations and progress samples."""
    expected_lines = expected["stdout_lines"]
    stream = len(expected_lines) > 1
    want, expected_progress = _normalized_output(expected, stream)
    got, recorded_progress = _normalized_output(recorded, stream)
    fields = (
        ("argv", _normalized_argv(expected["argv"]), _normalized_argv(recorded["argv"])),
        ("exit", expected["exit"], recorded["exit"]),
        ("envelope", want, got),
        ("progress", sorted(expected_progress), sorted(recorded_progress)),
    )
    return [
        f"{name}: expected {original!r}, got {actual!r}"
        for name, original, actual in fields
        if json.dumps(original, sort_keys=True) != json.dumps(actual, sort_keys=True)
    ]


def _write_config(home, work, account, *, confirm_above_bytes=20 * 1024**3):
    config = home / "hopcopy"
    sites = config / "sites"
    sites.mkdir(parents=True)
    (config / "config.toml").write_text(
        f'confirm_above_bytes = {confirm_above_bytes}\n\n[alias]\nworkstation = "local"\n'
    )
    parents = json.dumps([str(path) for path in work])
    (sites / f"{SITE}.toml").write_text(
        f'schema = 1\n\n[site]\nkey = "{SITE}"\nuser = {json.dumps(account)}\nhostnames = ["*"]\n'
        f'\n[ssh]\nalias = "standin.invalid"\npython = {json.dumps(sys.executable)}\n'
        f'\n[work]\nparents = {parents}\n\n[route]\ndirect = "allowed"\n'
    )
    (sites / "workstation.toml").write_text(
        f'schema = 1\n\n[site]\nkey = "workstation"\nuser = {json.dumps(pwd.getpwuid(os.getuid()).pw_name)}\n'
        f'hostnames = ["*"]\n\n[ssh]\nalias = "local"\npython = {json.dumps(sys.executable)}\n'
        f"\n[work]\nparents = {parents}\n"
    )


def _relay_credential_timeout(home, source):
    relay, backing = source / "rclone.conf", source / "relay"
    backing.mkdir()
    relay.write_text("[standin]\ntype = local\n")
    relay.chmod(0o600)
    credential = source / "slow-credential"
    credential.write_text("#!/bin/sh\nexec sleep 5\n")
    credential.chmod(0o700)
    facts = (
        f"\n[relay]\nrclone = {json.dumps(shutil.which('rclone'))}\nconfig = {json.dumps(str(relay))}\n"
        f'remote = "standin"\nroot = {json.dumps(os.path.relpath(backing, "/"))}\n'
    )
    for site in ("workstation", SITE):
        file = home / "hopcopy/sites" / f"{site}.toml"
        text = file.read_text().replace('\n[route]\ndirect = "allowed"\n', "")
        text += '\n[route]\ndirect = "never"\nfallback = "never"\n' + facts
        if site == SITE:
            text += f"\n[relay.credential]\ncommand = {json.dumps([str(credential)])}\ntimeout_seconds = 1\n"
        file.write_text(text)


def _endpoint_faults(source):
    cleanup = source / "workdir.py"
    cleanup.write_text(
        """
original_remove = _remove_entry
def _remove_entry(parent_fd, name):
    if name == "manifest.json":
        raise OSError(errno.EIO, "injected removal failure")
    return original_remove(parent_fd, name)
"""
    )
    publication = source / "publish.py"
    publication.write_text(
        """
original_link = os.link
original_rename = workdir.rename_noreplace
def fail_publish(operation):
    def run(source, destination, *args, **kwargs):
        if os.path.basename(destination) == "uncertain":
            raise OSError(errno.EIO, "injected publication failure")
        return operation(source, destination, *args, **kwargs)
    return run
os.link = fail_publish(original_link)
workdir.rename_noreplace = fail_publish(original_rename)
"""
    )
    return cleanup, publication


def record(args):
    session = uuid4().hex
    source = args.source_dir.resolve() / session
    destination = args.destination_dir.resolve() / session
    config = args.config_dir.resolve() / session
    state = args.state_dir.resolve() / session
    for directory in (source, destination, state):
        directory.mkdir(parents=True)
    send_work, receive_work = source / "work", destination / "work"
    send_work.mkdir()
    receive_work.mkdir()
    account = pwd.getpwuid(os.getuid()).pw_name
    work = [send_work, receive_work]
    _write_config(config / "normal", work, account)
    _write_config(config / "confirm", work, account, confirm_above_bytes=1)
    _write_config(config / "no-work", [], account)
    _write_config(config / "wrong-account", work, account + "-fixture")
    _write_config(config / "credential", work, account)
    _relay_credential_timeout(config / "credential", source)
    cleanup, publication = _endpoint_faults(source)
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    transports = config / "transports.json"

    def transport(python):
        transports.write_text(
            json.dumps(
                {
                    SITE: {"kind": "local-process", "python": python},
                    "workstation": {"kind": "local-process", "python": sys.executable},
                }
            )
        )

    transport(sys.executable)
    env = dict(os.environ, XDG_STATE_HOME=str(state), HOPCOPY_TEST_TRANSPORTS=str(transports))
    env.pop("HOPCOPY_TEST", None)
    env.pop("RRUN_GATE_KILL_HOPCOPY", None)
    env.pop("RRUN_GATE_ENDPOINT_FAULT", None)
    env.pop("HOPCOPY_ACTOR", None)
    command = str(args.hopcopy.resolve())
    recorded = {}

    def capture(name, argv, profile="normal", interrupt=False, fault=None):
        environment = dict(env, XDG_CONFIG_HOME=str(config / profile))
        if fault is not None:
            environment["RRUN_GATE_ENDPOINT_FAULT"] = str(fault)
        program = [command, *argv]
        if interrupt:
            marker = source / "sender-sleeping"
            environment["HOPCOPY_TEST"] = f"sender_sleep=10,sender_sleep_marker={marker}"
            with subprocess.Popen(
                program, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            ) as process:
                try:
                    deadline = time.monotonic() + 10
                    while not marker.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(0.01)
                    if not marker.exists():
                        raise RuntimeError("HopCopy did not reach its sender sleep")
                    process.send_signal(signal.SIGINT)
                    stdout, stderr = process.communicate(timeout=20)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                return save_case(name, argv, process.returncode, stdout, stderr)
        process = subprocess.run(
            program,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        return save_case(name, argv, process.returncode, process.stdout, process.stderr)

    def save_case(name, argv, status, stdout, stderr):
        lines = stdout.splitlines()
        if not lines:
            raise RuntimeError(f"{name} exited {status} with no envelope: {stderr}")
        envelope = json.loads(lines[-1])
        if "ok" not in envelope:
            raise RuntimeError(f"{name} did not end with an envelope: {lines[-1]}")
        case = {"argv": argv, "stdout_lines": lines, "exit": status}
        recorded[name] = case
        (output / f"{name}.json").write_text(json.dumps(case, indent=2) + "\n")
        return envelope["result"]

    def copy(name, src, dst, *options, profile="normal", interrupt=False, fault=None):
        argv = ["copy", f"{SITE}:{src}", str(dst), *COPY_OPTIONS, f"{session}-{name}", "--json", *options]
        return capture(name, argv, profile, interrupt, fault)

    def attempt(result, case):
        if not result or not result["attempt"]:
            raise RuntimeError(f"{case} returned no attempt. See its recording in {output}")
        return result["attempt"]

    src = source / "payload"
    src.write_bytes(b"abc")
    single = destination / "payload"
    capture("version", ["version", "--json"])
    first = copy("copy_done", src, single)
    capture("resume_already_published", ["resume", attempt(first, "copy_done"), "--json"])
    copy("copy_already_present", src, single, "--if-exists", "same")
    copy("copy_confirmation_needed", src, destination / "confirm", profile="confirm")
    copy("copy_no_work_place", src, destination / "no-work", profile="no-work")
    copy("copy_identity_mismatch", src, destination / "wrong-account", profile="wrong-account")
    copy("copy_progress", src, destination / "progress")
    copy("copy_credential_timeout", src, destination / "timed-out", profile="credential")
    copy("copy_cleanup_pending", src, destination / "cleanup", fault=cleanup)
    copy("copy_publication_uncertain", src, destination / "uncertain", fault=publication)
    transport(shutil.which("false"))
    copy("copy_unreachable", src, destination / "retry")
    transport(sys.executable)
    stopped = copy("copy_interrupted", src, destination / "interrupted", interrupt=True)
    interrupted_attempt = attempt(stopped, "copy_interrupted")
    lock = state / "hopcopy" / "attempts" / interrupted_attempt / "lock"
    with lock.open("r+") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        capture("resume_busy", ["resume", interrupted_attempt, "--json"])
    capture("resume_continued", ["resume", interrupted_attempt, "--json"])
    tree = source / "tree"
    (tree / "bin").mkdir(parents=True)
    (tree / "empty").mkdir()
    (tree / "link").symlink_to("bin/run")
    (tree / "bin/run").write_bytes(b"abc")
    for path in (tree, tree / "bin", tree / "bin/run", tree / "empty"):
        path.chmod(0o755)
    selection = source / "paths.txt"
    selection.write_text("bin/run\n")
    receipt_cases = (("receipt_files", ["--read-only"]), ("receipt_subset", ["--files-from", str(selection)]))
    for name, options in receipt_cases:
        result = copy(f"{name}_copy", tree, destination / name, *options)
        capture(name, ["receipt", attempt(result, name), "--files", "--json"])
    return recorded


def main(argv=None):
    args = parse_args(argv)
    recorded = record(args)
    mismatched = False
    if args.compare:
        for fixture in sorted(FIXTURES.glob("*.json")):
            name = fixture.stem
            if name == "caller_contract":
                continue
            if name not in recorded:
                print(f"{name}: no real recording", file=sys.stderr)
                mismatched = True
                continue
            expected = json.loads(fixture.read_text())
            for difference in compare_fixtures(expected, recorded[name]):
                print(f"{name}: {difference}", file=sys.stderr)
                mismatched = True
    return int(mismatched)


if __name__ == "__main__":
    sys.exit(main())
