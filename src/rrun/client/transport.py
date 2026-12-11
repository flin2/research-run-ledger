# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store transports that return a complete protocol reply or report no reply."""

from contextlib import nullcontext
import json
import re
import shlex
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING, Any, Sequence

from rrun.codes import LedgerError
from rrun.common.config import effective_alias
from rrun.common.output import ENVELOPE_SCHEMA, EXIT_CODES, ToolError
from rrun.store import StoreConfig
from rrun.store.protocol import OPERATION_BY_NAME, reply_error


if TYPE_CHECKING:
    from rrun.store.handover import Handover


class Unreachable(Exception):
    """A request did not produce a complete reply that can be trusted."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


def _validate_reply(reply: object, request: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(reply, dict):
        raise Unreachable("store reply is not a JSON object")
    if reply.get("request_id") != request.get("request_id"):
        raise Unreachable(
            "store reply is for request {!r}, not {!r}".format(reply.get("request_id"), request.get("request_id"))
        )
    if type(reply.get("ok")) is not bool:
        raise Unreachable("store reply has no boolean ok field")
    return reply


class InProcessTransport:
    """Open the local store and serve each request in this process."""

    def __init__(
        self,
        store_path: str | Path,
        config: StoreConfig | None = None,
        *,
        expected_store_id: str | None = None,
        existing_only: bool = False,
        handover: "Handover | None" = None,
    ) -> None:
        self.store_path = Path(store_path)
        self.config = config
        self.expected_store_id = expected_store_id
        self.existing_only = existing_only
        self.handover = handover

    def send(self, request: dict[str, Any]) -> dict[str, Any]:
        try:
            from rrun.store.serve import dispatch_store_request

            operation_name = request.get("op")
            operation = OPERATION_BY_NAME.get(operation_name) if isinstance(operation_name, str) else None
            writing = self.handover is not None and operation is not None and operation.kind in {"write", "lease"}
            lock = self.handover.locked() if writing else nullcontext()
            with lock:
                if self.handover is not None:
                    from rrun.store.handover import check_conflict

                    check_conflict(self.store_path)
                in_replay = False

                def before_write(connection):
                    nonlocal in_replay
                    in_replay = self.handover.check(connection, request["client"]["client_id"], request=request)

                reply = dispatch_store_request(
                    self.store_path,
                    request,
                    self.config,
                    expected_store_id=self.expected_store_id,
                    existing_only=self.existing_only,
                    before_write=before_write if writing else None,
                )
                if writing:
                    reset = in_replay and operation.name == "replay.close" and "replay" not in request and reply["ok"]
                    self.handover.acknowledge(reply, reset=reset)
        except LedgerError as exc:
            reply = reply_error(request.get("request_id"), exc)
        except Exception as exc:
            raise Unreachable("cannot open local store: {}".format(exc)) from exc
        return _validate_reply(reply, request)


def _reply_object(result: subprocess.CompletedProcess) -> object:
    try:
        result.stdout.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Unreachable("store command returned invalid UTF-8") from exc
    if not result.stdout.endswith(b"\n") and (result.stdout or result.returncode == 0):
        raise Unreachable("store command returned a truncated reply line")
    lines = result.stdout.removesuffix(b"\n").split(b"\n")
    if len(lines) != 1 or not lines[0].strip():
        detail = result.stderr.decode("utf-8", errors="replace").strip().split("\n")[-1]
        raise Unreachable("store command returned no single reply line (exit {}): {}".format(result.returncode, detail))
    try:
        return json.loads(lines[0].decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise Unreachable("store command returned invalid JSON") from exc


def _too_old(home: str) -> LedgerError:
    return LedgerError(
        "store_too_old", f"rrun on {home} does not support this ledger command", fix=f"upgrade rrun on {home}"
    )


class SubprocessTransport:
    """Send one JSON request line to a subprocess and read exactly one reply line."""

    def __init__(
        self, argv: Sequence[str], timeout: float = 30.0, *, home: str | None = None, serve_flags: Sequence[str] = ()
    ) -> None:
        if not argv:
            raise ValueError("subprocess argv must not be empty")
        self.argv = list(argv)
        self.timeout = timeout
        self.home = home
        self.serve_flags = frozenset(serve_flags)

    def send(self, request: dict[str, Any]) -> dict[str, Any]:
        line = json.dumps(request, ensure_ascii=False, separators=(",", ":")) + "\n"
        result = self._run(line.encode("utf-8"))
        if self.home is not None and result.returncode == 2 and not result.stdout:
            stderr = result.stderr.decode("utf-8", errors="replace")
            for match in re.finditer(r"^rrun: unrecognized arguments: (.+)$", stderr, re.MULTILINE):
                if not self.serve_flags.isdisjoint(match[1].split()):
                    raise _too_old(self.home)
        return _validate_reply(_reply_object(result), request)

    def _run(self, stdin: bytes) -> subprocess.CompletedProcess:
        try:
            return subprocess.run(
                self.argv,
                input=stdin,
                capture_output=True,
                timeout=self.timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise Unreachable("store command timed out after {} seconds".format(self.timeout)) from exc
        except OSError as exc:
            raise Unreachable("cannot run store command: {}".format(exc)) from exc


class SSHStoreTransport(SubprocessTransport):
    """Reach a store whose identity is the SSH host key of the configured alias."""

    def __init__(
        self,
        alias: str,
        *,
        login_shell: bool = False,
        python: str = "python3",
        ssh: str = "ssh",
        ssh_config: str | Path | None = None,
        extra_options: tuple[str, ...] | list[str] = (),
        timeout: float = 30.0,
        ledger: str | None = None,
        store_id: str | None = None,
        existing_only: bool = False,
        home: str | None = None,
        recovery_project_id: str | None = None,
    ) -> None:
        args = ["serve"]
        if ledger is not None:
            if store_id is None:
                raise ValueError("a remote managed ledger requires a store ID")
            args.extend(("--ledger", ledger, "--store-id", store_id))
        if existing_only:
            args.append("--existing-only")
        if recovery_project_id is not None:
            args.extend(("--recover-project", recovery_project_id))
        argv = _ssh_command(
            alias,
            args,
            login_shell=login_shell,
            python=python,
            ssh=ssh,
            ssh_config=ssh_config,
            extra_options=extra_options,
        )
        super().__init__(argv, timeout=timeout, home=home or alias, serve_flags=[a for a in args if a.startswith("--")])


def _ssh_command(alias: str, args: Sequence[str], *, login_shell: bool, **options: Any) -> list[str]:
    from rrun.common.session import ssh_argv

    argv = ssh_argv(alias, fresh_login=True, login_shell=login_shell, **options)
    command = "exec " + shlex.join(("rrun", *args))
    argv[-1] = "bash -l -c " + shlex.quote(command) if login_shell else command
    return argv


def home_ssh_settings(config: Any, home: str) -> dict[str, Any]:
    from rrun.sites.tables import load_site_file

    site = load_site_file(home, config=config)
    return {
        "alias": effective_alias(site, config).value,
        "login_shell": site.ssh["login_shell"],
        "python": site.ssh["python"],
    }


def home_ledger_command(config: Any, home: str, *args: str) -> dict[str, Any]:
    """Run a managed-ledger command on the home, using its CLI JSON envelope."""
    argv = _ssh_command(args=("--json", "ledger", *args), **home_ssh_settings(config, home))
    command = SubprocessTransport(argv)
    try:
        completed = command._run(b"")
        reply = _reply_object(completed)
        if not isinstance(reply, dict) or reply.get("schema") != ENVELOPE_SCHEMA or type(reply.get("ok")) is not bool:
            raise Unreachable("home command returned an invalid result envelope")
        if (
            reply["ok"]
            and completed.returncode == 0
            and isinstance(reply.get("result"), dict)
            and reply.get("error") is None
        ):
            return reply["result"]
        error = reply.get("error")
        exit_class = next((name for name, value in EXIT_CODES.items() if value == completed.returncode), None)
        if reply["ok"] or exit_class in (None, "done", "interrupted") or not isinstance(error, dict):
            raise Unreachable("home command returned an invalid error envelope")
        try:
            refusal = ToolError(**error, exit_class=exit_class)
        except (TypeError, ValueError) as exc:
            raise Unreachable("home command returned an invalid error") from exc
        if (
            refusal.code == "usage"
            and completed.returncode == 2
            and (
                refusal.message.startswith("argument command: invalid choice: 'ledger' (")
                or refusal.message == "unrecognized arguments: --home-only"
                or refusal.message.startswith("unrecognized arguments: --project-id ")
            )
        ):
            raise _too_old(home)
        raise refusal
    except Unreachable as exc:
        raise LedgerError("store_unreachable", f"could not reach rrun on {home} ({exc.message})") from exc
