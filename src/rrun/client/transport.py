# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Store transports that return a complete protocol reply or report no reply."""

import json
import fcntl
import subprocess
from pathlib import Path
from typing import Any, Sequence

from rrun.codes import LedgerError
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store import Store, StoreConfig
from rrun.store.protocol import OPERATION_BY_NAME, reply_error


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

    def __init__(self, store_path: str | Path, config: StoreConfig | None = None) -> None:
        self.store_path = Path(store_path)
        self.config = config

    def send(self, request: dict[str, Any]) -> dict[str, Any]:
        try:
            from rrun.store.serve import serve_request

            operation_name = request.get("op")
            operation = OPERATION_BY_NAME.get(operation_name) if isinstance(operation_name, str) else None
            if operation is not None and operation.kind in {"write", "lease"}:
                if install_marker_path(self.store_path).exists():
                    reply = reply_error(
                        request.get("request_id"),
                        LedgerError("maintenance", "store installation needs to be resumed"),
                    )
                else:
                    try:
                        lock = FileLock(
                            maintenance_lock_path(self.store_path),
                            fcntl.LOCK_SH,
                            nonblocking=True,
                        )
                    except BlockingIOError:
                        reply = reply_error(
                            request.get("request_id"),
                            LedgerError("maintenance", "store maintenance is in progress"),
                        )
                    else:
                        try:
                            with Store(self.store_path, config=self.config) as store:
                                reply = serve_request(store, request)
                        finally:
                            lock.release()
            else:
                with Store(self.store_path, config=self.config) as store:
                    reply = serve_request(store, request)
        except LedgerError as exc:
            reply = reply_error(request.get("request_id"), exc)
        except Exception as exc:
            raise Unreachable("cannot open local store: {}".format(exc)) from exc
        return _validate_reply(reply, request)


class SubprocessTransport:
    """Send one JSON request line to a subprocess and read exactly one reply line."""

    def __init__(self, argv: Sequence[str], timeout: float = 30.0) -> None:
        if not argv:
            raise ValueError("subprocess argv must not be empty")
        self.argv = list(argv)
        self.timeout = timeout

    def send(self, request: dict[str, Any]) -> dict[str, Any]:
        line = json.dumps(request, ensure_ascii=False, separators=(",", ":")) + "\n"
        try:
            result = subprocess.run(
                self.argv,
                input=line.encode("utf-8"),
                capture_output=True,
                timeout=self.timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise Unreachable("store command timed out after {} seconds".format(self.timeout)) from exc
        except OSError as exc:
            raise Unreachable("cannot run store command: {}".format(exc)) from exc

        try:
            result.stdout.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise Unreachable("store command returned invalid UTF-8") from exc
        if not result.stdout.endswith(b"\n") and (result.stdout or result.returncode == 0):
            raise Unreachable("store command returned a truncated reply line")
        lines = result.stdout.removesuffix(b"\n").split(b"\n")
        if len(lines) != 1 or not lines[0].strip():
            detail = result.stderr.decode("utf-8", errors="replace").strip().split("\n")[-1]
            raise Unreachable(
                "store command returned no single reply line (exit {}): {}".format(result.returncode, detail)
            )
        try:
            reply = json.loads(lines[0].decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise Unreachable("store command returned invalid UTF-8") from exc
        except json.JSONDecodeError as exc:
            raise Unreachable("store command returned invalid JSON") from exc
        return _validate_reply(reply, request)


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
    ) -> None:
        import shlex
        from rrun.common.session import ssh_argv

        argv = ssh_argv(
            alias,
            fresh_login=True,
            login_shell=login_shell,
            python=python,
            ssh=ssh,
            ssh_config=ssh_config,
            extra_options=extra_options,
        )
        command = "exec rrun serve"
        argv[-1] = "bash -l -c " + shlex.quote(command) if login_shell else command
        super().__init__(argv, timeout=timeout)
