# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

"""Process factories used by the session controller."""

import os
import subprocess
import tempfile
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from .config import effective_alias
from .session import remote_command, ssh_argv

_transport_override: Callable[[Any, Any], Any | None] | None = None


def install_transport_override(fn: Callable[[Any, Any], Any | None]) -> None:
    """Install a process-local transport selector, for the test launcher only."""
    global _transport_override
    _transport_override = fn


def clear_transport_override() -> None:
    """Remove the process-local transport selector."""
    global _transport_override
    _transport_override = None


def _environment(env: Mapping[str, str] | None, *, home: str | os.PathLike[str] | None = None) -> dict[str, str]:
    values = os.environ.copy()
    if env is not None:
        values.update(env)
    if home is not None:
        values["HOME"] = os.fspath(home)
    return values


class SSHTransport:
    """Start the endpoint through the configured SSH client."""

    def __init__(
        self,
        alias: str,
        *,
        fresh_login: bool,
        login_shell: bool,
        python: str,
        ssh: str = "ssh",
        ssh_config: str | os.PathLike[str] | None = None,
        extra_options: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.alias = alias
        self.fresh_login = fresh_login
        self.login_shell = login_shell
        self.python = python
        self.ssh = ssh
        self.ssh_config = None if ssh_config is None else os.fspath(ssh_config)
        self.extra_options = tuple(extra_options)
        self.env = env

    def _argv(self, *, control_path: str | None = None, attached: bool = False) -> list[str]:
        return ssh_argv(
            self.alias,
            fresh_login=self.fresh_login,
            login_shell=self.login_shell,
            python=self.python,
            ssh=self.ssh,
            ssh_config=self.ssh_config,
            extra_options=self.extra_options,
            control_path=control_path,
            attached=attached,
        )

    def _has_shared_connection(self) -> bool:
        argv = self._argv()
        try:
            config = subprocess.run(
                [argv[0], "-G", *argv[1:]],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                errors="replace",
                env=_environment(self.env),
                timeout=20,
            )
        except subprocess.TimeoutExpired:
            return False
        if config.returncode != 0:
            return False
        options = dict(line.split(" ", 1) for line in config.stdout.splitlines() if " " in line)
        return (
            options.get("controlmaster", "no").lower() not in {"no", "false"}
            and options.get("controlpath", "none").lower() != "none"
        )

    def session_directory(self) -> tempfile.TemporaryDirectory | None:
        """Allocate a private control socket directory when SSH config supplies no master."""
        if not self.fresh_login and self._has_shared_connection():
            return None
        root = tempfile.gettempdir()
        if len(os.fsencode(os.path.join(root, "ssh-xxxxxxxx", "cm"))) > 80:
            root = "/tmp"
        return tempfile.TemporaryDirectory(prefix="ssh-", dir=root)

    def start(self, *, control_path: str | None = None, attached: bool = False) -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            self._argv(control_path=control_path, attached=attached),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=_environment(self.env),
        )


class LocalProcessTransport:
    """Run the exact remote command under a local shell for tests."""

    def __init__(
        self,
        python: str,
        *,
        home: str | os.PathLike[str] | None = None,
        cwd: str | os.PathLike[str] | None = None,
        env: Mapping[str, str] | None = None,
        login_shell: bool = False,
    ) -> None:
        self.python = python
        self.home = home
        self.cwd = cwd
        self.env = env
        self.login_shell = login_shell

    def start(self) -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            ["sh", "-c", remote_command(self.python, login_shell=self.login_shell)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=None if self.cwd is None else os.fspath(self.cwd),
            env=_environment(self.env, home=self.home),
        )


class InProcessTransport:
    """Marker for a session dispatched in the controller process."""

    def start(self) -> None:
        raise RuntimeError("in-process transports do not start a process")


def transport_for_site(
    site: Any, config: Any, **ssh_overrides: Any
) -> SSHTransport | LocalProcessTransport | InProcessTransport:
    """Build the transport selected by the workstation's effective alias."""
    if _transport_override is not None:
        overridden = _transport_override(site, config)
        if overridden is not None:
            return overridden
    alias = effective_alias(site, config).value
    if alias == "local":
        return InProcessTransport()
    options: dict[str, Any] = {
        "fresh_login": site.ssh["fresh_login"],
        "login_shell": site.ssh["login_shell"],
        "python": site.ssh["python"],
    }
    options.update(ssh_overrides)
    return SSHTransport(alias, **options)
