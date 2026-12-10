# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
import pwd
import shutil
import socket
import subprocess
import time
from pathlib import Path


def _sshd_path() -> str | None:
    found = shutil.which("sshd")
    if found is not None:
        return os.path.abspath(found)
    for directory in ("/usr/sbin", "/usr/local/sbin", "/sbin"):
        candidate = Path(directory) / "sshd"
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return None


def _quote(value: str | os.PathLike[str]) -> str:
    text = os.fspath(value)
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _spare_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


class PrivateSSHServer:
    """An isolated OpenSSH server using generated keys on loopback only."""

    alias = "standin"

    def __init__(self, tmp_path: Path) -> None:
        self.root = Path(tmp_path)
        self.user = pwd.getpwuid(os.getuid()).pw_name
        self.host_key = self.root / "host_key"
        self.client_key = self.root / "client_key"
        self.authorized_keys = self.root / "authorized_keys"
        self.sshd_config = self.root / "sshd_config"
        self.known_hosts = self.root / "known_hosts"
        self.ssh_config = self.root / "client.conf"
        self.port = 0
        self._process: subprocess.Popen[bytes] | None = None
        self._stderr_stream = None
        self._stderr_path = self.root / "sshd.stderr"
        self._client_number = 0

    def __enter__(self) -> "PrivateSSHServer":
        self.root.mkdir(parents=True, exist_ok=True)
        sshd = _sshd_path()
        if sshd is None:
            raise RuntimeError("sshd is not installed")
        self._generate_key(self.host_key)
        self._generate_key(self.client_key)
        self.authorized_keys.write_text(
            self.client_key.with_suffix(".pub").read_text(encoding="utf-8"), encoding="utf-8"
        )
        self.port = _spare_port()
        self._write_sshd_config()
        self._write_known_hosts(self.known_hosts, self.port, self.host_key.with_suffix(".pub"))
        self.ssh_config.write_text(
            self._client_config_text(self.client_key, self.known_hosts, self.port), encoding="utf-8"
        )
        self._stderr_stream = self._stderr_path.open("wb")
        self._process = subprocess.Popen(
            [sshd, "-D", "-e", "-f", str(self.sshd_config)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=self._stderr_stream,
            env=self._process_environment(),
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                break
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.1):
                    return self
            except OSError:
                time.sleep(0.05)
        self.close()
        detail = self._stderr_path.read_text(encoding="utf-8", errors="replace")
        raise RuntimeError(f"sshd did not start on 127.0.0.1:{self.port} within 10 seconds\n{detail}")

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def _process_environment(self) -> dict[str, str]:
        env = os.environ.copy()
        for key in tuple(env):
            if key.startswith("RCLONE_") or key == "SSH_AUTH_SOCK":
                env.pop(key, None)
        return env

    def _generate_key(self, path: Path) -> None:
        result = subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path)],
            capture_output=True,
            text=True,
            check=False,
            env=self._process_environment(),
        )
        if result.returncode != 0:
            raise RuntimeError(f"ssh-keygen failed for {path.name}: {result.stderr.strip()}")

    def _write_sshd_config(self) -> None:
        self.sshd_config.write_text(
            "\n".join(
                (
                    f"Port {self.port}",
                    "ListenAddress 127.0.0.1",
                    f"HostKey {_quote(self.host_key)}",
                    f"PidFile {_quote(self.root / 'sshd.pid')}",
                    f"AuthorizedKeysFile {_quote(self.authorized_keys)}",
                    "StrictModes no",
                    "UsePAM no",
                    "PasswordAuthentication no",
                    "KbdInteractiveAuthentication no",
                    "PubkeyAuthentication yes",
                    f"AllowUsers {self.user}",
                )
            )
            + "\n",
            encoding="utf-8",
        )

    @staticmethod
    def _write_known_hosts(path: Path, port: int, public_key_path: Path) -> None:
        public_key = public_key_path.read_text(encoding="utf-8").split()
        path.write_text(f"[127.0.0.1]:{port} {public_key[0]} {public_key[1]}\n", encoding="utf-8")

    def _client_config_text(self, identity: Path, known_hosts: Path, port: int) -> str:
        return "\n".join(
            (
                f"Host {self.alias}",
                "HostName 127.0.0.1",
                f"Port {port}",
                f"User {self.user}",
                f"IdentityFile {_quote(identity)}",
                "IdentitiesOnly yes",
                "IdentityAgent none",
                f"UserKnownHostsFile {_quote(known_hosts)}",
                "GlobalKnownHostsFile /dev/null",
                "StrictHostKeyChecking yes",
                "ControlMaster no",
                "ControlPath none",
                "",
            )
        )

    def client_config(
        self,
        *,
        identity: str | os.PathLike[str] | None = None,
        known_hosts: str | os.PathLike[str] | None = None,
        port: int | None = None,
    ) -> Path:
        """Write a client config variant for an auth, host-key or port test."""
        self._client_number += 1
        path = self.root / f"client-{self._client_number}.conf"
        self._write_client_config(path, identity=identity, known_hosts=known_hosts, port=port)
        return path

    def _write_client_config(
        self,
        path: Path,
        *,
        identity: str | os.PathLike[str] | None,
        known_hosts: str | os.PathLike[str] | None,
        port: int | None,
    ) -> None:
        path.write_text(
            self._client_config_text(
                self.client_key if identity is None else Path(identity),
                self.known_hosts if known_hosts is None else Path(known_hosts),
                self.port if port is None else port,
            ),
            encoding="utf-8",
        )

    def accepted_connections(self) -> int:
        return self._stderr_path.read_text(encoding="utf-8").count("Accepted publickey for ")

    def close(self) -> None:
        process = self._process
        if process is not None:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            self._process = None
        if self._stderr_stream is not None:
            self._stderr_stream.close()
            self._stderr_stream = None
