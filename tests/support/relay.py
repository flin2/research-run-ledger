# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import os
import shlex
import shutil
import subprocess
from collections.abc import Mapping
from pathlib import Path

_CONFIG_PASSWORD = "standin config password"

# Generated from the local [standin] config below with `rclone config encryption set` and _CONFIG_PASSWORD.
# The stored config also works with rclone versions that predate that command.
_ENCRYPTED_CONFIG = (
    "# Encrypted rclone configuration File\n\n"
    "RCLONE_ENCRYPT_V0:\n"
    "dKS+616JNhL14zRQEtdzq6NzDOtYNHs7TG+z18X+DIjIYnEKfwJn7gQy7dfo6Jj369q4WKgZQnIAvHrfu5lUAWg2HrxFp4dsEzcjYSc=\n"
)


class StandInRelay:
    """A temporary local rclone remote, with optional config or crypt secrets."""

    def __init__(self, tmp_path: Path, variant: str) -> None:
        if variant not in {"plain", "encrypted", "crypt"}:
            raise ValueError(f"unknown relay variant: {variant}")
        binary = shutil.which("rclone")
        if binary is None:
            raise RuntimeError("rclone is not installed")
        self.root = Path(tmp_path)
        self.variant = variant
        self.binary = os.path.abspath(binary)
        self.config = self.root / "rclone.conf"
        self.cache = self.root / "rclone-cache"
        self.backing = self.root / "relay-files"
        self.crypt_backing = self.root / "crypt-files"
        self.backing.mkdir(parents=True, exist_ok=True)
        self.crypt_backing.mkdir(parents=True, exist_ok=True)
        self._crypt_values: dict[str, str] = {}
        self.password = _CONFIG_PASSWORD
        self.crypt_password = "standin crypt password"
        self.crypt_password2 = "standin crypt salt"
        self.password_command = self.root / "config-password"
        self.crypt_password_command = self.root / "crypt-password"
        self.crypt_password2_command = self.root / "crypt-password2"

        self._write_script(self.password_command, self.password)
        lines = ["[standin]", "type = local", "nounc = true"]
        if variant == "crypt":
            self._write_script(self.crypt_password_command, self.crypt_password)
            self._write_script(self.crypt_password2_command, self.crypt_password2)
            password = self._script_output(self.crypt_password_command)
            password2 = self._script_output(self.crypt_password2_command)
            self._crypt_values = {
                "RCLONE_CONFIG_STANDIN_CRYPT_PASSWORD": self._obscure(password),
                "RCLONE_CONFIG_STANDIN_CRYPT_PASSWORD2": self._obscure(password2),
            }
            lines.extend(
                (
                    "",
                    "[standin-crypt]",
                    "type = crypt",
                    f"remote = standin:{self.crypt_backing}",
                    "filename_encryption = standard",
                    "directory_name_encryption = true",
                )
            )
        config_text = _ENCRYPTED_CONFIG if variant == "encrypted" else "\n".join(lines) + "\n"
        self.config.write_text(config_text, encoding="utf-8")

    @property
    def remote(self) -> str:
        if self.variant == "crypt":
            return "standin-crypt:"
        return f"standin:{self.backing}"

    def _clean_environment(self) -> dict[str, str]:
        env = os.environ.copy()
        for key in tuple(env):
            if key.startswith("RCLONE_"):
                env.pop(key, None)
        return env

    def _write_script(self, path: Path, value: str) -> None:
        path.write_text("#!/bin/sh\nprintf '%s\\n' " + shlex.quote(value) + "\n", encoding="utf-8")
        path.chmod(0o700)

    def _script_output(self, path: Path) -> str:
        result = subprocess.run(
            [str(path)],
            capture_output=True,
            text=True,
            check=False,
            env=self._clean_environment(),
        )
        if result.returncode != 0:
            raise RuntimeError(f"secret command failed: {path.name}: {result.stderr.strip()}")
        return result.stdout.rstrip("\r\n")

    def _run_rclone(
        self,
        args: tuple[str, ...],
        *,
        extra_env: Mapping[str, str] | None = None,
        include_crypt_env: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        environment = self._clean_environment()
        crypt_environment = {}
        if include_crypt_env and self.variant == "crypt":
            crypt_environment = self.crypt_env()
            environment.update(crypt_environment)
        if extra_env is not None:
            environment.update(extra_env)
        command = [self.binary, "--config", str(self.config), "--cache-dir", str(self.cache)]
        if self.variant == "encrypted":
            command.extend(["--password-command", str(self.password_command)])
        if crypt_environment:
            command.extend(
                [
                    "--crypt-password",
                    crypt_environment["RCLONE_CONFIG_STANDIN_CRYPT_PASSWORD"],
                    "--crypt-password2",
                    crypt_environment["RCLONE_CONFIG_STANDIN_CRYPT_PASSWORD2"],
                ]
            )
        command.extend(str(item) for item in args)
        return subprocess.run(command, capture_output=True, text=True, check=False, env=environment)

    def rclone(self, *args: str, env: Mapping[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        """Run rclone against the generated config with an isolated environment."""
        return self._run_rclone(tuple(args), extra_env=env)

    def _obscure(self, value: str) -> str:
        result = self._run_rclone(("obscure", value), include_crypt_env=False)
        if result.returncode != 0:
            raise RuntimeError(f"rclone obscure failed: {result.stderr.strip()}")
        return result.stdout.strip()

    def crypt_env(self) -> dict[str, str]:
        """Return the crypt remote credentials in rclone's obscured env format."""
        return dict(self._crypt_values)
