# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Public driver interface and immutable poll records."""

from concurrent.futures import Future
from dataclasses import dataclass
from datetime import datetime
import importlib
import math
from threading import Thread
from time import monotonic
from types import MappingProxyType
from typing import Mapping

from rrun.codes import LedgerError
from rrun.model.evidence import JobEvidence
from rrun.model.facts import JOB_STATES

PARTS = frozenset({"submit", "observe", "accounting", "cancel", "alter", "capacity", "exec_in_job"})
ExecutionKey = tuple[str, int | None, int]


@dataclass(frozen=True)
class Execution:
    evidence: JobEvidence
    state: str
    reason: str | None = None
    node_list: str | None = None

    def __post_init__(self):
        if self.state not in JOB_STATES:
            raise ValueError(f"invalid execution state {self.state!r}")


@dataclass(frozen=True)
class Accounting:
    status: str
    message: str | None = None
    jobs: tuple = ()
    steps: tuple = ()

    def __post_init__(self):
        if self.status not in {"available", "unavailable", "not_supported"}:
            raise ValueError("invalid accounting status")


@dataclass(frozen=True)
class Observation:
    site: str
    scheduler: str
    observed_at: datetime
    complete: bool
    executions: Mapping[ExecutionKey, Execution]
    accounting: Accounting
    error: str | None = None

    def __post_init__(self):
        object.__setattr__(self, "executions", MappingProxyType(dict(self.executions)))


@dataclass(frozen=True)
class Capacity:
    site: str
    scheduler: str
    observed_at: datetime
    complete: bool
    summaries: Mapping[str, object]
    error: str | None = None

    def __post_init__(self):
        object.__setattr__(self, "summaries", MappingProxyType(dict(self.summaries)))


class Driver:
    """Base for drivers; override the methods named by capabilities."""

    name = ""
    endpoint_modules = ("observe",)
    capabilities: frozenset[str] = frozenset()

    def __init__(
        self,
        site: str,
        *,
        commands: Mapping[str, str] | None = None,
        capabilities: Mapping[str, object] | None = None,
    ):
        self.site = site
        self.commands = dict(commands or {})
        self.site_capabilities = dict(capabilities or {})

    def request(self, session, op, args, *, timeout):
        """Send one poll request and enforce the deadline even if the session stops replying."""
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or timeout < 0
            or not math.isfinite(timeout)
        ):
            raise ValueError("timeout must be a finite nonnegative number")
        deadline = monotonic() + timeout
        result = Future()

        def send():
            try:
                result.set_result(session.request(op, {**args, "timeout": timeout}, timeout=timeout))
            except Exception as exc:
                result.set_exception(exc)

        if timeout > 0:
            Thread(target=send, name="driver-poll", daemon=True).start()
        try:
            return result.result(timeout=max(0, deadline - monotonic()))
        except TimeoutError as exc:
            raise TimeoutError(f"driver request {op!r} timed out after {timeout:g} seconds") from exc

    def _missing(self, part):
        raise LedgerError("driver_capability_missing", f"driver {self.name!r} does not supply {part!r}")

    def submit(self, session, *, request):
        self._missing("submit")

    def observe(self, session, *, user, since, receipts, timeout=30):
        self._missing("observe")

    def accounting(self, observation):
        self._missing("accounting")

    def _action_commands(self, session, *, commands, action):
        from ._scheduler import command_error

        if not commands:
            return
        reply = session.request(
            "run_commands", {"commands": [{"argv": argv} for argv in commands], "timeout": 55}, timeout=60
        )
        for command, result in zip(commands, reply["commands"], strict=True):
            if result["status"] != 0:
                code = "cancel_failed" if action == "cancel" else "alter_unsupported"
                raise LedgerError(
                    code, f"driver {self.name} could not {action} via {command[0]}: {command_error(result)}"
                )

    def cancel(self, session, *, jobs):
        """Cancel exact IDs from the run's stored jobs."""
        self._missing("cancel")

    def alter(self, session, *, jobs, changes):
        """Change the selected pending jobs using one named change."""
        self._missing("alter")

    def capacity(self, session, *, user, timeout=30):
        self._missing("capacity")

    def exec_in_job(self, session, *, job, argv):
        self._missing("exec_in_job")


def load_driver(spec: str) -> type[Driver]:
    """Resolve and validate a driver class named by scheduler.driver."""
    try:
        shipped = {name: f"rrun.drivers.{name}:{name.capitalize()}Driver" for name in ("slurm", "torque", "direct")}
        module_name, class_name = shipped.get(spec, spec).split(":")
        cls = getattr(importlib.import_module(module_name), class_name)
        if not isinstance(cls, type) or not issubclass(cls, Driver):
            raise TypeError("driver must subclass Driver")
        if not isinstance(cls.__dict__.get("name"), str) or not cls.name:
            raise TypeError("driver must declare name")
        flags = cls.__dict__.get("capabilities")
        if not isinstance(flags, frozenset) or not flags <= PARTS:
            raise TypeError("driver must declare a frozenset of known capabilities")
        for part in flags:
            if not callable(getattr(cls, part, None)) or getattr(cls, part) is getattr(Driver, part):
                raise TypeError(f"driver claims {part} without implementing it")
        return cls
    except Exception as exc:
        raise LedgerError("driver_unknown", f"invalid scheduler.driver {spec!r}: {exc}") from exc
