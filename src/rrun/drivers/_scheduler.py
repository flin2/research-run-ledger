# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Shared controller machinery for scheduler-backed drivers."""

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from rrun.common.output import ToolError
from rrun.model.parsers import SchedulerOutputError, parse_exit_receipts
from .base import Accounting, Capacity, Driver, Observation


def now():
    return datetime.now(timezone.utc)


def parse_receipts(reply):
    files = defaultdict(dict)
    for result in reply:
        if result["present"] is None:
            raise SchedulerOutputError("receipts", result.get("error", "cannot read receipt"))
        if result["present"]:
            files[result["job_id"]][Path(result["path"]).name] = result["content"].strip()
    by_job = {}
    for job, paths in files.items():
        lines = ["present 1"]
        lines.extend(f"exit {name} {value}" for name, value in paths.items())
        by_job[job] = parse_exit_receipts("\n".join(lines)).executions
    return by_job


def command_error(result):
    return result.get("stderr") or result.get("stdout") or f"exit status {result.get('status')}"


class SchedulerDriver(Driver):
    capabilities = frozenset({"observe", "accounting", "capacity", "submit"})
    endpoint_modules = ("observe", "submit")

    def submit(self, session, *, request):
        """Execute or resume the frozen intent in a single endpoint request."""
        args = {**request, "commands": self.commands}
        if self.name == "slurm" and not self.accounting_enabled:
            args["accounting"] = False
        return session.request("submit_run", args)

    capacity_parsers = {}

    @property
    def accounting_enabled(self):
        return self.site_capabilities.get("accounting", True)

    def accounting(self, observation):
        return observation.accounting

    def _incomplete(self, observed_at, category, error):
        accounting = Accounting("unavailable", str(error)) if self.accounting_enabled else Accounting("not_supported")
        return Observation(self.site, self.name, observed_at, False, {}, accounting, f"{category}: {error}")

    def observe(self, session, *, user, since, receipts, timeout=30):
        observed_at = now()
        try:
            reply = self.request(
                session,
                "observe_scheduler",
                {
                    "scheduler": self.name,
                    "user": user,
                    "since": since,
                    "receipts": list(receipts),
                    "commands": self.commands,
                    "accounting": self.accounting_enabled,
                },
                timeout=timeout,
            )
            return self._observation(reply, observed_at, user)
        except (ToolError, OSError, EOFError) as exc:
            return self._incomplete(observed_at, "transport", exc)
        except (SchedulerOutputError, KeyError, TypeError, ValueError, AttributeError) as exc:
            return self._incomplete(observed_at, "parse", exc)

    def capacity(self, session, *, user, timeout=30):
        observed_at = now()
        try:
            reply = self.request(
                session,
                "observe_capacity",
                {"scheduler": self.name, "user": user, "commands": self.commands},
                timeout=timeout,
            )
            summaries = {}
            errors = []
            for name, parser in self.capacity_parsers.items():
                result = reply["commands"][name]
                if result["status"] != 0:
                    errors.append(f"{name}: {command_error(result)}")
                else:
                    summaries[name] = parser(result["stdout"])
            return Capacity(self.site, self.name, observed_at, not errors, summaries, "\n".join(errors) or None)
        except (ToolError, OSError, EOFError) as exc:
            return Capacity(self.site, self.name, observed_at, False, {}, f"transport: {exc}")
        except (SchedulerOutputError, KeyError, TypeError, ValueError, AttributeError) as exc:
            return Capacity(self.site, self.name, observed_at, False, {}, f"parse: {exc}")


def submission_resources(driver, job, supported):
    """Reject resources the scheduler cannot render and return their values."""
    from rrun.codes import LedgerError

    values = job["resources"]
    extra = sorted(set(values) - supported)
    if extra:
        raise LedgerError("resource_unsupported", f"driver {driver} cannot express resource {extra[0]!r}")
    return values


def duration(seconds):
    """Format normalized seconds for scheduler walltimes."""
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def dependencies(job):
    """Render dependency names as explicit substitution placeholders."""
    return ",".join(f"{'afterok' if mode == 'ok' else 'afterany'}:{{{name}}}" for name, mode in job["after"].items())
