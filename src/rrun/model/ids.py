# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Project, run, job-reference and snapshot identifiers."""

from datetime import datetime, timezone
import re
import secrets
from typing import Any, Iterable, Optional, Tuple

from rrun.codes import LedgerError


_PROJECT_KEY_RE = re.compile(r"^[a-z][a-z0-9-]{1,39}$")
_RUNNAME_RE = re.compile(r"^\d{8}T\d{4}Z-[0-9a-f]{6}(?:[0-9a-f]{6})?$")
_STORE_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_GIT_COMMIT_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


def is_project_key(value: Any) -> bool:
    """Return whether value is a valid lowercase project key."""
    return (
        isinstance(value, str)
        and _PROJECT_KEY_RE.fullmatch(value) is not None
        and not value.endswith("-")
        and "--" not in value
    )


def validate_project_key(value: Any) -> str:
    """Validate and return a project key, raising its registered usage error."""
    if not is_project_key(value):
        raise LedgerError("invalid_project_key", "invalid project key {!r}".format(value), key=value)
    return value


def suggest_project_key(directory_name: str) -> str:
    """Suggest a key by lowercasing a name and replacing punctuation with single hyphens."""
    lowered = directory_name.lower()
    candidate = re.sub(r"[^a-z0-9]+", "-", lowered).strip("-")
    return validate_project_key(candidate)


def is_store_id(value: Any) -> bool:
    """Return whether a store or project ID is 32 lowercase hexadecimal characters."""
    return isinstance(value, str) and _STORE_ID_RE.fullmatch(value) is not None


def new_project_id() -> str:
    """Return a random 32-character lowercase hexadecimal project ID."""
    return secrets.token_hex(16)


def make_runname(when: datetime, random_part: Optional[str] = None) -> str:
    """Format an aware time as a UTC-minute RUNNAME with twelve lowercase hex characters."""
    if when.tzinfo is None or when.utcoffset() is None:
        raise ValueError("RUNNAME requires a timezone-aware datetime")
    suffix = secrets.token_hex(6) if random_part is None else random_part
    if not isinstance(suffix, str) or re.fullmatch(r"[0-9a-f]{12}", suffix) is None:
        raise ValueError("RUNNAME random part must be twelve lowercase hexadecimal characters")
    utc_minute = when.astimezone(timezone.utc)
    return utc_minute.strftime("%Y%m%dT%H%MZ") + "-" + suffix


def parse_runname(value: str) -> str:
    """Validate a RUNNAME's exact shape and calendar date, returning it unchanged."""
    if not isinstance(value, str) or _RUNNAME_RE.fullmatch(value) is None:
        raise ValueError("invalid RUNNAME {!r}".format(value))
    try:
        datetime.strptime(value[:14], "%Y%m%dT%H%MZ")
    except ValueError as exc:
        raise ValueError("invalid RUNNAME {!r}".format(value)) from exc
    return value


def make_run_id(project_key: str, when: datetime, random_part: Optional[str] = None) -> str:
    """Create a PROJECT/RUNNAME after validating the project key."""
    project = validate_project_key(project_key)
    return project + "/" + make_runname(when, random_part)


def parse_run_id(value: str) -> Tuple[str, str]:
    """Validate and split a PROJECT/RUNNAME identifier."""
    if not isinstance(value, str) or value.count("/") != 1:
        raise ValueError("run ID must have form PROJECT/RUNNAME")
    project, runname = value.split("/", 1)
    validate_project_key(project)
    parse_runname(runname)
    return project, runname


def parse_job_ref(text: Any, site_keys: Iterable[str]) -> Optional[Tuple[str, str]]:
    """Return SITE and verbatim JOBID only for a registered site and nonblank job ID."""
    if not isinstance(text, str) or ":" not in text:
        return None
    site, job_id = text.split(":", 1)
    if site not in set(site_keys) or not job_id or any(char.isspace() for char in job_id):
        return None
    return site, job_id


def snapshot_name(commit: str, digest: str) -> str:
    """Return COMMIT12-DIGEST12 after validating full Git and manifest hashes."""
    if not isinstance(commit, str) or _GIT_COMMIT_RE.fullmatch(commit) is None:
        raise ValueError("commit must be 40 or 64 lowercase hexadecimal characters")
    if not isinstance(digest, str) or _DIGEST_RE.fullmatch(digest) is None:
        raise ValueError("manifest digest must be 64 lowercase hexadecimal characters")
    return commit[:12] + "-" + digest[:12]
