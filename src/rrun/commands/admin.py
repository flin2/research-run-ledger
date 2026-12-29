# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Administrative commands and client construction."""

from contextlib import closing
import fcntl
import os
from pathlib import Path
import sqlite3
import sys
import tomllib
from dataclasses import asdict
from typing import Any

from rrun.client._files import atomic_json, ensure_directory, fsync_directory, read_json_object
from rrun.client.client import Client, _raise_reply_error
from rrun.client.machine import client_identity, host_identity
from rrun.client.replay import replay
from rrun.client.transport import InProcessTransport
from rrun.codes import LedgerError
from rrun.common.actor import current_actor
from rrun.common.config import effective_alias
from rrun.common.output import ToolError, list_result
from rrun.common.sites import ABSENT, json_safe
from rrun.model.ids import is_store_id
from rrun.sites.config import (
    ResolvedLedger,
    effective_settings,
    load_ledger_config,
    remote_store_transport,
    resolve_ledger,
)
from rrun.sites.project import (
    LEGACY_PROJECT_FILENAME,
    LedgerBinding,
    PROJECT_FILENAME,
    current_project,
    find_project,
    init_project,
    is_ledger_name,
    migrate_project,
    project_file,
    read_project,
    repository_root,
    rewrite_project_key,
)
from rrun.sites.tables import list_site_files, load_site_file
from rrun.store import open_ledger_database
from rrun.store.handover import Handover, check_conflict
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store.schema import format_time
from rrun.store.serve import serve_main


def detected_actor() -> dict[str, str] | None:
    """Name the tool session that the first set [[actor.tool]] variable identifies."""
    for entry in load_ledger_config().values["actor"]["tool"]:
        if session := os.environ.get(entry["session_env"]):
            return {"tool": entry["name"], "session": session}
    return None


def actor(flag: str | None) -> dict[str, str]:
    """Convert the caller identity into the store's actor fields."""
    identity = current_actor(flag=flag, detected=detected_actor())
    return {
        ("user" if key == "login" else key): value
        for key, value in identity.items()
        if key != "host" and value is not None
    }


def build_transport(config: Any, ledger: ResolvedLedger, *, existing_only: bool = False):
    if ledger.home == "local":
        return InProcessTransport(
            ledger.path,
            config=ledger.store_config,
            expected_store_id=ledger.expected_store_id,
            existing_only=existing_only,
            handover=Handover(ledger.state_dir) if ledger.in_project else None,
        )
    return remote_store_transport(config, ledger, existing_only=existing_only)


def build_client(args: Any, config: Any = None, ledger: ResolvedLedger | None = None, *, transport=None) -> Client:
    config = load_ledger_config() if config is None else config
    if ledger is None:
        ledger = resolve_ledger(config, getattr(args, "ledger", None))
    if ledger.in_project:
        check_conflict(ledger.path)
    if ledger.home == "local" and ledger.expected_store_id is not None:
        with closing(open_ledger_database(ledger.path / "store.sqlite3", ledger.expected_store_id, mode="ro")):
            pass
    if transport is None:
        transport = build_transport(config, ledger)
    return Client(ledger.state_dir, transport, actor(args.actor), ledger=ledger)


def _result(reply: dict[str, Any], partial: Any = None) -> dict[str, Any]:
    if not reply.get("ok"):
        try:
            _raise_reply_error(reply)
        except LedgerError as exc:
            if partial is not None:
                exc.details["result"] = partial
            raise
    return reply["result"]


def serve(args: Any) -> None:
    config = load_ledger_config()
    selector = getattr(args, "ledger", None)
    store_id = getattr(args, "store_id", None)
    recovery_project_id = getattr(args, "recover_project", None)
    binding = None
    if store_id is not None:
        if not (selector == "default" or is_ledger_name(selector)) or not is_store_id(store_id):
            raise ToolError("usage", "--store-id requires --ledger NAME and a valid store ID", exit_class="usage")
        if selector != "default":
            binding = LedgerBinding(selector, store_id)
    if recovery_project_id is not None and (binding is None or not is_store_id(recovery_project_id)):
        raise ToolError("usage", "a recovery project requires a managed ledger and valid IDs", exit_class="usage")
    ledger = resolve_ledger(config, selector, use_project=False, require_local=True, binding=binding)
    serve_main(
        sys.stdin,
        sys.stdout,
        ledger.path,
        config=ledger.store_config,
        expected_store_id=store_id or ledger.expected_store_id,
        existing_only=getattr(args, "existing_only", False),
        managed=ledger.expected_store_id is not None,
        recovery_project_id=recovery_project_id,
    )


def _project(project: Any) -> dict[str, Any]:
    result = {**asdict(project), "root": str(project.root), "expect": list(project.expect)}
    for name in ("ledger", "scratch", "cache", "min_free"):
        if getattr(project, name) is None:
            del result[name]
    if not project.default_ledger:
        del result["default_ledger"]
    return result


def project_init(args: Any) -> dict[str, Any]:
    from rrun.commands import ledger as ledgers

    if args.site is not None and not args.site:
        raise ToolError("usage", "--site must not be empty", exit_class="usage")
    if args.join == "default":
        raise ToolError("usage", "use project init --default-ledger to select the default ledger", exit_class="usage")
    try:
        root = repository_root()
    except ValueError as exc:
        raise ToolError("usage", str(exc), exit_class="usage") from exc
    config = load_ledger_config()
    file = project_file(root)
    legacy = file.name == LEGACY_PROJECT_FILENAME
    existing = read_project(file) if file.exists() or file.is_symlink() else None
    flagged = args.own_ledger or args.join is not None or args.default_ledger
    selector = getattr(args, "ledger", None)
    if existing is not None and not flagged and selector != "default":
        ledgers.require_choice(config, existing)
    prefers_own = existing is None and not flagged and config.values["store"]["new_projects"] == "own"
    choosing = flagged or prefers_own
    binding = existing.ledger if existing else None
    allowed = (binding.name, binding.directory_name) if binding else ("default",)
    if selector is not None and choosing:
        raise ToolError("usage", "project init takes no --ledger option when it makes the choice", exit_class="usage")
    if selector is not None and selector not in allowed:
        raise ToolError("usage", f"project init uses ledger {allowed[-1]!r}", exit_class="usage")
    client = None
    if not choosing or (existing is not None and args.key not in (None, existing.key)):
        ledger = resolve_ledger(config, project=existing, use_project=existing is not None)
        client = build_client(args, config, ledger)
    if existing is None:
        # A ledger of its own is chosen once it exists, so a new file holds no choice until then.
        central = not (args.own_ledger or args.join is not None or prefers_own)
        project = init_project(root, key=args.key, site=args.site, default_ledger=central)
    else:
        project = existing
        if args.key is not None and args.key != project.key:
            reply = client.query("project.get", {"project_id": project.id})
            if reply.get("ok"):
                raise LedgerError("project_exists", f"{file} already exists", file=str(file))
            try:
                _result(reply)
            except LedgerError as lookup_error:
                if lookup_error.code != "project_not_found":
                    raise
            project = rewrite_project_key(project, args.key)
        elif legacy and not choosing:
            migrate_project(project)
        if legacy and not choosing:
            print(f"Remove {LEGACY_PROJECT_FILENAME}; this project now uses {PROJECT_FILENAME}.", file=sys.stderr)
    result = {"project": _project(project), "registration": None}
    if not choosing:
        result["registration"] = _result(
            client.write("project.register", {"project_id": project.id, "key": project.key}), result
        )
        return result
    try:
        with ledgers.project_for_update(project.root) as current:
            updated, choice = ledgers.choose(
                args, config, current, join=args.join, default=args.default_ledger, new=existing is None
            )
    except LedgerError as exc:
        exc.details.setdefault("result", result)
        raise
    if prefers_own and (hint := ledgers.parent_hint(updated)):
        choice["instructions"].append(hint)
    return {"project": _project(updated), **choice}


def project_show(args: Any) -> dict[str, Any]:
    project = find_project(Path.cwd())
    result = {"project": _project(project), "registration": None}
    try:
        reply = build_client(args).query("project.get", {"project_id": project.id})
        result["registration"] = _result(reply)
    except LedgerError as exc:
        exc.details["result"] = result
        raise
    return result


def site_ls(args: Any) -> dict[str, Any]:
    config = load_ledger_config()
    items = []
    for entry in list_site_files(config=config):
        site = entry.site
        alias = effective_alias(site, config).value if site is not None else config.aliases.get(entry.key, entry.key)
        items.append(
            {
                "key": entry.key,
                "path": str(entry.path),
                "alias": alias,
                "title": None if site is None else site.site.get("title"),
                "user": None if site is None else site.site.get("user"),
                "error": None if entry.error is None else entry.error.message,
            }
        )
    return list_result(items, None)


def _all_values(value: Any) -> Any:
    if value is ABSENT:
        return None
    if isinstance(value, dict):
        return {key: _all_values(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_all_values(item) for item in value]
    return value


def site_show(args: Any) -> dict[str, Any]:
    config = load_ledger_config()
    site = load_site_file(args.site, config=config)
    alias = effective_alias(site, config)
    return {
        "key": site.key,
        "path": str(site.path),
        "schema": 1,
        "site": _all_values(site.site),
        "ssh": _all_values(site.ssh),
        "tables": _all_values(site.tables),
        "alias": alias.value,
        "alias_source": alias.source,
        "sources": site.sources,
    }


def config_show(args: Any) -> dict[str, Any]:
    config = load_ledger_config()
    project = current_project()
    ledger = resolve_ledger(config, getattr(args, "ledger", None), project=project, use_project=project is not None)
    site = load_site_file(args.site, config=config) if args.site else None
    layer = None
    if project is not None:
        raw = tomllib.loads(project_file(project.root).read_text(encoding="utf-8"))
        layer = {key: raw[key] for key in ("project", "defaults", "ledger") if key in raw}
    values = effective_settings(config, site, project=layer)
    if project is not None:
        from rrun.common.config import Setting

        defaults = {"site": project.site, "retrieval_root": project.retrieval_root, "expect": list(project.expect)}
        for key, value in defaults.items():
            values.setdefault("defaults." + key, Setting(value, "default"))
    settings = [
        {"key": key, "value": json_safe(value.value), "source": value.source} for key, value in sorted(values.items())
    ]
    location = {"path": str(ledger.path)}
    if ledger.home != "local":
        home_site = site if args.site == ledger.home else load_site_file(ledger.home, config=config)
        location = {"path": None, "alias": effective_alias(home_site, config).value}
    return {
        "config_dir": str(config.config_dir),
        "state_dir": str(ledger.state_dir),
        "settings": settings,
        "ledger": {
            "name": ledger.name,
            "id": ledger.expected_store_id,
            "home": ledger.home,
            **location,
            "source": ledger.source,
        },
    }


def store_stats(args: Any) -> dict[str, Any]:
    return _result(build_client(args).query("store.stats", {}))


def _entries(client: Client) -> list[dict[str, Any]]:
    entries = []
    for kind, directory in (
        ("held", client.spool.dir),
        ("rejected", client.spool.rejected_dir),
        ("register", client.state_dir / "register"),
    ):
        if not directory.exists():
            continue
        for path in sorted(directory.glob("*.json")):
            value = read_json_object(path)
            request = value.get("request", value)
            entries.append(
                {
                    "kind": kind,
                    "name": path.name,
                    "request_id": request.get("request_id"),
                    "operation": request.get("op"),
                    "time": request.get("observed_at"),
                    "error": value.get("reply", {}).get("error") if kind == "rejected" else None,
                }
            )
    return entries


def _resolve_registration(client: Client, entry: dict[str, Any], reason: str) -> dict[str, Any]:
    name = entry["name"]
    source = client.state_dir / "register" / name
    destination = source.parent / "resolved" / name
    request = read_json_object(source)
    if (
        request.get("op") == "project.register"
        and client.ledger.home != "local"
        and client.ledger.expected_store_id is not None
    ):
        raise ToolError(
            "usage",
            "retry the managed ledger binding to resume its guarded registration",
            exit_class="usage",
            fix=f"rrun ledger init --store-id {client.ledger.expected_store_id}",
        )
    try:
        resolved = read_json_object(destination)
    except FileNotFoundError:
        reply = client.register(entry["operation"], {}, request_id=entry["request_id"])
        refusal = reply.get("error")
        if not isinstance(refusal, dict) or refusal.get("code") != "replay_window_changed":
            return {"name": name, "registration": _result(reply)}
        resolved = {
            "request": request,
            "reason": reason,
            "actor": client.actor,
            "resolved_at": format_time(),
            "refusal": refusal,
        }
        ensure_directory(destination.parent)
        try:
            atomic_json(destination, resolved, replace=False)
        except FileExistsError:
            resolved = read_json_object(destination)

    if resolved.get("request") != request:
        raise LedgerError("internal", "saved registration envelope differs from its resolution")
    fsync_directory(destination.parent)
    source.unlink(missing_ok=True)
    fsync_directory(source.parent)
    return resolved


def repair_spool(args: Any) -> dict[str, Any]:
    client = build_client(args)
    if args.resolve is None:
        if args.reason is not None:
            raise ToolError("usage", "--reason requires --resolve", exit_class="usage")
        return list_result(_entries(client), None)
    if not args.reason or not args.reason.strip():
        raise ToolError("usage", "--resolve requires a nonempty --reason", exit_class="usage")
    name = args.resolve
    with client.write_lock():
        entry = next((item for item in _entries(client) if item["name"] == name), None)
        if entry is None:
            raise LedgerError("spool_entry_not_found", "no spool entry named {!r}".format(name))
        if entry["kind"] == "register":
            return _resolve_registration(client, entry, args.reason)
        return {"name": name, "resolved": client.spool.resolve(name, args.reason, client.actor)}


def repair_diverged(args):
    if not args.accept or not args.reason or not args.reason.strip():
        raise ToolError("usage", "repair diverged requires --accept and a nonempty --reason", exit_class="usage")
    config = load_ledger_config()
    ledger = resolve_ledger(config, getattr(args, "ledger", None))
    if not ledger.in_project:
        raise ToolError("usage", "repair diverged requires an in-project ledger", exit_class="usage")
    handover = Handover(ledger.state_dir)
    try:
        with (
            handover.locked(),
            FileLock(maintenance_lock_path(ledger.path), fcntl.LOCK_EX, nonblocking=True, create_parent=False),
        ):
            if install_marker_path(ledger.path).exists():
                raise LedgerError("maintenance", "store installation needs to be resumed")
            check_conflict(ledger.path)
            database = ledger.path / "store.sqlite3"
            with closing(open_ledger_database(database, ledger.expected_store_id, mode="ro")) as connection:
                connection.row_factory = sqlite3.Row
                connection.execute("BEGIN")
                local_id = client_identity(ledger.state_dir, host_identity())
                return handover.accept(connection, local_id, args.reason.strip(), actor(args.actor))
    except BlockingIOError as exc:
        raise LedgerError("maintenance", "the store is in use") from exc


def repair_replay(args: Any) -> dict[str, Any]:
    client = build_client(args)
    if args.close:
        if not args.reason or not args.reason.strip():
            raise ToolError("usage", "--close requires a nonempty --reason", exit_class="usage")
        return _result(client.close_replay(args.reason))
    if args.reason is not None:
        raise ToolError("usage", "--reason requires --close", exit_class="usage")
    result = replay(client)
    if result["held"] or result["missing_manifests"]:
        raise LedgerError("replay_incomplete", "replay has held writes or missing manifests", result=result)
    if "stopped" in result:
        raise LedgerError("store_unreachable", result["stopped"]["message"], result=result)
    if result["refused"]:
        raise LedgerError("replay_refused", "replay has refused writes", result=result)
    return result
