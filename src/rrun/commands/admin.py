# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Administrative commands and client construction."""

from pathlib import Path
import sys
import tomllib
from dataclasses import asdict
from typing import Any

from rrun.client._files import atomic_json, ensure_directory, fsync_directory, read_json_object
from rrun.client.client import Client, _raise_reply_error
from rrun.client.replay import replay
from rrun.client.transport import InProcessTransport, SSHStoreTransport
from rrun.codes import LedgerError
from rrun.common.actor import current_actor
from rrun.common.config import effective_alias, state_dir
from rrun.common.output import ToolError, list_result
from rrun.common.sites import ABSENT, json_safe
from rrun.sites.config import effective_settings, expanded_store_path, load_ledger_config, store_config
from rrun.sites.project import find_project, init_project, read_project, repository_root, rewrite_project_key
from rrun.sites.tables import list_site_files, load_site_file
from rrun.store.schema import format_time
from rrun.store.serve import serve_main


def actor(flag: str | None) -> dict[str, str]:
    """Convert the caller identity into the store's actor fields."""
    identity = current_actor(flag=flag)
    return {
        ("user" if key == "login" else key): value
        for key, value in identity.items()
        if key != "host" and value is not None
    }


def build_client(args: Any, config: Any = None) -> Client:
    config = load_ledger_config() if config is None else config
    home = config.values["store"]["home"]
    if home == "local":
        transport = InProcessTransport(expanded_store_path(config), config=store_config(config))
    else:
        site = load_site_file(home, config=config)
        transport = SSHStoreTransport(
            effective_alias(site, config).value, login_shell=site.ssh["login_shell"], python=site.ssh["python"]
        )
    return Client(state_dir(), transport, actor(args.actor))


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
    if config.values["store"]["home"] != "local":
        raise LedgerError("store_not_local", "the store home is not local")
    serve_main(sys.stdin, sys.stdout, expanded_store_path(config), config=store_config(config))


def _project(project: Any) -> dict[str, Any]:
    return {**asdict(project), "root": str(project.root), "expect": list(project.expect)}


def project_init(args: Any) -> dict[str, Any]:
    if args.site is not None and not args.site:
        raise ToolError("usage", "--site must not be empty", exit_class="usage")
    try:
        root = repository_root()
    except ValueError as exc:
        raise ToolError("usage", str(exc), exit_class="usage") from exc
    config = load_ledger_config()
    client = build_client(args, config)
    try:
        project = init_project(root, key=args.key, site=args.site)
    except LedgerError as exc:
        if exc.code != "project_exists":
            raise
        project = read_project(root)
        if args.key is not None and args.key != project.key:
            reply = client.query("project.get", {"project_id": project.id})
            if reply.get("ok"):
                raise
            try:
                _result(reply)
            except LedgerError as lookup_error:
                if lookup_error.code != "project_not_found":
                    raise
            project = rewrite_project_key(project, args.key)
    result = {"project": _project(project), "registration": None}
    result["registration"] = _result(
        client.write("project.register", {"project_id": project.id, "key": project.key}), result
    )
    return result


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
    try:
        project = find_project(Path.cwd())
    except LedgerError as exc:
        if exc.code != "project_not_found":
            raise
        project = None
    site = load_site_file(args.site, config=config) if args.site else None
    layer = None
    if project is not None:
        raw = tomllib.loads((project.root / "rrun-project.toml").read_text(encoding="utf-8"))
        layer = {"project": raw["project"], "defaults": raw.get("defaults", {})}
    values = effective_settings(config, site, project=layer)
    if project is not None:
        from rrun.common.config import Setting

        defaults = {"site": project.site, "retrieval_root": project.retrieval_root, "expect": list(project.expect)}
        for key, value in defaults.items():
            values.setdefault("defaults." + key, Setting(value, "default"))
    settings = [
        {"key": key, "value": json_safe(value.value), "source": value.source} for key, value in sorted(values.items())
    ]
    return {"config_dir": str(config.config_dir), "state_dir": str(config.state_dir), "settings": settings}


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
    entry = next((item for item in _entries(client) if item["name"] == name), None)
    if entry is None:
        raise LedgerError("spool_entry_not_found", "no spool entry named {!r}".format(name))
    if entry["kind"] == "register":
        return _resolve_registration(client, entry, args.reason)
    return {"name": name, "resolved": client.spool.resolve(name, args.reason, client.actor)}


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
