# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Build a reviewable submission plan without contacting the destination."""

from rrun.codes import LedgerError
from rrun.commands.admin import _result
from rrun.commands.payload_check import payload_checks


def kind_policy(client, spec):
    """Read the store's effective policy and enforce its expectation requirement."""
    # A read like any other: the store may be on another machine; only the job site is never contacted.
    policy = _result(client.query("kinds.effective", {"kind": spec["kind"]}))
    if policy["expect_required"] and not spec["expect"]:
        raise LedgerError(
            "expect_required",
            f"kind {spec['kind']!r} requires expectations; supply --expect",
            kind=spec["kind"],
        )
    return policy


def _overrides(args):
    from rrun.model.spec import _RESOURCE_KEYS

    names = ("site", "kind", "label", "entrypoint", "expect", "scratch", "cache", "min_free", "resume_from", "replaces")
    names = (*names, "account")
    override = {key: getattr(args, key) for key in names}
    override["with"] = args.with_paths
    override["pins"] = None if args.pins is None else _read_pins(args.pins)
    resource_values = {}
    for item in args.resource or []:
        key, sep, value = item.partition("=")
        if not sep or key not in _RESOURCE_KEYS or not value or key in resource_values:
            raise LedgerError("spec_invalid", f"--resource must name a unique canonical KEY=VALUE: {item!r}")
        if key in {"cpus", "nodes", "tasks", "gpus"}:
            try:
                value = int(value)
            except ValueError as exc:
                raise LedgerError("spec_invalid", f"--resource {key} must be an integer") from exc
        resource_values[key] = value
    for key in ("cpus", "memory", "walltime"):
        value = getattr(args, key)
        if value is not None:
            resource_values[key] = value
    override["resources"] = resource_values
    return override


def _read_pins(path):
    """Read the content of [pins] from a file, which may lie anywhere and need not be committed."""
    import json
    import tomllib
    from pathlib import Path

    file = Path(path)
    loads = {".toml": tomllib.loads, ".json": json.loads}.get(file.suffix.lower())
    if loads is None:
        raise LedgerError("spec_invalid", f"--pins file must end in .toml or .json: {file}")
    try:
        value = loads(file.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise LedgerError("spec_invalid", f"cannot read {file}: {exc}") from exc
    # A JSON null would otherwise count as no --pins at all.
    if not isinstance(value, dict):
        raise LedgerError("spec_invalid", f"--pins file must hold a table: {file}")
    return value


def _read_spec(path, project):
    import tomllib
    from pathlib import Path

    file = Path(path).resolve()
    if not file.is_relative_to(project.root):
        raise LedgerError("spec_invalid", "spec file must be inside the project")
    try:
        return tomllib.loads(file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise LedgerError("spec_invalid", f"cannot read {file}: {exc}") from exc


def _places(site):
    from rrun.common.sites import ABSENT

    storage = site.tables["storage"]
    if storage["resolver"] is not ABSENT:
        return {"status": "unresolved", "root": None, "scratch": None}
    return {"status": "configured", "root": storage["root"], "scratch": storage["scratch"]}


def _default_place(places):
    if "default" in places:
        return "default"
    return next(iter(places)) if len(places) == 1 else None


def _choose_storage(site, spec, places=None, caches=None):
    """Return the names of a run's scratch and cache places, None for the node's own scratch and for no cache.

    A resolver site's places are known only in a session; without them only what the spec names is checked.
    """
    from rrun.common.sites import ABSENT

    named, cache = spec.get("scratch"), spec.get("cache")
    if named == "node":
        if site.tables["capabilities"]["node_scratch"] is ABSENT:
            raise LedgerError("spec_invalid", "scratch 'node' needs the site's capabilities.node_scratch")
        scratch = None
    elif places is None:
        scratch = named
    else:
        if named is not None and named not in places:
            raise LedgerError("spec_invalid", f"scratch place {named!r} is not in site storage.scratch")
        scratch = named or _default_place(places)
        if scratch is None and site.tables["capabilities"]["node_scratch"] is ABSENT:
            if places:
                detail = f"no scratch place is chosen among {', '.join(places)}: "
                detail += "pass --scratch NAME or name a place 'default' in site storage.scratch"
            else:
                detail = "the site has no scratch place and no node scratch: "
                detail += "set site storage.scratch or capabilities.node_scratch"
            raise LedgerError("spec_invalid", detail)
    if caches is not None:
        if cache is not None and cache not in caches:
            raise LedgerError("spec_invalid", f"cache place {cache!r} is not in site storage.cache")
        cache = cache or _default_place(caches)
    chosen = "node" if named == "node" or (places is not None and scratch is None) else scratch
    needs = site.tables["storage"]["needs_min_free"]
    if needs is not ABSENT and chosen in needs and not spec.get("min_free"):
        detail = f"scratch {chosen!r} needs a positive min_free (site storage.needs_min_free)"
        raise LedgerError("spec_invalid", detail)
    return scratch, cache


def _resolve_places(site, session):
    """Ask the site session where storage is, running the site's resolver if it has one."""
    from rrun.common.sites import ABSENT

    storage = site.tables["storage"]
    request = {
        "root": None if storage["root"] is ABSENT else storage["root"],
        "scratch": storage["scratch"],
        "cache": storage["cache"],
        "resolver": None if storage["resolver"] is ABSENT else storage["resolver"],
    }
    return session.request("resolve_storage", request)


def _shared_places(site, session, root, names):
    """Ask the site whether the root and these scratch places, `node` included, can serve every account of the site."""
    from rrun.common.sites import ABSENT

    storage = site.tables["storage"]
    places = {**storage["scratch"], "node": site.tables["capabilities"]["node_scratch"]}
    request = {
        "configured": None if storage["root"] is ABSENT else storage["root"],
        "root": root,
        "scratch": {name: places[name] for name in names if places.get(name, ABSENT) is not ABSENT},
        "accounts": list(site.accounts),
    }
    return session.request("shared_check", request)


def _ledger_run_root(root, ledger):
    """Place project-ledger runs below the site's base root."""
    import posixpath

    from rrun.sites.project import LedgerBinding

    if ledger.expected_store_id is None:
        return root
    binding = LedgerBinding(ledger.name, ledger.expected_store_id)
    return posixpath.join(root, "_ledgers", binding.directory_name)


def _new_submission_client(args, config, project):
    from rrun.commands import admin
    from rrun.commands.ledger import require_choice
    from rrun.commands.reads import _ledger_query
    from rrun.sites.config import resolve_ledger
    from rrun.sites.project import remembered_binding

    selector = getattr(args, "ledger", None)
    valid = ("default",) if project.ledger is None else (project.ledger.name, project.ledger.directory_name)
    if project.ledger is None and selector != "default":
        remembered = remembered_binding(config.state_dir, project)
        if remembered is not None:
            fix = (
                f"pass --ledger {remembered.name} to submit to the remembered ledger, pass --ledger default "
                "to use the default ledger, run rrun ledger init --default if the project now uses the central "
                "ledger, or run rrun ledger unbind if the project has been unbound elsewhere"
            )
            if selector not in (remembered.name, remembered.directory_name):
                message = f"this checkout predates binding to {remembered.directory_name}"
                if project.default_ledger:
                    message = (
                        "this checkout chooses the central ledger, but this workstation last saw the project "
                        f"bound to {remembered.directory_name}"
                    )
                raise LedgerError("project_bound", message, fix=fix)
            ledger = resolve_ledger(config, project=project, binding=remembered)
            try:
                query = _ledger_query(config, ledger, admin.actor(args.actor), existing_only=True)
                registration = query("project.get", {"project_id": project.id})
            except LedgerError as exc:
                if exc.code != "project_not_found":
                    raise
                raise LedgerError(
                    "project_bound", f"ledger {remembered.directory_name} does not hold this project", fix=fix
                )
            if registration["key"] != project.key:
                raise LedgerError(
                    "project_bound",
                    f"ledger {remembered.directory_name} registered this project under key {registration['key']!r}",
                    fix=fix,
                )
            return admin.build_client(args, config, ledger)
        require_choice(config, project)
    if selector is not None and selector not in valid:
        raise LedgerError(
            "project_bound",
            f"a new run of this project uses ledger {valid[0]!r}; the flag selects {selector!r}",
            fix=f"submit without --ledger or pass --ledger {valid[0]}",
        )
    return admin.build_client(args, config, resolve_ledger(config, selector, project=project))


def plan(args, *, submission_client=None, submission_project=None):
    """Resolve and check a plan; do not open a destination site session."""
    import importlib
    from pathlib import Path
    import tempfile

    from rrun.commands import admin
    from rrun.common.sites import ABSENT
    from rrun.drivers.base import load_driver
    from rrun.model.spec import canonical_json, resolve_spec
    from rrun.mover.snapshot import build_snapshot
    from rrun.sites.config import load_ledger_config
    from rrun.sites.project import expand_run_handle, find_project
    from rrun.sites.tables import load_site_file

    if not args.dry_run:
        return execute(args)
    if args.resume:
        raise LedgerError("spec_invalid", "--dry-run cannot be combined with --resume")
    if getattr(args, "takeover", None) is not None:
        raise LedgerError("transfer_takeover_invalid", "--takeover requires --resume")
    if not args.spec:
        raise LedgerError("spec_invalid", "submit --dry-run requires a spec file")
    project = submission_project if submission_project is not None else find_project(Path.cwd())
    raw = _read_spec(args.spec, project)
    defaults = {name: getattr(project, name) for name in ("site", "scratch", "cache", "min_free")}
    defaults["expect"] = list(project.expect)
    override = _overrides(args)
    preliminary = resolve_spec(raw, defaults=defaults, overrides=override)
    config = load_ledger_config()
    account = preliminary.get("account")
    site = load_site_file(preliminary["site"], config=config, account=account)
    site_defaults = {k: v for k, v in site.tables["submit"]["defaults"].items() if v is not ABSENT}
    spec = resolve_spec(
        raw, defaults=defaults, overrides=override, site_defaults=site_defaults, site_env=site.tables["env"]
    )
    places = _places(site)
    if places["status"] == "configured":
        _choose_storage(site, spec, places["scratch"], site.tables["storage"]["cache"])
    else:
        _choose_storage(site, spec)
    driver_class = load_driver(site.tables["scheduler"]["driver"])
    module = importlib.import_module(driver_class.__module__)
    render = getattr(module, "render_submit", None)
    if not callable(render):
        raise LedgerError(
            "driver_capability_missing", f"driver {driver_class.name!r} does not supply submission rendering"
        )
    if submission_client is None:
        client = _new_submission_client(args, config, project)
    else:
        client = submission_client
        home = client.ledger.home
        upgrade_target = "this machine" if home == "local" else f"the store's home machine ({home})"
        client.require_operation_version("run.register", 2, upgrade_target=upgrade_target)
    if "replaces" in spec:
        # The ledger keeps the full ID: a label or @last would name another run later.
        values = {"handle": expand_run_handle(spec["replaces"]), "project_id": project.id}
        spec["replaces"] = _result(client.query("run.resolve", values))["run"]["run_id"]
    policy = kind_policy(client, spec)
    roots = []
    if places["status"] == "configured":
        places["root"] = _ledger_run_root(places["root"], client.ledger)
        roots = [places["root"], *places["scratch"].values()]
    with tempfile.TemporaryDirectory(prefix="rrun-submit-") as temporary:
        snapshot = build_snapshot(project.root, spec["with"], temporary)
        findings = payload_checks(
            snapshot, [job["entrypoint"] for job in spec["job"]], roots, args.waive or [], admin.actor(args.actor)
        )
        jobs = []
        arrays = {job["name"]: "array" in job for job in spec["job"]}
        for job in spec["job"]:
            script = "{run_dir}/job." + job["name"] + ".sh"
            planned_job = {**job, "dependency_arrays": {name: arrays[name] for name in job["after"]}}
            rendered = render(planned_job, run_id="{run_id}", run_dir="{run_dir}", script=script)
            jobs.append({**planned_job, **rendered})
        result = {
            "spec": spec,
            "spec_text": canonical_json(spec),
            "project": {"id": project.id, "key": project.key},
            "site": site.key,
            "driver": driver_class.name,
            "storage": places,
            "kind_policy": policy,
            "jobs": jobs,
            "findings": findings,
            "snapshot": {
                "digest": snapshot.digest,
                "directory_name": snapshot.directory_name,
                "repositories": [list(x) for x in snapshot.repositories],
            },
        }
    if any(not item["waived"] for item in findings):
        raise LedgerError("payload_findings", "payload checks found unwaived findings", result=result)
    return result


def render_plan(result):
    """Render a dry-run plan or a completed submission."""
    if "wait_command" in result:
        from rrun.common.output import render_result

        return render_result(result)
    import json
    import shlex

    lines = [
        f"Project: {result['project']['key']}",
        f"Site: {result['site']} ({result['driver']})",
        "Storage: " + json.dumps(result["storage"], sort_keys=True),
        "Spec: " + result["spec_text"],
        "Kind policy: " + json.dumps(result["kind_policy"], sort_keys=True),
    ]
    for job in result["jobs"]:
        lines.extend(
            [
                "",
                f"Job: {job['name']}",
                "Resources: " + json.dumps(job["resources"], sort_keys=True),
                "Dependencies: " + json.dumps(job["after"], sort_keys=True),
                *job["directives"],
                "Submit: " + shlex.join(job["argv"]),
            ]
        )
    lines.extend(
        [
            "",
            "Findings: " + json.dumps(result["findings"], sort_keys=True),
            "Snapshot: " + json.dumps(result["snapshot"], sort_keys=True),
        ]
    )
    return "\n".join(lines)


def add_commands(commands, options):
    parser = commands.add_parser(
        "submit", help="Plan or submit a run", epilog="rrun submit run.toml --dry-run\nrrun submit run.toml"
    )
    options(parser)
    parser.add_argument("spec", nargs="?", help="spec file inside the project")
    parser.add_argument("--dry-run", action="store_true", help="print the plan; do not contact the site")
    parser.add_argument("--resume", metavar="RUN", help="finish an interrupted submission")
    parser.add_argument("--yes-large", action="store_true", help="approve a transfer above its confirmation size")
    parser.add_argument("--takeover", metavar="REASON", help="with --resume, take over another client's transfer")
    parser.add_argument("--pins", metavar="FILE", help="TOML or JSON file in place of the spec's [pins]")
    parser.add_argument("--replaces", metavar="RUN", help="earlier run that this one stands in for")
    for flag, metavar, text in (
        ("site", "KEY", "key of the site file"),
        ("kind", None, "production, validation, probe or your own kind"),
        ("label", None, "name to select the run by"),
        ("entrypoint", "PATH", "program of every job, within the snapshot"),
        ("scratch", "NAME", "scratch place, or node for the node's own disk"),
        ("resume-from", "RUN", "run whose checkpoint/ this run reads"),
        ("memory", "SIZE", "memory of every job, such as 8G"),
        ("walltime", "TIME", "time limit of every job, such as 02:00:00"),
    ):
        parser.add_argument("--" + flag, metavar=metavar, help=text)
    parser.add_argument("--account", help="one of the site's [[account]] accounts")
    parser.add_argument("--cache", metavar="NAME", help="cache place, given to the payload as DIR_CACHE")
    parser.add_argument("--min-free", metavar="SIZE", help="free scratch needed at start, such as 200G")
    parser.add_argument("--cpus", metavar="N", type=int, help="CPUs of each task of every job")
    parser.add_argument(
        "--with", metavar="PATH", dest="with_paths", action="append", help="another repository to snapshot; repeatable"
    )
    parser.add_argument("--expect", metavar="PATTERN", action="append", help="file the run must leave; repeatable")
    parser.add_argument(
        "--resource", metavar="KEY=VALUE", action="append", help="a job resource, such as gpus=1; repeatable"
    )
    parser.add_argument(
        "--waive", metavar="CHECK[:PATH]=REASON", action="append", help="accept a payload check finding; repeatable"
    )
    parser.set_defaults(handler=plan, renderer=render_plan)


def _job_plan(spec, seal_resources, driver_name):
    """Freeze the planned job order, including any independent seal job."""
    from rrun.model.spec import resources
    from rrun.common.sites import ABSENT

    jobs = [dict(job, role="payload") for job in spec["job"]]
    inline = len(jobs) == 1 and "array" not in jobs[0]
    if not inline:
        if driver_name == "direct":
            raise LedgerError("driver_capability_missing", "direct cannot schedule a dependent seal job")
        name = "seal"
        if name in {job["name"] for job in jobs}:
            name = "rrun-seal"
        if name in {job["name"] for job in jobs}:
            raise LedgerError("spec_invalid", "both reserved seal names are already used")
        raw = {k: v for k, v in seal_resources.items() if v is not ABSENT}
        jobs.append(
            {
                "name": name,
                "role": "seal",
                "after": {job["name"]: "any" for job in jobs},
                "resources": resources(raw, "seal.job"),
            }
        )
    return jobs, inline


def _store_jobs(jobs):
    return [
        {
            "name": j["name"],
            "role": j["role"],
            "array": j.get("array"),
            "after": j["after"],
            "resources": j["resources"],
        }
        for j in jobs
    ]


def _snapshot_fields(snapshot):
    return {
        "digest": snapshot.digest,
        "directory_name": snapshot.directory_name,
        "anchor_commit": snapshot.anchor_commit,
        "repositories": [list(r) for r in snapshot.repositories],
        "file_count": snapshot.file_count,
        "byte_total": snapshot.byte_total,
    }


def _frozen_jobs(resolved):
    """Reconstitute planned jobs from the stored spec and relational data."""
    import json

    spec = json.loads(resolved["submission"]["spec_text"])
    spec_jobs = {j["name"]: j for j in spec["job"]}
    dependencies = resolved["submission"]["dependencies"]
    jobs = []
    for item in resolved["jobs"]:
        name = item["job_name"]
        after = {d["after_job_name"]: d["condition"] for d in dependencies if d["job_name"] == name}
        resources = {}
        for resource in item["resources"]:
            k, v = resource["canonical_key"], resource["requested_value"]
            resources[k] = int(v) if k in {"cpus", "memory", "walltime", "nodes", "tasks", "gpus"} else v
        source = spec_jobs.get(name, {})
        job = {**source, "name": name, "role": item["role"], "after": after, "resources": resources}
        if item["array_spec"] is not None:
            job["array"] = item["array_spec"]
        jobs.append(job)
    return spec, jobs


def _run_record(resolved, spec, snapshot_dir):
    """The text of $DIR_RUN/run.json, built from what the ledger holds, so that a resume writes the same bytes."""
    import json

    run, project = resolved["run"], resolved["project_key"]
    record = {
        "schema": 1,
        "run_id": run["run_id"],
        "project": project,
        "label": run["label"],
        "kind": run["kind"],
        "site": run["site_key"],
        "account": run["account"],
        "registered_at": run["registered_at"],
        "repositories": [
            {
                "role": "entry" if item["layout_path"] == project else "with",
                "key": item["layout_path"].rsplit("/", 1)[-1],
                "commit": item["commit_id"],
                "path": item["layout_path"],
            }
            for item in resolved["submission"]["repositories"]
        ],
        "snapshot": {"directory": snapshot_dir, "digest": run["snapshot_digest"]},
        "replaces": spec.get("replaces"),
        "pins": spec.get("pins", {}),
        "spec": spec,
    }
    return json.dumps(record, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def _get_run(client, handle):
    from rrun.commands.admin import _result
    from rrun.sites.project import expand_run_handle

    return _result(client.query("run.submission", {"handle": expand_run_handle(handle), "project_id": None}))


def _registration(client, site, planned, project):
    import tempfile
    from datetime import datetime, timezone
    import secrets

    from rrun.commands.admin import _result
    from rrun.common.checkpoints import checkpoint
    from rrun.endpoint import manifest
    from rrun.model.ids import make_run_id
    from rrun.mover.snapshot import build_snapshot
    from rrun.sites.project import find_project

    spec = planned["spec"]
    driver = planned["driver"]
    jobs, _ = _job_plan(spec, site.tables["seal"]["job"], driver)
    run_id = make_run_id(project.key, datetime.now(timezone.utc))
    with tempfile.TemporaryDirectory(prefix="rrun-submit-") as temporary:
        snapshot = build_snapshot(project.root, spec["with"], temporary)
        if snapshot.digest != planned["snapshot"]["digest"]:
            raise LedgerError("snapshot_changed", "snapshot changed after the submission plan was checked")
        if find_project(project.root) != project:
            raise LedgerError("snapshot_changed", "the project file changed after the submission ledger was selected")
        _result(client.upload_manifest(manifest.encode_manifest(snapshot.manifest), role="snapshot"))
        token = secrets.token_hex(16)
        fields = {
            "run_id": run_id,
            "project_id": project.id,
            "site": site.key,
            "kind": spec["kind"],
            "label": spec.get("label"),
            "entrypoint": spec["entrypoint"],
            "policy": {
                k: planned["kind_policy"][k] for k in ("expect_required", "suggest_clean_after_days", "record_days")
            },
            "spec_text": planned["spec_text"],
            "expect": spec["expect"],
            "jobs": _store_jobs(jobs),
            "findings": planned["findings"],
            "snapshot": _snapshot_fields(snapshot),
            "hostnames": site.site["hostnames"],
            "token": token,
        }
        reply = client.register("run.register", fields)
        # The reason is looked up only after a refusal, so an ordinary submission makes no extra call.
        if (reply.get("error") or {}).get("code") == "dependency_missing" and client.ledger.name == "default":
            found = client.query("project.get", {"project_id": project.id})
            if (found.get("error") or {}).get("code") == "project_not_found":
                raise LedgerError(
                    "project_not_found",
                    f"project {project.key!r} is not registered in this central ledger",
                    fix="rrun ledger init --default",
                )
        _result(reply)
    checkpoint("submit.registered")
    return _get_run(client, run_id)


def check_direct_host(driver, run, session):
    """Refuse to start a direct job on another host than the recorded one, the only host that is asked about it."""
    host = session.hello["host"]
    if driver.name == "direct" and run["host_seen"] and host != run["host_seen"]:
        raise LedgerError(
            "submit_identity_changed",
            f"this session is on host {host!r}, but the direct jobs of this run belong to host {run['host_seen']!r}",
            fix=f"connect to host {run['host_seen']}",
        )


def _stage(client, site, session, resolved, spec):
    import os

    from rrun.commands.admin import _result
    from rrun.endpoint.launcher import RUN_SCRATCH, run_scratch
    from rrun.endpoint.layout import run_path

    run = resolved["run"]
    if run["launch_state"] != "registered":
        if session.hello["user"] != run["account"]:
            raise LedgerError("submit_identity_changed", "site account differs from the account frozen for this run")
        return resolved
    places = _resolve_places(site, session)
    root = _ledger_run_root(places["root"], client.ledger)
    scratch, _ = _choose_storage(site, spec, places["scratch"], places.get("cache", {}))
    if site.accounts:
        problems = _shared_places(site, session, places["root"], [scratch or "node"])
        for name, problem in [(None, problems["root"]), *problems["scratch"].items()]:
            if problem is not None:
                message = problem if name is None else f"scratch place {name!r} {problem}"
                raise LedgerError("storage_resolution_failed", message)
    source = None
    if (handle := spec.get("resume_from")) is not None:
        try:
            source = _get_run(client, handle)["run"]["run_id"]
        except LedgerError as exc:
            if exc.code != "run_not_found":
                raise
            raise LedgerError(
                "checkpoint_unavailable",
                f"checkpoint source {handle!r} is unavailable in ledger {client.ledger.name!r}",
                handle=handle,
            ) from exc
    project, runname = run["run_id"].split("/")
    directory = run_path(root, project, runname)
    # Registered by the folder directly above this run's attempts, the only one that cleanup will accept.
    parents = {
        name: run_scratch(directory) if path == RUN_SCRATCH else os.path.join(path, project)
        for name, path in places["scratch"].items()
    }
    fields = {
        "run_id": run["run_id"],
        "account": session.hello["user"],
        "host_seen": session.hello["host"],
        "run_root": root,
        "run_directory": directory,
        "scratch_place": scratch,
        "storage_places": parents,
        "checkpoint_run_id": source,
    }
    _result(client.write("run.staged", fields))
    return _get_run(client, run["run_id"])


def _place(client, site, config, session, resolved, args):
    import shutil
    import tempfile
    from pathlib import Path

    from rrun.mover import publication
    from rrun.mover.base import select_mover
    from rrun.mover.builtin import place_snapshot
    from rrun.mover.transfer import Transfer
    from rrun.sites.project import find_project

    run = resolved["run"]
    if run["snapshot_mover"]:
        placement = resolved["submission"]["placement"]
        return None if placement is None else placement["reused"], None
    project = find_project(Path.cwd())
    if project.id != run["project_id"]:
        raise LedgerError("snapshot_changed", "resume must run from a checkout of the same project")
    size = resolved["submission"]["snapshot"]["byte_total"]
    mover = select_mover(size, site, config)
    store_id = _result(client.query("store.hello", {}))["store_id"]
    if mover == "transfer":
        transfer = Transfer(client, config)
        workspace = client.state_dir / "snapshot-transfers" / client.client_id / run["intent_token_id"]
        snapshot = _transfer_snapshot_source(project, resolved, workspace)
        try:
            result = publication.place_snapshot(
                transfer,
                site=site,
                session=session,
                resolved=resolved,
                snapshot=snapshot,
                store_id=store_id,
                yes_large=getattr(args, "yes_large", False),
                takeover=getattr(args, "takeover", None),
            )
        except LedgerError as exc:
            if exc.code in ("transfer_verification_failed", "transfer_elsewhere"):
                shutil.rmtree(workspace)
            raise
        transfer.finalize(result["ledger_request_id"], result["outcome"])
        shutil.rmtree(workspace)
    else:
        with tempfile.TemporaryDirectory(prefix="rrun-submit-") as temporary:
            snapshot = _restore_snapshot(project, resolved, temporary)
            result = place_snapshot(
                snapshot,
                site=site,
                config=config,
                session=session,
                root=run["run_root"],
                store_id=store_id,
                project=resolved["project_key"],
                token=run["intent_token_id"],
                size_checked=True,
            )
    reused = result["status"] == "reused"
    _result(
        client.write(
            "run.placed",
            {
                "run_id": run["run_id"],
                "mover": mover,
                "transfer_attempt_id": result.get("attempt"),
                "store_id": store_id,
                "reused": reused,
            },
        )
    )
    return reused, result.get("cleanup_error")


def _transfer_snapshot_source(project, resolved, workspace):
    """Keep the source path and frozen manifest available across transfer resumes."""
    import os
    from pathlib import Path
    import tempfile

    from rrun.client._files import ensure_directory
    from rrun.endpoint import manifest, stage

    if not workspace.exists():
        ensure_directory(workspace.parent)
        with tempfile.TemporaryDirectory(prefix=".snapshot-", dir=workspace.parent) as temporary:
            directory = Path(temporary)
            snapshot = _restore_snapshot(project, resolved, directory)
            # The transfer command compares modes, and a later copy may come from a workstation with another umask.
            for folder, _, _ in os.walk(snapshot.root):
                os.chmod(folder, 0o755)
            (directory / "manifest.jsonl.gz").write_bytes(manifest.encode_manifest(snapshot.manifest))
            try:
                stage._rename_no_replace(str(directory), str(workspace))
            except FileExistsError:
                pass
    try:
        entries = manifest.decode_manifest((workspace / "manifest.jsonl.gz").read_bytes())
    except (OSError, manifest.EndpointManifestError) as exc:
        raise LedgerError("snapshot_changed", "cannot read the staged snapshot manifest") from exc
    return _snapshot_tree(project, resolved, workspace / "TREE", entries)


def _restore_snapshot(project, resolved, destination):
    """Rebuild the registered tree from immutable commits even if HEAD has moved."""
    import os
    from pathlib import Path
    import subprocess
    import tempfile

    from rrun.model.manifest import build_manifest
    from rrun.mover.snapshot import _git, _root, _safe_extract

    anchor = _root(project.root)
    raw = _git(anchor, "worktree", "list", "--porcelain", "-z").stdout.split(b"\0")
    main = Path(os.fsdecode(raw[0][len(b"worktree ") :])).resolve()
    parent = main.parent
    tree = Path(destination) / "TREE"
    tree.mkdir()
    repositories = [(item["layout_path"], item["commit_id"]) for item in resolved["submission"]["repositories"]]
    for layout, commit in repositories:
        repo = anchor if layout == project.key else (parent / layout).resolve()
        if layout != project.key and (not repo.is_relative_to(parent) or repo == parent):
            raise LedgerError("snapshot_changed", "registered repository is outside the project checkout parent")
        if not repo.is_dir() or _root(repo) != repo:
            raise LedgerError("snapshot_changed", "registered repository is unavailable: " + str(repo))
        target = tree / layout
        target.mkdir(parents=True)
        with tempfile.TemporaryFile(dir=destination) as archive:
            environment = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
            environment.update(
                LC_ALL="C", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_PAGER="cat", PAGER="cat"
            )
            result = subprocess.run(
                ["git", "archive", "--format=tar", commit],
                cwd=repo,
                env=environment,
                stdout=archive,
                stderr=subprocess.PIPE,
            )
            if result.returncode:
                raise LedgerError("snapshot_changed", "registered commit is unavailable in " + str(repo))
            archive.seek(0)
            _safe_extract(archive, target, tree)
    return _snapshot_tree(project, resolved, tree, build_manifest(tree))


def _snapshot_tree(project, resolved, tree, entries):
    from rrun.model.manifest import manifest_digest
    from rrun.mover.snapshot import SnapshotTree

    digest = manifest_digest(entries)
    saved = resolved["submission"]["snapshot"]
    if digest != resolved["run"]["snapshot_digest"] or len(entries) != saved["file_count"]:
        raise LedgerError("snapshot_changed", "rebuilt tree does not match the registered snapshot")
    repositories = tuple((item["layout_path"], item["commit_id"]) for item in resolved["submission"]["repositories"])
    return SnapshotTree(
        tree,
        project.key,
        entries,
        digest,
        # The folder may be named for an earlier run's commit; the commits are this run's.
        saved["directory_name"],
        dict(repositories)[project.key],
        repositories,
        len(entries),
        sum(item["size"] for item in entries if item["type"] == "file"),
    )


def _launch(client, site, session, resolved, spec, jobs, driver):
    import hashlib
    import importlib
    import os
    from pathlib import Path

    from rrun.commands.admin import _result
    from rrun.common.checkpoints import checkpoint
    from rrun.common.sites import ABSENT
    from rrun.endpoint.launcher import REVIEW_MARGIN, run_scratch
    from rrun.endpoint.layout import snapshot_path
    from rrun.launcher.headers import header, seal_header

    run = resolved["run"]
    run_id, directory = run["run_id"], run["run_directory"]
    snapshot = resolved["submission"]["snapshot"]
    snapshot_dir = snapshot_path(run["run_root"], resolved["project_key"], snapshot["directory_name"])
    record = {
        "run_id": run_id,
        "snapshot_directory": snapshot_dir,
        "snapshot_digest": run["snapshot_digest"],
        "spec_digest": hashlib.sha256(resolved["submission"]["spec_text"].encode()).hexdigest(),
        "store_id": _result(client.query("store.hello", {}))["store_id"],
        "created_at": run["registered_at"],
    }
    existing = session.request("read_launch", {"run_id": run_id, "run_dir": directory})
    if existing["exists"]:
        if existing["record"] != record:
            raise LedgerError("run_directory_exists", "static launch record differs from the registered run")
        if existing["launch"]["driver"] != driver.name or (
            existing["intent"] and existing["intent"]["driver"] != driver.name
        ):
            raise LedgerError("submit_driver_changed", "current scheduler driver differs from the frozen launch")
        if existing["launch"]["dir_run"] != directory or existing["launch"]["dir_snapshot"] != os.path.join(
            snapshot_dir, resolved["project_key"]
        ):
            raise LedgerError("run_directory_exists", "frozen launch paths differ from the registered run")
        _result(client.write("run.rundir", {"run_id": run_id}))
        return existing
    source = resolved["submission"]["checkpoint_run_ids"]
    resume_dir = None
    if source:
        previous = _get_run(client, source[0])["run"]
        resume_dir = os.path.join(previous["run_directory"], "checkpoint")
    key = resolved["project_key"]
    capabilities, storage = site.tables["capabilities"], site.tables["storage"]
    places = {item["name"]: item["absolute_path"] for item in resolved["storage_places"]}
    parent = places.get(run["scratch_place"])
    if parent == run_scratch(directory):
        kind, place = "run", parent
    elif parent:
        # A run that 0.2.0 staged has the bare place registered.
        kind, place = "place", os.path.dirname(parent) if os.path.basename(parent) == key else parent
    else:
        node = capabilities["node_scratch"]
        if node is ABSENT:
            raise LedgerError("spec_invalid", "the site must provide a scratch place or node scratch")
        request = {"root": "/", "scratch": {"node": node}, "resolver": None}
        kind, place = "node", session.request("resolve_storage", request)["scratch"]["node"]
        parent = os.path.join(place, key)
    dir_cache = None
    if storage["cache"] or storage["resolver"] is not ABSENT or "cache" in spec:
        caches = _resolve_places(site, session).get("cache", {})
        cache = _choose_storage(site, spec, caches=caches)[1]
        if cache is not None:
            dir_cache = os.path.join(caches[cache], key)
    quota = capabilities["quota_free_command"]
    owner = None
    if storage["machine"] is not ABSENT:
        actor = client.actor
        known = actor.get("tool") and actor.get("session")
        label = spec.get("label")
        walltime = max((j["resources"].get("walltime", 0) for j in jobs if j["role"] == "payload"), default=0)
        owner = {
            "machine": storage["machine"],
            "account": run["account"],
            "owner": "{}:{}".format(actor["tool"], actor["session"]) if known else "manual:" + actor["user"],
            "project": key,
            "purpose": "rrun " + run_id + (f" ({label})" if label else ""),
            "review_after_seconds": walltime + REVIEW_MARGIN,
        }
    python = session.request("resolve_program", {"python": site.ssh["python"]})["python"]
    import math

    term_wait = getattr(driver, "term_wait_seconds", None)
    if (
        isinstance(term_wait, bool)
        or not isinstance(term_wait, (int, float))
        or not math.isfinite(term_wait)
        or term_wait < 0
    ):
        raise LedgerError("driver_capability_missing", "submitting driver must declare a valid term_wait_seconds")
    inline = len(jobs) == 1 and jobs[0]["role"] == "payload" and "array" not in jobs[0]
    launch = {
        "schema": 2,
        "run_id": run_id,
        "driver": driver.name,
        "dir_run": directory,
        "dir_snapshot": os.path.join(snapshot_dir, resolved["project_key"]),
        "dir_output": os.path.join(directory, "output"),
        "dir_checkpoint": os.path.join(directory, "checkpoint"),
        "dir_resume_checkpoint": resume_dir,
        # From the registered spec, so a site file edited since then changes nothing.
        "env": spec.get("env", {}),
        "scratch": {
            "kind": kind,
            "place": place,
            "parent": parent,
            "min_free_bytes": spec.get("min_free") or None,
            # An account's quota does not apply to a node's own disk.
            "quota_free_command": None if quota is ABSENT or kind == "node" else quota,
            "owner": owner,
        },
        "dir_cache": dir_cache,
        "shared_group": bool(site.accounts),
        "process_tracking": site.tables["capabilities"]["process_tracking"],
        "term_wait_seconds": term_wait,
        "inline_seal": inline,
        "expect": spec["expect"],
        "jobs": {
            j["name"]: {
                "entrypoint": j["entrypoint"],
                "args": j["args"],
                "cpus": j["resources"].get("cpus", 1),
                "array": "array" in j,
            }
            for j in jobs
            if j["role"] == "payload"
        },
    }
    endpoint = importlib.import_module("rrun.endpoint")
    module_dir = Path(endpoint.__file__).parent
    files = {
        name: (module_dir / name).read_text(encoding="utf-8") for name in ("launcher.py", "seal.py", "manifest.py")
    }
    files["run.json"] = _run_record(resolved, spec, snapshot_dir)
    renderer = getattr(importlib.import_module(driver.__class__.__module__), "render_submit")
    arrays = {j["name"]: "array" in j for j in jobs}
    for job in jobs:
        name = job["name"]
        script = os.path.join(directory, "job." + name + ".sh")
        rendered = renderer(
            {**job, "dependency_arrays": {name: arrays[name] for name in job["after"]}},
            run_id=run_id,
            run_dir=directory,
            script=script,
        )
        generate = seal_header if job["role"] == "seal" else header
        files["job." + name + ".sh"] = generate(
            driver.name, python=python, run_dir=directory, job_name=name, directives=rendered["directives"]
        )
    session.request(
        "prepare_run",
        {"run_dir": directory, "record": record, "launch": launch, "files": files, "token": run["intent_token_id"]},
    )
    _result(client.write("run.rundir", {"run_id": run_id}))
    checkpoint("submit.rundir")
    return {"exists": True, "record": record, "launch": launch, "intent": None}


def _intent(session, resolved, jobs, driver, launch):
    import hashlib
    import importlib
    import os

    from rrun.common.checkpoints import checkpoint

    run = resolved["run"]
    existing = launch["intent"]
    if existing is not None:
        if (
            existing["token"] != run["intent_token_id"]
            or existing["run_id"] != run["run_id"]
            or existing["driver"] != driver.name
            or not isinstance(existing.get("jobs"), list)
            or len(existing["jobs"]) != len(jobs)
        ):
            raise LedgerError("submit_intent_conflict", "frozen submission intent does not match this run")
        for intent_job, planned in zip(existing["jobs"], jobs):
            if (
                intent_job.get("name") != planned["name"]
                or intent_job.get("after") != planned["after"]
                or intent_job.get("array") != ("array" in planned)
                or intent_job.get("allocation") != planned["resources"]
                or intent_job.get("user") != run["account"]
            ):
                raise LedgerError("submit_intent_conflict", "frozen intent jobs differ from the registered plan")
        return existing
    arrays = {j["name"]: "array" in j for j in jobs}
    renderer = getattr(importlib.import_module(driver.__class__.__module__), "render_submit")
    planned = []
    for job in jobs:
        name = job["name"]
        script = os.path.join(run["run_directory"], "job." + name + ".sh")
        rendered = renderer(
            {**job, "dependency_arrays": {n: arrays[n] for n in job["after"]}},
            run_id=run["run_id"],
            run_dir=run["run_directory"],
            script=script,
        )
        direct_id = (
            "direct-" + hashlib.sha256((run["run_id"] + ":" + name).encode()).hexdigest()[:12]
            if driver.name == "direct"
            else None
        )
        planned.append(
            {
                "name": name,
                "argv": rendered["argv"],
                "after": job["after"],
                "array": arrays[name],
                "user": run["account"],
                "since": run["registered_at"][:19],
                "direct_job_id": direct_id,
                "allocation": job["resources"],
            }
        )
    intent = {"run_id": run["run_id"], "token": run["intent_token_id"], "driver": driver.name, "jobs": planned}
    session.request("write_intent", {"run_dir": run["run_directory"], "intent": intent})
    checkpoint("submit.intent")
    return intent


def _receipts(run_id, driver, intent, reply):
    return [
        {
            "name": job["name"],
            "id": reply["ids"][job["name"]],
            "visible_id": "rrun-" + job["direct_job_id"] + ".service"
            if driver.name == "direct"
            else run_id + ":" + job["name"],
            "allocation": reply["allocations"][job["name"]],
        }
        for job in intent["jobs"]
        if job["name"] in reply["ids"]
    ]


def _report_result(run, jobs, receipts, allocations, reused, snapshot, observed_at, watch, ledger):
    command = "rrun"
    if ledger.expected_store_id is not None:
        command += f" --ledger {ledger.name}-{ledger.expected_store_id}"
    elif ledger.source == "flag":
        command += " --ledger default"
    return {
        "run_id": run["run_id"],
        "observed_at": observed_at,
        "run_directory": run["run_directory"],
        "snapshot": {"digest": run["snapshot_digest"], "directory_name": snapshot["directory_name"], "reused": reused},
        "jobs": [
            {"name": j["name"], "id": receipts[j["name"]], "allocation": allocations[j["name"]]}
            for j in jobs
            if j["role"] == "payload"
        ],
        "seal_job": next(
            (
                {"name": j["name"], "id": receipts[j["name"]], "allocation": allocations[j["name"]]}
                for j in jobs
                if j["role"] == "seal"
            ),
            None,
        ),
        "watch_id": watch,
        "wait_command": command + " wait " + run["run_id"],
    }


def execute(args):
    """Execute a new plan or reconcile an existing run without duplicate jobs."""
    import argparse
    from pathlib import Path
    import rrun.endpoint as endpoint

    from rrun.commands import admin
    from rrun.commands.reads import action_run
    from rrun.common.checkpoints import checkpoint
    from rrun.common.output import ToolError
    from rrun.common.session import endpoint_modules, host_matches, open_site_session
    from rrun.drivers.base import load_driver
    from rrun.sites.config import load_ledger_config
    from rrun.sites.project import find_project
    from rrun.sites.tables import load_site_file

    config = load_ledger_config()
    takeover = getattr(args, "takeover", None)
    if takeover is not None and (not args.resume or not takeover.strip()):
        raise LedgerError("transfer_takeover_invalid", "--takeover requires --resume and a nonempty reason")
    if args.resume:
        client = admin.build_client(args, config)
        if args.spec or any(
            getattr(args, key)
            for key in (
                "site",
                "kind",
                "label",
                "entrypoint",
                "scratch",
                "cache",
                "min_free",
                "resume_from",
                "memory",
                "walltime",
                "cpus",
                "with_paths",
                "expect",
                "resource",
                "waive",
                "pins",
                "replaces",
                "account",
            )
        ):
            raise LedgerError("spec_invalid", "submit --resume takes only the run handle")
        resolved = action_run(client, args.resume, operation="run.submission", config=config)
    else:
        if not args.spec:
            raise LedgerError("spec_invalid", "submit requires a spec file")
        project = find_project(Path.cwd())
        client = _new_submission_client(args, config, project)
        plan_args = argparse.Namespace(**vars(args))
        plan_args.dry_run = True
        planned = plan(plan_args, submission_client=client, submission_project=project)
        site = load_site_file(planned["site"], config=config, account=planned["spec"].get("account"))
        resolved = _registration(client, site, planned, project)
    run = resolved["run"]
    spec, jobs = _frozen_jobs(resolved)
    if run["launch_state"] == "submitted":
        ids = {job["job_name"]: job["scheduler_job_id"] for job in resolved["jobs"]}
        prior = resolved["submission"]["result"]
        placement = resolved["submission"]["placement"]
        numeric = {"cpus", "memory", "walltime", "nodes", "tasks", "gpus"}
        allocations = (
            {item["name"]: item["allocation"] for item in prior["jobs"]}
            if prior is not None
            else {
                job["job_name"]: {
                    row["canonical_key"]: (
                        int(row["accepted_value"])
                        if row["accepted_value"] is not None
                        and row["canonical_key"] in numeric
                        and row["accepted_value"].isdigit()
                        else row["accepted_value"]
                    )
                    for row in job["resources"]
                }
                for job in resolved["jobs"]
            }
        )
        return _report_result(
            run,
            jobs,
            ids,
            allocations,
            None if placement is None else placement["reused"],
            resolved["submission"]["snapshot"],
            resolved["jobs"][0]["submitted_at"],
            None if prior is None else prior["watch_id"],
            client.ledger,
        )
    if run["launch_state"] not in ("registered", "staged", "submit_unknown"):
        raise LedgerError("spec_invalid", "run cannot be resumed from its current launch state")
    # Until a session has recorded the run's account, the spec's choice stands, and the site must still have it.
    site = load_site_file(run["site_key"], config=config, account=run["account"] or spec.get("account"))
    driver = load_driver(site.tables["scheduler"]["driver"])(site.key, capabilities=site.tables["capabilities"])
    ops = sorted(set(driver.endpoint_modules) | {"stage", "submit"})
    with open_site_session(
        site,
        config,
        package=endpoint.__name__,
        modules=endpoint_modules(endpoint),
        ops=ops,
        error_classes={
            "run_directory_exists": "refused",
            "submit_intent_conflict": "refused",
            "submit_token_claimed": "refused",
            "storage_resolution_failed": "refused",
            "interpreter_unavailable": "refused",
        },
    ) as session:
        if run["launch_state"] != "registered" and not host_matches(
            session.hello["host"], resolved["submission"]["hostnames"]
        ):
            raise LedgerError("submit_identity_changed", "site hostname differs from the patterns frozen for the run")
        check_direct_host(driver, run, session)
        resolved = _stage(client, site, session, resolved, spec)
        run = resolved["run"]
        reused, cleanup_error = _place(client, site, config, session, resolved, args)
        resolved = _get_run(client, run["run_id"])
        run = resolved["run"]
        launch = _launch(client, site, session, resolved, spec, jobs, driver)
        intent = _intent(session, resolved, jobs, driver, launch)
        reply = driver.submit(
            session,
            request={"run_dir": run["run_directory"], "token": run["intent_token_id"], "resume": bool(args.resume)},
        )
        if reply["status"] != "submitted":
            from rrun.common.output import stamp_observed

            rejected = reply["status"] == "rejected"
            detail = {"run_id": run["run_id"], "job": reply["job"], "reason": reply["reason"]}
            receipts = _receipts(run["run_id"], driver, intent, reply)
            admin._result(client.write("run.submit_unknown", {**detail, "jobs": receipts, "rejected": rejected}))
            raise LedgerError(
                "submit_rejected" if rejected else "submit_unknown",
                reply["reason"] if rejected else "scheduler acceptance cannot be established",
                result=stamp_observed(detail),
            )
        ids = reply["ids"]
        checkpoint("submit.job_ids")
        receipts = _receipts(run["run_id"], driver, intent, reply)
        watch = None
        seconds = site.tables["capabilities"]["terminal_record_seconds"]
        if seconds:
            from rrun.commands.wait import wait

            watcher = argparse.Namespace(
                items=[run["run_id"]],
                _watch=None,
                deadline="72h",
                poll=max(1, min(60, seconds / 3)),
                detach=True,
                actor=args.actor,
            )
            watch = wait(watcher, config=config, client=client)["watch_id"]
        submission = admin._result(
            client.write("run.submitted", {"run_id": run["run_id"], "jobs": receipts, "watch_id": watch})
        )
    result = _report_result(
        run,
        jobs,
        ids,
        reply["allocations"],
        reused,
        resolved["submission"]["snapshot"],
        submission["observed_at"],
        watch,
        client.ledger,
    )
    if cleanup_error is not None:
        raise ToolError(**cleanup_error, exit_class="incomplete", result=result)
    return result
