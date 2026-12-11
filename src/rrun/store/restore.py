# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Restore and verify backed-up store snapshots."""

from contextlib import closing, nullcontext
from pathlib import Path
import re
import shutil
import sqlite3

from rrun.codes import LedgerError
from rrun.model.ids import is_store_id
from rrun.sites.project import ignore_ledger_directory, is_ledger_name
from rrun.store import _sqlite_is_busy, check_store_identity, open_ledger_database
from rrun.store.backup import _rclone, _remote_path, _validate_copy, _verified_manifest
from rrun.store.manifests import write_manifest_file


_BACKUP_NAME = re.compile(r"rrun-([0-9]{8}T[0-9]{12}Z)-(0|[1-9][0-9]*)-[0-9a-f]{32}\.sqlite3")
_MANIFEST_NAME = re.compile(r"([0-9a-f]{2})/([0-9a-f]{64})\.jsonl\.gz")


def _check_default_source(source, targets):
    bases = {Path(target[4:]).expanduser().absolute() for target in targets if target.startswith("dir:")}
    ledger_dirs = {base / "ledgers" for base in bases}
    ledger_dirs |= {directory.resolve() for directory in ledger_dirs}
    bases |= {base.resolve() for base in bases}
    for path in (source.absolute(), source.resolve()):
        name, _, store_id = path.parent.name.rpartition("-")
        managed_layout = path.parent.parent.name == "ledgers" and is_ledger_name(name) and is_store_id(store_id)
        if any(path.is_relative_to(directory) for directory in ledger_dirs) or (
            managed_layout and path.parent not in bases
        ):
            raise ValueError("a project ledger's backup cannot restore the default ledger")


def select_backup(root, targets, name=None, *, expected_store_id=None, default_ledger=False):
    """Select an explicit file, a recorded backup, or a target file after losing local records."""
    if name and Path(name).is_file():
        if default_ledger:
            _check_default_source(Path(name), targets)
        source = Path(name).resolve()
        return {"target": "dir:" + str(source.parent), "name": source.name, "commit_seq": None}
    if not targets:
        raise ValueError("no backup targets are configured")
    database = (Path(root) / "store.sqlite3").resolve()
    try:
        selected = _select_with_database(database, targets, name, expected_store_id, default_ledger)
    except (sqlite3.Error, LedgerError) as exc:
        if isinstance(exc, LedgerError) and exc.code != "ledger_missing":
            raise
        if isinstance(exc, sqlite3.OperationalError) and _sqlite_is_busy(exc):
            raise
        selected = _discover_backup(targets, name)
    if default_ledger and selected["target"].startswith("dir:"):
        source = Path(selected["target"][4:]).expanduser() / selected["name"]
        _check_default_source(source, targets)
    return selected


def _select_with_database(database, targets, name, expected_store_id, default_ledger):
    project_ledger = expected_store_id is not None and not default_ledger
    with closing(open_ledger_database(database, None, mode="ro")) as connection:
        connection.row_factory = sqlite3.Row
        if name is None:
            for target in targets if project_ledger else targets[:1]:
                row = connection.execute(
                    "SELECT target, name, commit_seq FROM backups WHERE target = ? AND verified_at IS NOT NULL "
                    "AND pruned_at IS NULL ORDER BY created_at DESC, name DESC LIMIT 1",
                    (target,),
                ).fetchone()
                if row is not None:
                    break
        else:
            rows = connection.execute(
                "SELECT target, name, commit_seq FROM backups WHERE name = ? AND verified_at IS NOT NULL "
                "AND pruned_at IS NULL",
                (name,),
            ).fetchall()
            rows = [row for row in rows if row["target"] in targets]
            if len(rows) > 1:
                raise ValueError("backup name is ambiguous across targets")
            row = rows[0] if rows else None
        if expected_store_id is not None:
            check_store_identity(connection, expected_store_id)
        if row is not None:
            return dict(row)
        if not project_ledger:
            raise ValueError("verified backup not found")
        # A synced database may predate the snapshot, but its known exclusions still apply.
        excluded = {
            tuple(record)
            for record in connection.execute(
                "SELECT target, name FROM backups WHERE verified_at IS NULL OR pruned_at IS NOT NULL"
            )
        }
    return _discover_backup(targets, name, excluded=excluded)


def _discover_backup(targets, name, *, excluded=()):
    candidates = []
    errors = []
    for target in targets:
        try:
            if target.startswith("dir:"):
                directory = Path(target[4:]).expanduser()
                names = [path.name for path in directory.glob("rrun-*.sqlite3") if path.is_file()]
            else:
                stdout = _rclone("lsf", "--files-only", target[7:])
                names = stdout.decode(errors="replace").splitlines()
        except OSError as exc:
            errors.append(f"{target}: {exc}")
            continue
        for filename in names:
            if (target, filename) in excluded:
                continue
            match = _BACKUP_NAME.fullmatch(filename)
            if match is not None and (name is None or filename == name):
                created, sequence = match.groups()
                candidates.append((created, int(sequence), target, filename))
    if not candidates:
        detail = ": " + "; ".join(errors) if errors else ""
        raise ValueError("backup not found on configured targets" + detail)
    if name is not None and len(candidates) > 1:
        raise ValueError("backup name is ambiguous across targets")
    _, sequence, target, filename = max(candidates, key=lambda item: item[:2])
    return {"target": target, "name": filename, "commit_seq": sequence}


def _fetch(target, name, destination):
    if target.startswith("dir:"):
        shutil.copyfile(Path(target[4:]).expanduser() / name, destination)
    else:
        _rclone("copyto", _remote_path(target, name), str(destination))


def _listed_manifests(target):
    if target.startswith("dir:"):
        root = Path(target[4:]).expanduser() / "manifests"
        names = [path.relative_to(root).as_posix() for path in root.glob("*/*.jsonl.gz") if path.is_file()]
    else:
        names = (
            _rclone("lsf", "--files-only", "--recursive", _remote_path(target, "manifests"))
            .decode(errors="replace")
            .splitlines()
        )
    digests = set()
    for name in names:
        match = _MANIFEST_NAME.fullmatch(name)
        if match is not None and match[2].startswith(match[1]):
            digests.add(match[2])
    return digests


def _restore_manifests(destination, required, selected, targets):
    installed = set()
    temporary = destination / ".manifest.tmp"
    for target in dict.fromkeys((selected, *(targets or ()))):
        digests = required - installed
        if targets is not None:
            try:
                digests.update(_listed_manifests(target) - installed)
            except OSError:
                pass
        for digest in sorted(digests):
            relative = "manifests/{}/{}.jsonl.gz".format(digest[:2], digest)
            try:
                _fetch(target, relative, temporary)
                data = temporary.read_bytes()
                _verified_manifest(data, digest)
            except (OSError, ValueError):
                continue
            finally:
                temporary.unlink(missing_ok=True)
            write_manifest_file(destination / "manifests", digest, data)
            installed.add(digest)
    missing = required - installed
    if missing:
        raise ValueError("verified manifest files unavailable: " + ", ".join(sorted(missing)))


def restore_to(backup, destination, targets=None, *, expected_store_id=None):
    """Restore one database and its manifests, including newer files on restore targets."""
    destination = Path(destination)
    destination.mkdir(mode=0o700)
    try:
        database = destination / "store.sqlite3"
        _fetch(backup["target"], backup["name"], database)
        sequence = _validate_copy(database)
        if backup["commit_seq"] is not None and sequence != backup["commit_seq"]:
            raise ValueError("backup commit sequence differs from its record")
        with closing(open_ledger_database(database, expected_store_id, mode="ro")) as connection:
            digests = {row[0] for row in connection.execute("SELECT digest FROM manifests")}
        _restore_manifests(destination, digests, backup["target"], targets)
        return {
            "backup": backup["name"],
            "target": backup["target"],
            "commit_seq": sequence,
            "store_dir": str(destination),
        }
    except BaseException:
        shutil.rmtree(destination)
        raise


def restore_live(
    root, targets, name=None, *, expected_store_id=None, default_ledger=False, install_guard=None, in_project=False
):
    """Install a persistent prepared backup, retaining it across interrupted installs."""
    import fcntl
    import json

    from rrun.client._files import atomic_json, fsync_directory
    from rrun.store.locks import FileLock, install_marker_path
    from rrun.store.maintenance import install_database

    root = Path(root)
    if default_ledger and name is not None and Path(name).is_file():
        _check_default_source(Path(name), targets)
    root.mkdir(parents=True, exist_ok=True)
    if in_project:
        ignore_ledger_directory(root)
    with FileLock(root / "restore.lock", fcntl.LOCK_EX):
        work = root / ".rrun-restore"
        metadata = work / "selection.json"
        if work.exists():
            if not metadata.is_file():
                raise ValueError("restore preparation is incomplete; inspect .rrun-restore")
            selected = json.loads(metadata.read_text(encoding="utf-8"))
            if name is not None and name not in (
                selected["name"],
                str(Path(selected["target"][4:]) / selected["name"]),
            ):
                raise ValueError("a different restore is already prepared")
            if default_ledger and selected["target"].startswith("dir:"):
                source = Path(selected["target"][4:]).expanduser() / selected["name"]
                _check_default_source(source, targets)
        else:
            selected = select_backup(
                root, targets, name, expected_store_id=expected_store_id, default_ledger=default_ledger
            )
            work.mkdir(mode=0o700)
            atomic_json(metadata, selected)
            fsync_directory(root)
        prepared = work / "store"
        if not install_marker_path(root).exists():
            if prepared.exists():
                shutil.rmtree(prepared)
            try:
                restore_to(selected, prepared, targets, expected_store_id=expected_store_id)
            except (OSError, ValueError, sqlite3.Error, LedgerError):
                shutil.rmtree(work)
                raise
        elif not (prepared / "store.sqlite3").is_file():
            raise ValueError("prepared restore source is missing")

        def install_manifests():
            source = prepared / "manifests"
            if source.is_dir():
                for path in sorted(source.glob("*/*.jsonl.gz")):
                    digest = path.name[: -len(".jsonl.gz")]
                    data = path.read_bytes()
                    _verified_manifest(data, digest)
                    write_manifest_file(root / "manifests", digest, data)

        try:
            source = prepared / "store.sqlite3"
            with install_guard(source) if install_guard is not None else nullcontext():
                result = install_database(
                    root,
                    source,
                    allow_unknown_store=True,
                    expected_store_id=expected_store_id,
                    before_install=install_manifests,
                )
        except (OSError, ValueError, sqlite3.Error, LedgerError):
            if not install_marker_path(root).exists():
                shutil.rmtree(work)
            raise
        result.update(backup=selected["name"], target=selected["target"], store_dir=str(root))
        shutil.rmtree(work)
        fsync_directory(root)
        return result


def restorable_point(root, client_state, targets, sequence):
    """Report the contiguous local journal and all visible missing entries or bodies."""
    import tempfile

    from rrun.client.journal import Journal

    entries = Journal(client_state).entries()
    by_sequence = {}
    for entry in entries:
        number = entry.get("commit_seq")
        if type(number) is not int or number < 1 or not isinstance(entry.get("request"), dict):
            raise ValueError("invalid journal entry")
        if number > sequence:
            by_sequence.setdefault(number, []).append(entry)
    gaps = []
    latest = sequence
    contiguous = True
    for number in range(sequence + 1, max(by_sequence, default=sequence) + 1):
        candidates = by_sequence.get(number, [])
        problem = None
        if not candidates:
            problem = {"commit_seq": number, "reason": "journal_missing"}
        elif len({entry["request"].get("request_id") for entry in candidates}) != 1:
            problem = {"commit_seq": number, "reason": "journal_conflict"}
        else:
            request = candidates[0]["request"]
            if request.get("op") == "manifest.put":
                digest = request.get("args", {}).get("digest")
                if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                    raise ValueError("invalid journaled manifest digest")
                relative = "manifests/{}/{}.jsonl.gz".format(digest[:2], digest)
                available = False
                paths = [Path(root) / relative, Path(client_state) / relative]
                for path in paths:
                    try:
                        _verified_manifest(path.read_bytes(), digest)
                        available = True
                        break
                    except (OSError, ValueError):
                        pass
                if not available:
                    with tempfile.TemporaryDirectory(prefix="rrun-manifest-") as temp:
                        for target in targets:
                            try:
                                path = Path(temp) / "manifest"
                                _fetch(target, relative, path)
                                _verified_manifest(path.read_bytes(), digest)
                                available = True
                                break
                            except (OSError, ValueError):
                                pass
                if not available:
                    problem = {
                        "commit_seq": number,
                        "request_id": request.get("request_id"),
                        "digest": digest,
                        "reason": "manifest_missing",
                    }
        if problem is not None:
            gaps.append(problem)
            contiguous = False
        elif contiguous:
            latest = number
    return {"latest_restorable_commit_seq": latest, "gaps": gaps}
