# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""One-request stdin/stdout service for the store protocol."""

import argparse
from contextlib import closing
import fcntl
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, TextIO, Sequence

from rrun.codes import LedgerError
from rrun.common.checkpoints import checkpoint
from rrun.sites.project import is_project_ledger_database
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store import Store, StoreConfig, open_ledger_database, require_ledger_database
from rrun.store.protocol import OPERATION_BY_NAME, bad_request, reply_error


if TYPE_CHECKING:
    from rrun.store.apply import WriteCheck


def serve_request(store: Store, request: object, *, before_write: "WriteCheck | None" = None) -> dict[str, object]:
    """Dispatch one request and stop at the committed-before-reply checkpoint."""
    reply = store.serve(request, before_write=before_write)
    if isinstance(reply.get("commit_seq"), int):
        checkpoint("serve.committed")
    return reply


def check_recovery_project(store_path: Path, store_id: str, project_id: str, *, request_id: object = None) -> None:
    """Recovery can bind a fresh ledger, or one that holds no project or already holds this one."""
    with closing(open_ledger_database(store_path / "store.sqlite3", store_id, mode="ro")) as connection:
        # A ledger that already holds this project is a way back to it, even where other projects joined.
        other = connection.execute(
            "SELECT 1 FROM projects WHERE project_id != :id "
            "AND NOT EXISTS (SELECT 1 FROM projects WHERE project_id = :id) LIMIT 1",
            {"id": project_id},
        ).fetchone()
        if other is not None:
            committed = (
                isinstance(request_id, str)
                and connection.execute("SELECT 1 FROM requests WHERE request_id = ?", (request_id,)).fetchone()
                is not None
            )
            raise LedgerError(
                "project_bound",
                f"ledger {store_path.name} already holds another project",
                fix=f"rrun ledger init --join {store_path.name}",
                previously_committed=committed,
            )


def dispatch_store_request(
    store_path: str | Path,
    request: object,
    config: StoreConfig | None = None,
    *,
    expected_store_id: str | None = None,
    existing_only: bool = False,
    recovery_project_id: str | None = None,
    before_write: "WriteCheck | None" = None,
) -> dict[str, object]:
    """Open the request's store under the same rules for both transports."""
    store_dir = Path(store_path)
    database = store_dir / "store.sqlite3"
    existing_only = existing_only or expected_store_id is not None
    if existing_only:
        require_ledger_database(database, expected_store_id)
    operation_name = request.get("op") if isinstance(request, dict) else None
    operation = OPERATION_BY_NAME.get(operation_name) if isinstance(operation_name, str) else None
    if operation is None or operation.kind not in {"write", "lease"}:
        with Store(store_dir, config=config, expected_store_id=expected_store_id, existing_only=existing_only) as store:
            return serve_request(store, request)
    if install_marker_path(store_dir).exists():
        raise LedgerError("maintenance", "store installation needs to be resumed")
    try:
        lock = FileLock(
            maintenance_lock_path(store_dir),
            fcntl.LOCK_SH,
            nonblocking=True,
            create_parent=not existing_only,
        )
    except BlockingIOError as exc:
        raise LedgerError("maintenance", "store maintenance is in progress") from exc
    except FileNotFoundError:
        if existing_only:
            require_ledger_database(database, expected_store_id)
        raise
    with (
        lock,
        Store(store_dir, config=config, expected_store_id=expected_store_id, existing_only=existing_only) as store,
    ):
        if recovery_project_id is not None and operation.name == "project.register":
            values = request.get("args")
            if not isinstance(values, dict) or values.get("project_id") != recovery_project_id:
                raise LedgerError("bad_request", "recovery registration must name the selected project")
            check_recovery_project(store_dir, store.store_id, recovery_project_id, request_id=request.get("request_id"))
        return serve_request(store, request, before_write=before_write)


def serve_main(
    stdin: TextIO,
    stdout: TextIO,
    store_path: str | Path,
    config: StoreConfig | None = None,
    *,
    expected_store_id: str | None = None,
    existing_only: bool = False,
    managed: bool = False,
    recovery_project_id: str | None = None,
) -> int:
    """Read one JSON request, write one JSON reply line, and return after the reply."""
    request: object = None
    try:
        request = json.loads(stdin.read())
    except (json.JSONDecodeError, TypeError) as exc:
        reply = bad_request(None, "request is not JSON: {}".format(exc))
    else:
        request_id = request.get("request_id") if isinstance(request, dict) else None
        try:
            if managed and is_project_ledger_database(Path(store_path) / "store.sqlite3"):
                raise LedgerError("ledger_missing", "the managed database points into a project .rrun directory")

            def dispatch() -> dict[str, object]:
                return dispatch_store_request(
                    store_path,
                    request,
                    config,
                    expected_store_id=expected_store_id,
                    existing_only=existing_only,
                    recovery_project_id=recovery_project_id,
                )

            if managed and isinstance(request, dict) and request.get("op") == "project.register":
                store_dir = Path(store_path)
                require_ledger_database(store_dir / "store.sqlite3", expected_store_id)
                with FileLock(store_dir.parent / ".create.lock", fcntl.LOCK_EX, create_parent=False):
                    reply = dispatch()
            else:
                reply = dispatch()
        except LedgerError as exc:
            reply = reply_error(request_id if isinstance(request_id, str) else None, exc)
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            error = LedgerError(
                "internal",
                "store service failed ({})".format(type(exc).__name__),
                exception=type(exc).__name__,
            )
            reply = reply_error(request_id if isinstance(request_id, str) else None, error)
    stdout.write(json.dumps(reply, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    stdout.write("\n")
    stdout.flush()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run the store service from ``python -m rrun.store.serve --store PATH``."""
    parser = argparse.ArgumentParser(prog="python -m rrun.store.serve")
    parser.add_argument("--store", required=True)
    args = parser.parse_args(argv)
    return serve_main(sys.stdin, sys.stdout, args.store)


if __name__ == "__main__":
    sys.exit(main())
