# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""One-request stdin/stdout service for the store protocol."""

import argparse
import fcntl
import json
import sys
from pathlib import Path
from typing import TextIO, Sequence

from rrun.codes import LedgerError
from rrun.common.checkpoints import checkpoint
from rrun.store.locks import FileLock, install_marker_path, maintenance_lock_path
from rrun.store import Store, StoreConfig
from rrun.store.protocol import OPERATION_BY_NAME, bad_request, reply_error


def serve_request(store: Store, request: object) -> dict[str, object]:
    """Dispatch one request and stop at the committed-before-reply checkpoint."""
    reply = store.serve(request)
    if isinstance(reply.get("commit_seq"), int):
        checkpoint("serve.committed")
    return reply


def serve_main(stdin: TextIO, stdout: TextIO, store_path: str | Path, config: StoreConfig | None = None) -> int:
    """Read one JSON request, write one JSON reply line, and return after the reply."""
    request: object = None
    try:
        request = json.loads(stdin.read())
    except (json.JSONDecodeError, TypeError) as exc:
        reply = bad_request(None, "request is not JSON: {}".format(exc))
    else:
        request_id = request.get("request_id") if isinstance(request, dict) else None
        try:
            operation_name = request.get("op") if isinstance(request, dict) else None
            operation = OPERATION_BY_NAME.get(operation_name) if isinstance(operation_name, str) else None
            store_dir = Path(store_path)
            if operation is not None and operation.kind in {"write", "lease"}:
                if install_marker_path(store_dir).exists():
                    reply = reply_error(
                        request_id if isinstance(request_id, str) else None,
                        LedgerError("maintenance", "store installation needs to be resumed"),
                    )
                else:
                    try:
                        lock = FileLock(
                            maintenance_lock_path(store_dir),
                            fcntl.LOCK_SH,
                            nonblocking=True,
                        )
                    except BlockingIOError:
                        reply = reply_error(
                            request_id if isinstance(request_id, str) else None,
                            LedgerError("maintenance", "store maintenance is in progress"),
                        )
                    else:
                        try:
                            with Store(store_path, config=config) as store:
                                reply = serve_request(store, request)
                        finally:
                            lock.release()
            else:
                with Store(store_path, config=config) as store:
                    reply = serve_request(store, request)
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
