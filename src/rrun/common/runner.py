# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later

import argparse
import signal
import sys
import threading
import traceback
from collections.abc import Callable
from typing import Any, TextIO

from .output import ToolError, envelope, error_object, exit_code, render_error, render_result, write_line
from .tool import COMMAND


class _Terminated(BaseException):
    pass


def _sigterm_handler(signum: int, frame: Any) -> None:
    raise _Terminated


def _write_text_result(out: TextIO, result: Any, render: Callable[[Any], str] | None) -> None:
    rendered = (render or render_result)(result)
    if rendered:
        out.write(rendered)
        if not rendered.endswith("\n"):
            out.write("\n")
        out.flush()


def run(
    command: Callable[[], Any],
    *,
    json_output: bool,
    render: Callable[[Any], str] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    previous_handler = None
    has_handler = threading.current_thread() is threading.main_thread()
    if has_handler:
        previous_handler = signal.signal(signal.SIGTERM, _sigterm_handler)
    try:
        result = command()
        if json_output:
            write_line(out, envelope(result=result))
        else:
            _write_text_result(out, result, render)
        return 0
    except ToolError as exc:
        if json_output:
            write_line(out, envelope(result=exc.result, error=error_object(exc)))
        else:
            if exc.result is not None:
                _write_text_result(out, exc.result, render)
            err.write(render_error(exc) + "\n")
            err.flush()
        return exit_code(exc.exit_class)
    except KeyboardInterrupt:
        error = {"code": "interrupted", "message": "interrupted by SIGINT", "retry": True, "fix": None}
        if json_output:
            write_line(out, envelope(error=error))
        else:
            err.write(f"{COMMAND}: {error['message']}\n")
            err.flush()
        return exit_code("interrupted", signal.SIGINT)
    except _Terminated:
        error = {"code": "interrupted", "message": "interrupted by SIGTERM", "retry": True, "fix": None}
        if json_output:
            write_line(out, envelope(error=error))
        else:
            err.write(f"{COMMAND}: {error['message']}\n")
            err.flush()
        return exit_code("interrupted", signal.SIGTERM)
    except BaseException as exc:
        traceback.print_exception(type(exc), exc, exc.__traceback__, file=err)
        error = {"code": "internal", "message": f"{type(exc).__name__}: {exc}", "retry": False, "fix": None}
        if json_output:
            write_line(out, envelope(error=error))
        else:
            internal = ToolError("internal", error["message"], exit_class="internal")
            err.write(render_error(internal) + "\n")
            err.flush()
        return exit_code("internal")
    finally:
        if has_handler:
            signal.signal(signal.SIGTERM, previous_handler)


class ToolArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise ToolError("usage", message, exit_class="usage", fix=f"{COMMAND} --help")
