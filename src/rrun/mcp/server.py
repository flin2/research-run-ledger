# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Line-delimited JSON-RPC transport for the MCP surface."""

import json
import sys

from rrun import __version__


class InvalidParams(Exception):
    pass


class Server:
    def __init__(self, ledger=None):
        self.client = None
        self.ledger = ledger

    def dispatch(self, method, params):
        if method == "initialize":
            info = params.get("clientInfo", {})
            self.client = (info.get("name"), info.get("version")) if isinstance(info, dict) else None
            return {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "rrun", "version": __version__},
            }
        if method == "ping":
            return {}
        if method == "tools/list":
            from rrun.mcp.tools import definitions

            return {"tools": definitions()}
        if method == "tools/call":
            from rrun.mcp.tools import call

            try:
                return call(params.get("name"), params.get("arguments", {}), self.client, self.ledger)
            except ValueError as exc:
                raise InvalidParams from exc
        raise KeyError(method)

    def serve(self, source, destination):
        for line in source:
            try:
                request = json.loads(line)
            except (ValueError, UnicodeError):
                self._write(destination, None, error=(-32700, "Parse error"))
                continue
            if (
                not isinstance(request, dict)
                or request.get("jsonrpc") != "2.0"
                or not isinstance(request.get("method"), str)
            ):
                self._write(destination, None, error=(-32600, "Invalid Request"))
                continue
            method = request["method"]
            if "id" not in request:
                continue
            identifier = request["id"]
            params = request.get("params", {})
            if not isinstance(params, dict):
                self._write(destination, identifier, error=(-32602, "Invalid params"))
                continue
            try:
                result = self.dispatch(method, params)
            except InvalidParams:
                self._write(destination, identifier, error=(-32602, "Invalid params"))
            except KeyError:
                self._write(destination, identifier, error=(-32601, "Method not found"))
            else:
                self._write(destination, identifier, result=result)

    @staticmethod
    def _write(destination, identifier, result=None, error=None):
        reply = {"jsonrpc": "2.0", "id": identifier}
        if error:
            reply["error"] = {"code": error[0], "message": error[1]}
        else:
            reply["result"] = result
        destination.write(json.dumps(reply, ensure_ascii=False, separators=(",", ":")) + "\n")
        destination.flush()


def serve(ledger=None):
    Server(ledger).serve(sys.stdin, sys.stdout)
    return 0
