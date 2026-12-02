"""Minimal MCP stdio client owned by one harness session.

Why not the official ``mcp`` SDK: importing ``mcp.client`` pulls in
``mcp.server.lowlevel.server`` (via ``mcp.client._memory``), which imports
starlette, sse-starlette and the auth middleware at module level. The harness
only needs three calls over newline-delimited JSON-RPC, and shipping an unused
ASGI server stack in a 44 MB onedir bundle is not acceptable (see the M4.5
packaging notes). This module implements exactly ``initialize``,
``tools/list`` and ``tools/call`` against the documented stdio transport, so the
bundle carries no HTTP framework at all.

The process is a plain asyncio subprocess: no anyio task group, no cross-task
context, so requests can be issued from any task the ACP server runs.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import shutil
from dataclasses import dataclass, field
from typing import Any

from app import __version__

logger = logging.getLogger(__name__)

# Newest handshake revision this client speaks. Servers answer with the version
# they support; MCP requires the client to accept that answer, not to insist.
PROTOCOL_VERSION = "2025-11-25"

DEFAULT_TOOL_TIMEOUT_SECONDS = 15.0
STARTUP_TIMEOUT_SECONDS = 15.0
CLOSE_TIMEOUT_SECONDS = 5.0

# The MCP child inherits only what it needs to run, never the harness
# credentials (TOMATODESK_LLM_API_KEY must not leak into a tool process).
_ENV_ALLOWLIST = (
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "WINDIR",
    "COMSPEC",
    "TEMP",
    "TMP",
    "HOME",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "LANG",
    "LC_ALL",
)


class McpError(RuntimeError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class McpTool:
    name: str
    description: str
    parameters: dict[str, Any]


@dataclass(frozen=True)
class McpServerSpec:
    name: str
    command: str
    args: tuple[str, ...] = ()
    env: dict[str, str] = field(default_factory=dict)
    cwd: str | None = None


def spec_from_acp(server: Any, *, cwd: str | None) -> McpServerSpec:
    """Convert an ACP ``mcpServers`` entry into stdio spawn parameters.

    The contract only allows stdio. Anything with a URL is rejected instead of
    being silently skipped, so a misconfigured session fails loudly.
    """

    command = getattr(server, "command", None)
    if not isinstance(command, str) or not command:
        raise McpError("unsupported_mcp_transport")
    name = getattr(server, "name", None) or "mcp"
    args = getattr(server, "args", None) or []
    return McpServerSpec(
        name=str(name),
        command=command,
        args=tuple(str(item) for item in args),
        env=_env_mapping(getattr(server, "env", None)),
        cwd=cwd,
    )


def _env_mapping(raw: Any) -> dict[str, str]:
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return {str(key): str(value) for key, value in raw.items()}
    env: dict[str, str] = {}
    for item in raw:
        name = getattr(item, "name", None)
        value = getattr(item, "value", None)
        if name is None and isinstance(item, dict):
            name = item.get("name")
            value = item.get("value")
        if isinstance(name, str) and name:
            env[name] = "" if value is None else str(value)
    return env


class McpSession:
    """One MCP server process, started lazily by ``session/new``."""

    def __init__(self, spec: McpServerSpec, *, timeout_seconds: float = DEFAULT_TOOL_TIMEOUT_SECONDS):
        self.spec = spec
        self.timeout_seconds = timeout_seconds
        self._process: asyncio.subprocess.Process | None = None
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._next_id = 1
        self._tasks: list[asyncio.Task[None]] = []
        self._closed = False
        self._tools: list[McpTool] = []

    async def start(self) -> list[McpTool]:
        try:
            self._process = await self._spawn()
        except OSError as error:
            raise McpError("mcp_startup_failed") from error

        self._tasks = [
            asyncio.create_task(self._read_stdout(), name=f"mcp-out:{self.spec.name}"),
            asyncio.create_task(self._drain_stderr(), name=f"mcp-err:{self.spec.name}"),
        ]
        try:
            await self._request(
                "initialize",
                {
                    "protocolVersion": PROTOCOL_VERSION,
                    # No sampling, no roots: the server must not call back.
                    "capabilities": {},
                    "clientInfo": {"name": "tomato-agent", "version": __version__},
                },
                timeout_seconds=STARTUP_TIMEOUT_SECONDS,
            )
            self._notify("notifications/initialized")
            self._tools = await self._list_tools()
        except asyncio.CancelledError:
            await self.close()
            raise
        except Exception as error:
            await self.close()
            raise McpError("mcp_startup_failed") from error
        return list(self._tools)

    async def _spawn(self) -> asyncio.subprocess.Process:
        executable = shutil.which(self.spec.command) or self.spec.command
        args = list(self.spec.args)
        if os.name == "nt" and executable.lower().endswith((".bat", ".cmd")):
            # CreateProcess cannot start a batch file directly.
            args = ["/c", executable, *args]
            executable = os.environ.get("COMSPEC", "cmd.exe")

        environment = {
            key: os.environ[key] for key in _ENV_ALLOWLIST if key in os.environ
        }
        environment.update(self.spec.env)
        return await asyncio.create_subprocess_exec(
            executable,
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=environment,
            cwd=self.spec.cwd,
        )

    async def _list_tools(self) -> list[McpTool]:
        tools: list[McpTool] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {} if cursor is None else {"cursor": cursor}
            result = await self._request(
                "tools/list", params, timeout_seconds=STARTUP_TIMEOUT_SECONDS
            )
            tools.extend(_tool(item) for item in result.get("tools") or [])
            cursor = result.get("nextCursor")
            if not cursor:
                return tools

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        timeout_seconds: float | None = None,
    ) -> str:
        result = await self._request(
            "tools/call",
            {"name": name, "arguments": arguments},
            timeout_seconds=timeout_seconds or self.timeout_seconds,
        )
        return _result_text(result)

    async def close(self) -> None:
        process, self._process = self._process, None
        self._closed = True
        self._fail_pending(McpError("mcp_closed"))
        for task in self._tasks:
            task.cancel()
        self._tasks = []
        if process is None:
            return
        with contextlib.suppress(Exception):
            if process.stdin is not None:
                process.stdin.close()
        try:
            await asyncio.wait_for(process.wait(), timeout=CLOSE_TIMEOUT_SECONDS)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            with contextlib.suppress(Exception):
                await process.wait()

    # -- transport ---------------------------------------------------------

    async def _request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_seconds: float,
    ) -> dict[str, Any]:
        if self._process is None or self._closed:
            raise McpError("mcp_unavailable")
        request_id = self._next_id
        self._next_id += 1
        future: asyncio.Future[dict[str, Any]] = (
            asyncio.get_running_loop().create_future()
        )
        self._pending[request_id] = future
        try:
            await self._write(
                {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
            )
            return await asyncio.wait_for(future, timeout=timeout_seconds)
        except asyncio.TimeoutError as error:
            raise McpError("mcp_tool_timeout") from error
        finally:
            self._pending.pop(request_id, None)

    def _notify(self, method: str, params: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        # Notifications must not block the caller; a write error surfaces on the
        # next request, which is where the caller can act on it.
        task = asyncio.create_task(self._write(payload), name=f"mcp-notify:{method}")
        self._tasks.append(task)

    async def _write(self, payload: dict[str, Any]) -> None:
        process = self._process
        if process is None or process.stdin is None:
            raise McpError("mcp_closed")
        try:
            process.stdin.write((json.dumps(payload, ensure_ascii=False) + "\n").encode())
            await process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError) as error:
            raise McpError("mcp_closed") from error

    async def _read_stdout(self) -> None:
        process = self._process
        assert process is not None and process.stdout is not None
        try:
            while True:
                line = await process.stdout.readline()
                if not line:
                    break
                text = line.strip()
                if not text:
                    continue
                try:
                    message = json.loads(text)
                except json.JSONDecodeError:
                    logger.warning("mcp protocol: unparsable frame server=%s", self.spec.name)
                    continue
                await self._dispatch(message)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # pragma: no cover - transport failure
            logger.warning(
                "mcp read failed server=%s error=%s", self.spec.name, type(error).__name__
            )
        finally:
            self._fail_pending(McpError("mcp_closed"))

    async def _dispatch(self, message: dict[str, Any]) -> None:
        if "method" in message:
            # A server-initiated request. This client advertises no capabilities,
            # so answering "method not found" is the protocol-correct reply and
            # keeps a misbehaving server from waiting forever.
            if "id" in message:
                await self._write(
                    {
                        "jsonrpc": "2.0",
                        "id": message["id"],
                        "error": {"code": -32601, "message": "method not found"},
                    }
                )
            return

        future = self._pending.pop(message.get("id"), None)
        if future is None or future.done():
            return
        if "error" in message:
            future.set_exception(McpError("mcp_tool_failed"))
        else:
            future.set_result(message.get("result") or {})

    async def _drain_stderr(self) -> None:
        process = self._process
        assert process is not None and process.stderr is not None
        with contextlib.suppress(Exception):
            while True:
                line = await process.stderr.readline()
                if not line:
                    return
                logger.debug(
                    "mcp stderr server=%s: %s",
                    self.spec.name,
                    line.decode(errors="replace").rstrip(),
                )

    def _fail_pending(self, error: McpError) -> None:
        for future in list(self._pending.values()):
            if not future.done():
                future.set_exception(error)
        self._pending.clear()


def _tool(item: Any) -> McpTool:
    if isinstance(item, dict):
        name = item.get("name")
        description = item.get("description")
        schema = item.get("inputSchema") or item.get("input_schema")
    else:  # tolerate objects, in case a caller hands us a decoded model
        name = getattr(item, "name", None)
        description = getattr(item, "description", None)
        schema = getattr(item, "input_schema", None) or getattr(item, "inputSchema", None)
    if not isinstance(schema, dict):
        schema = {"type": "object", "properties": {}}
    # Providers reject unknown dialect markers more often than they need them.
    schema = {key: value for key, value in schema.items() if key != "$schema"}
    return McpTool(
        name=str(name),
        description=str(description or ""),
        parameters=schema,
    )


def _result_text(result: dict[str, Any]) -> str:
    parts: list[str] = []
    for block in result.get("content") or []:
        if isinstance(block, dict) and block.get("type") == "text":
            text = block.get("text")
            if isinstance(text, str):
                parts.append(text)
                continue
        parts.append(json.dumps(block, ensure_ascii=False))
    structured = result.get("structuredContent")
    if structured is not None:
        parts.append(json.dumps(structured, ensure_ascii=False))
    body = "\n".join(part for part in parts if part)
    if result.get("isError"):
        return json.dumps({"isError": True, "content": body}, ensure_ascii=False)
    return body
