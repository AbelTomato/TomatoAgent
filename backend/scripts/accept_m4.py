"""M4.6 acceptance for the frozen ``tomato-agent`` bundle.

Walks the ten items of ``agent-acp-contract.md`` §10 against the built
``dist/tomato-agent/tomato-agent.exe``, driving it exactly like Desk does:
absolute path, injected environment, JSONL on stdin/stdout, stdio MCP child.

    python scripts/accept_m4.py [--desk-exe PATH]

Exit code 1 if any item fails. Items that need a real model (8) are verified
structurally and reported as such.
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

BACKEND = Path(__file__).resolve().parents[1]
EXE = BACKEND / "dist" / "tomato-agent" / "tomato-agent.exe"
FAKE_MCP = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"
DEFAULT_DESK = Path(
    r"D:/AbelTomato_Files/Developer/Projects/TomatoDesk/src-tauri/target/debug/tomatodesk.exe"
)


def sse(events: list[dict[str, Any]]) -> str:
    body = "".join("data: " + json.dumps(event) + "\n\n" for event in events)
    return body + "data: [DONE]\n\n"


def text_body(*chunks: str) -> str:
    events = [
        {"choices": [{"index": 0, "delta": {"content": text}}]} for text in chunks
    ]
    events.append({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
    return sse(events)


def tool_then_text_body(tool: str, arguments: dict[str, Any]) -> str:
    call = {
        "index": 0,
        "delta": {
            "tool_calls": [
                {
                    "index": 0,
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": tool, "arguments": json.dumps(arguments)},
                }
            ]
        },
        "finish_reason": "tool_calls",
    }
    return sse([{"choices": [call]}]) + text_body("tool said hi")


class ScriptedProvider:
    """Local SSE provider; each request consumes the next scripted body.

    With ``slow_chunks`` the response is chunked and paced, so a turn is still
    in flight when the test cancels it.
    """

    def __init__(
        self,
        *bodies: str,
        status: int = 200,
        slow_chunks: int = 0,
        slow_delay: float = 0.05,
    ) -> None:
        self.bodies = list(bodies)
        self.requests: list[dict[str, Any]] = []
        self.status = status
        self.slow_chunks = slow_chunks
        self.slow_delay = slow_delay
        provider = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(length)
                try:
                    provider.requests.append(json.loads(raw or b"{}"))
                except json.JSONDecodeError:
                    provider.requests.append({})
                if provider.slow_chunks:
                    self._stream()
                    return
                body = (
                    provider.bodies.pop(0)
                    if provider.bodies
                    else text_body("fallback")
                )
                payload = body.encode()
                if provider.status != 200:
                    payload = json.dumps(
                        {"error": {"message": "invalid api key", "type": "auth_error"}}
                    ).encode()
                self.send_response(provider.status)
                self.send_header(
                    "content-type",
                    "text/event-stream" if provider.status == 200 else "application/json",
                )
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def _stream(self) -> None:
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.send_header("transfer-encoding", "chunked")
                self.end_headers()
                try:
                    for index in range(provider.slow_chunks):
                        payload = (
                            "data: "
                            + json.dumps(
                                {
                                    "choices": [
                                        {
                                            "index": 0,
                                            "delta": {"content": f"chunk-{index} "},
                                        }
                                    ]
                                }
                            )
                            + "\n\n"
                        ).encode()
                        self.wfile.write(f"{len(payload):x}\r\n".encode() + payload + b"\r\n")
                        self.wfile.flush()
                        time.sleep(provider.slow_delay)
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                self.close_connection = True

            def log_message(self, *args: Any) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}/v1"

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()


class Harness:
    """One ``tomato-agent acp`` process driven frame by frame."""

    def __init__(self, base_url: str, timeout: float = 60.0, extra_env: dict | None = None) -> None:
        environment = dict(os.environ)
        environment.update(
            {
                "TOMATODESK_LLM_BASE_URL": base_url,
                "TOMATODESK_LLM_API_KEY": "local-token",
                "TOMATODESK_LLM_MODEL": "tomatodesk-default",
            }
        )
        if extra_env:
            environment.update(extra_env)
        # A sandbox or corporate proxy in the parent environment must not be
        # inherited: the fake provider is on loopback, and httpx honours
        # HTTP_PROXY even for 127.0.0.1 in some versions.
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
            environment.pop(name, None)
        self.timeout = timeout
        self.raw: list[str] = []
        self.notifications: list[dict[str, Any]] = []
        self.process = subprocess.Popen(
            [str(EXE), "acp"],
            cwd=str(BACKEND),
            env=environment,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self._lines: "queue.Queue[str | None]" = queue.Queue()
        self.stderr_lines: list[str] = []
        threading.Thread(target=self._pump, daemon=True).start()
        # Desk drains stderr; an unread pipe eventually blocks the child and
        # shows up as mysterious per-turn latency.
        threading.Thread(target=self._pump_stderr, daemon=True).start()

    def _pump_stderr(self) -> None:
        assert self.process.stderr is not None
        for line in self.process.stderr:
            self.stderr_lines.append(line.rstrip())

    def stderr_tail(self, limit: int = 5) -> str:
        return " | ".join(self.stderr_lines[-limit:])

    def _pump(self) -> None:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            self._lines.put(line)
        self._lines.put(None)

    def send(self, payload: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(payload) + "\n")
        self.process.stdin.flush()

    def _read(self, timeout: float) -> dict[str, Any]:
        line = self._lines.get(timeout=timeout)
        if line is None:
            raise RuntimeError("bundle exited unexpectedly")
        if not line.strip():
            return {}
        self.raw.append(line.strip())
        return json.loads(line)

    def wait_notification(self, predicate, timeout: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("notification not seen")
            message = self._read(remaining)
            if message.get("method") == "session/update":
                self.notifications.append(message["params"])
                if predicate(message["params"]):
                    return message["params"]

    def request(self, payload: dict[str, Any], timeout: float | None = None) -> dict[str, Any]:
        self.send(payload)
        deadline = time.monotonic() + (timeout or self.timeout)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"no response for {payload.get('id')}")
            message = self._read(remaining)
            if not message:
                continue
            if message.get("method") == "session/update":
                self.notifications.append(message["params"])
                continue
            if message.get("id") == payload.get("id"):
                return message

    def drain(self, seconds: float) -> list[dict[str, Any]]:
        """Collect frames that arrive after a response (must be none)."""
        extra: list[dict[str, Any]] = []
        deadline = time.monotonic() + seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return extra
            try:
                message = self._read(remaining)
            except queue.Empty:
                return extra
            if message:
                extra.append(message)

    def close(self) -> tuple[int, str]:
        if self.process.poll() is None:
            assert self.process.stdin is not None
            self.process.stdin.close()
            self.process.wait(timeout=self.timeout)
        time.sleep(0.1)
        return self.process.returncode, self.stderr_tail(8)


def initialize(request_id: int = 1) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": {
                "fs": {"readTextFile": False, "writeTextFile": False},
                "terminal": False,
            },
            "clientInfo": {"name": "tomatodesk", "version": "0.9.3"},
        },
    }


def new_session(desk: Path, db_path: Path, request_id: int = 2) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/new",
        "params": {
            "cwd": str(BACKEND),
            "mcpServers": [
                {
                    "name": "tomatodesk",
                    "command": str(desk),
                    "args": ["--mcp-stdio"],
                    "env": [{"name": "TOMATODESK_DB_PATH", "value": str(db_path)}],
                }
            ],
        },
    }


def prompt(session_id: str, text: str, request_id: int) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/prompt",
        "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": text}]},
    }


def pid_alive(pid: int) -> bool:
    output = subprocess.run(
        ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout
    return str(pid) in output


def desk_stdio_processes() -> list[int]:
    script = (
        "Get-CimInstance Win32_Process -Filter \"Name='tomatodesk.exe'\" | "
        "Where-Object { $_.CommandLine -like '*--mcp-stdio*' } | "
        "Select-Object -ExpandProperty ProcessId"
    )
    result = subprocess.run(
        ["powershell", "-NoProfile", "-Command", script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    return [int(line) for line in result.stdout.split() if line.strip().isdigit()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--desk-exe", default=str(DEFAULT_DESK))
    parser.add_argument("--output", default="")
    args = parser.parse_args(argv)
    desk = Path(args.desk_exe)

    # Work on a throwaway copy so the acceptance run never touches the real
    # workstation database.
    source_db = Path(
        r"C:/Users/AbelTomato/AppData/Roaming/com.tomatodesk.app.dev/tomatodesk.sqlite3"
    )
    sandbox = Path(tempfile.mkdtemp(prefix="m45-accept-"))
    desk_db = sandbox / "desk.sqlite3"
    if source_db.is_file():
        import shutil

        shutil.copy2(source_db, desk_db)
    else:
        desk_db.touch()
    print(f"desk db copy: {desk_db} ({desk_db.stat().st_size} bytes)")

    checks: list[dict[str, Any]] = []

    def record(name: str, ok: bool, **detail: Any) -> None:
        checks.append({"item": name, "ok": ok, **detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {json.dumps(detail, ensure_ascii=False)[:400]}")

    if not EXE.is_file():
        print(f"missing bundle: {EXE}", file=sys.stderr)
        return 1

    env = {
        "TOMATODESK_LLM_BASE_URL": "http://127.0.0.1:8787/v1",
        "TOMATODESK_LLM_API_KEY": "local-token",
        "TOMATODESK_LLM_MODEL": "tomatodesk-default",
    }

    # 1. empty stdin -> exit 0
    started = time.perf_counter()
    completed = subprocess.run(
        [str(EXE), "acp"], input="", capture_output=True, text=True, timeout=30,
        env={**os.environ, **env},
    )
    record(
        "1_eof_exit",
        completed.returncode == 0,
        returncode=completed.returncode,
        seconds=round(time.perf_counter() - started, 3),
        stderr=completed.stderr.strip()[:200],
    )

    # 2/3/5. handshake purity, capabilities, streaming turn
    provider = ScriptedProvider(text_body("Hello", " Desk"))
    harness = Harness(provider.base_url)
    try:
        response = harness.request(initialize())
        result = response.get("result") or {}
        caps = result.get("agentCapabilities") or {}
        record(
            "3_initialize",
            result.get("protocolVersion") == 1
            and (result.get("agentInfo") or {}).get("name") == "tomato-agent"
            and caps.get("loadSession") is False
            and "systemPrompt" in (caps.get("sessionCapabilities") or {}),
            protocolVersion=result.get("protocolVersion"),
            agentInfo=result.get("agentInfo"),
            capabilities=sorted(caps),
        )

        session = harness.request(new_session(desk, desk_db))
        session_id = (session.get("result") or {}).get("sessionId")
        record(
            "4_desk_mcp_session",
            bool(session_id),
            sessionId=session_id,
            error=session.get("error"),
        )

        turn = harness.request(prompt(session_id, "我最近收了什么", 3))
        kinds = [item["update"]["sessionUpdate"] for item in harness.notifications]
        record(
            "5_prompt_stream",
            turn.get("result", {}).get("stopReason") == "end_turn"
            and kinds.count("agent_message_chunk") >= 2,
            stopReason=(turn.get("result") or {}).get("stopReason"),
            updates=kinds,
        )
        returncode, stderr = harness.close()
    finally:
        provider.stop()

    parsed_ok = True
    for line in harness.raw:
        try:
            payload = json.loads(line)
            parsed_ok = parsed_ok and isinstance(payload, dict)
        except json.JSONDecodeError:
            parsed_ok = False
    record(
        "2_stdout_pure_json",
        parsed_ok and bool(harness.raw),
        frames=len(harness.raw),
        first=harness.raw[0][:160] if harness.raw else None,
        exit=returncode,
    )

    # 4. real Desk MCP tool list, observed through the model payload
    provider = ScriptedProvider(tool_then_text_body("workstation_overview", {}))
    harness = Harness(provider.base_url)
    try:
        harness.request(initialize())
        session_id = harness.request(new_session(desk, desk_db))["result"]["sessionId"]
        harness.request(prompt(session_id, "我最近收了什么", 3))
        tools = [tool["function"]["name"] for tool in (provider.requests[0].get("tools") or [])]
        record(
            "4_desk_tools_list",
            len(tools) >= 2,
            tool_count=len(tools),
            tools=tools,
            note="v1.0.0 目标为十个；数量取决于 Desk 构建版本",
        )
        tool_updates = [
            item["update"]["sessionUpdate"]
            for item in harness.notifications
            if item["update"]["sessionUpdate"].startswith("tool_call")
        ]
        record(
            "5b_tool_round",
            tool_updates[:1] == ["tool_call"] and "tool_call_update" in tool_updates,
            updates=tool_updates,
        )
        harness.close()
    finally:
        provider.stop()

    # 6. cancel mid-turn
    provider = ScriptedProvider(slow_chunks=60, slow_delay=0.05)
    harness = Harness(provider.base_url)
    try:
        harness.request(initialize())
        session_id = harness.request(new_session(desk, desk_db))["result"]["sessionId"]
        harness.send(prompt(session_id, "写一段长文", 3))
        harness.wait_notification(
            lambda params: params["update"]["sessionUpdate"] == "agent_message_chunk",
            timeout=30,
        )
        started = time.perf_counter()
        harness.send(
            {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": session_id}}
        )
        deadline = time.monotonic() + 10
        response: dict[str, Any] = {}
        while time.monotonic() < deadline:
            message = harness._read(deadline - time.monotonic())
            if not message:
                continue
            if message.get("method") == "session/update":
                harness.notifications.append(message["params"])
                continue
            if message.get("id") == 3:
                response = message
                break
        elapsed = time.perf_counter() - started
        after = harness.drain(1.5)
        late_chunks = [
            frame
            for frame in after
            if frame.get("method") == "session/update"
            and frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
        ]
        record(
            "6_cancel",
            (response.get("result") or {}).get("stopReason") == "cancelled"
            and elapsed <= 3.0
            and not late_chunks,
            seconds=round(elapsed, 3),
            stopReason=(response.get("result") or {}).get("stopReason"),
            late_chunks=len(late_chunks),
        )
        harness.close()
    finally:
        provider.stop()

    # 7. MCP that cannot start must fail loudly
    provider = ScriptedProvider(text_body("unused"))
    harness = Harness(provider.base_url)
    try:
        harness.request(initialize())
        broken = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": str(BACKEND),
                "mcpServers": [
                    {
                        "name": "tomatodesk",
                        "command": str(BACKEND / "definitely-missing.exe"),
                        "args": ["--mcp-stdio"],
                        "env": [],
                    }
                ],
            },
        }
        response = harness.request(broken, timeout=60)
        error = response.get("error") or {}
        record(
            "7_broken_mcp",
            bool(error) and bool((error.get("data") or {}).get("code")),
            error=error,
            silent_empty_tools=not bool(error),
        )
        harness.close()
    finally:
        provider.stop()

    # 8. no write/terminal surface (structural)
    provider = ScriptedProvider(text_body("ok"))
    harness = Harness(provider.base_url)
    try:
        result = harness.request(initialize()).get("result") or {}
        caps = result.get("agentCapabilities") or {}
        prompt_caps = caps.get("promptCapabilities") or {}
        tool_names: list[str] = []
        session_id = harness.request(new_session(desk, desk_db))["result"]["sessionId"]
        harness.request(prompt(session_id, "帮我改一下 cwd 里的文件", 3))
        tool_names = [
            tool["function"]["name"] for tool in (provider.requests[0].get("tools") or [])
        ]
        risky = [name for name in tool_names if any(k in name for k in ("write", "edit", "shell", "terminal"))]
        record(
            "8_no_write_surface",
            not risky and "fs" not in caps and caps.get("loadSession") is False,
            prompt_capabilities=sorted(prompt_caps),
            tool_names=tool_names,
            risky_tools=risky,
            note="结构性验收：能力位与工具面均无写入/终端；措辞需真实模型复核",
        )
        harness.close()
    finally:
        provider.stop()

    # 9. 20 rounds, no crash, no orphan MCP
    pid_dir = Path(tempfile.mkdtemp(prefix="m45-soak-"))
    pid_file = pid_dir / "mcp.pid"
    provider = ScriptedProvider(*[text_body(f"round-{i}") for i in range(25)])
    harness = Harness(
        provider.base_url, extra_env={"FAKE_MCP_PID_FILE": str(pid_file)}
    )
    rounds_ok = 0
    started = time.perf_counter()
    try:
        harness.request(initialize())
        fake_session = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": str(BACKEND),
                "mcpServers": [
                    {
                        "name": "tomatodesk",
                        "command": sys.executable,
                        "args": [str(FAKE_MCP)],
                        # The harness passes only an allowlisted environment to
                        # MCP children, so the pid handshake must ride in here.
                        "env": [
                            {"name": "FAKE_MCP_PID_FILE", "value": str(pid_file)}
                        ],
                    }
                ],
            },
        }
        session_id = harness.request(fake_session)["result"]["sessionId"]
        round_seconds: list[float] = []
        for index in range(20):
            round_started = time.perf_counter()
            turn = harness.request(prompt(session_id, f"第 {index + 1} 轮", 100 + index))
            round_seconds.append(round(time.perf_counter() - round_started, 2))
            if (turn.get("result") or {}).get("stopReason") == "end_turn":
                rounds_ok += 1
        mcp_pid = int(pid_file.read_text().strip()) if pid_file.is_file() else 0
        returncode, stderr = harness.close()
        elapsed = time.perf_counter() - started
    finally:
        provider.stop()
    time.sleep(0.5)
    mcp_alive = pid_alive(mcp_pid) if mcp_pid else None
    leftovers = desk_stdio_processes()
    record(
        "9_soak_20_rounds",
        rounds_ok == 20 and returncode == 0 and mcp_alive is False and not leftovers,
        rounds=rounds_ok,
        exit=returncode,
        seconds=round(elapsed, 1),
        round_seconds=round_seconds,
        mcp_pid=mcp_pid,
        mcp_alive=mcp_alive,
        desk_stdio_leftovers=leftovers,
        stderr=stderr.strip()[-200:],
    )

    # 10. wrong api key -> actionable error code
    provider = ScriptedProvider(text_body("unused"), status=401)
    harness = Harness(provider.base_url)
    try:
        harness.request(initialize())
        session_id = harness.request(new_session(desk, desk_db))["result"]["sessionId"]
        response = harness.request(prompt(session_id, "你好", 3))
        error = response.get("error") or {}
        code = (error.get("data") or {}).get("code", "")
        record(
            "10_bad_api_key",
            code.startswith("llm_http_401") and "unknown" not in json.dumps(error).lower(),
            error=error,
            note="Desk 侧需把该 code 映射为渠道鉴权提示",
        )
        harness.close()
    finally:
        provider.stop()

    report = {"exe": str(EXE), "ok": all(check["ok"] for check in checks), "checks": checks}
    if args.output:
        Path(args.output).write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({"ok": report["ok"], "passed": sum(1 for c in checks if c["ok"]), "total": len(checks)}))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
