"""M4.4: process lifecycle over the real stdio transport.

Desk spawns ``tomato-agent acp`` and closes its stdin when the window goes
away. That must end the process inside five seconds with exit code 0 and leave
no MCP child behind. ``session/cancel`` must end the turn as ``cancelled``
without a single frame after the response.
"""

from __future__ import annotations

import ctypes
import json
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

from slow_provider import SlowProvider

BACKEND = Path(__file__).resolve().parents[1]
FAKE_MCP = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"
STILL_ACTIVE = 259


class Harness:
    """One ``tomato-agent acp`` process with notification-aware reads."""

    def __init__(self, base_url: str, *, timeout: float = 20.0) -> None:
        environment = dict(os.environ)
        environment.update(
            {
                "TOMATODESK_LLM_BASE_URL": base_url,
                "TOMATODESK_LLM_API_KEY": "local-token",
                "TOMATODESK_LLM_MODEL": "tomatodesk-default",
                "PYTHONPATH": str(BACKEND),
                "PYTHONUNBUFFERED": "1",
            }
        )
        self.timeout = timeout
        self.raw: list[str] = []
        self.notifications: list[dict] = []
        self.process = subprocess.Popen(
            [sys.executable, "-m", "app.cli", "acp"],
            cwd=BACKEND,
            env=environment,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self._lines: queue.Queue[str | None] = queue.Queue()
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self) -> None:
        for line in self.process.stdout:
            self._lines.put(line)
        self._lines.put(None)

    def send(self, payload: dict) -> None:
        self.process.stdin.write(json.dumps(payload) + "\n")
        self.process.stdin.flush()

    def _read(self, timeout: float) -> dict:
        try:
            line = self._lines.get(timeout=timeout)
        except queue.Empty:
            raise AssertionError("harness produced no frame in time") from None
        if line is None:
            raise AssertionError("harness exited before sending the expected frame")
        text = line.strip()
        if not text:
            return self._read(timeout)
        self.raw.append(text)
        return json.loads(text)

    def _collect(self, message: dict) -> bool:
        if message.get("method") == "session/update":
            self.notifications.append(message["params"])
            return True
        return False

    def request(self, payload: dict, *, timeout: float | None = None) -> dict:
        self.send(payload)
        return self.wait_response(payload["id"], timeout=timeout)

    def wait_response(self, request_id: int, *, timeout: float | None = None) -> dict:
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f"no response for request {request_id}")
            message = self._read(remaining)
            if self._collect(message):
                continue
            if message.get("id") == request_id:
                return message

    def wait_for_notifications(self, count: int, *, timeout: float | None = None) -> None:
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while len(self.notifications) < count:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f"only {len(self.notifications)} updates arrived")
            if not self._collect(self._read(remaining)):
                # A response nobody is waiting for would hide a broken turn.
                raise AssertionError(f"unexpected frame: {self.raw[-1]}")

    def close_stdin(self) -> None:
        self.process.stdin.close()

    def wait(self, timeout: float) -> int:
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
            raise AssertionError(f"harness did not exit within {timeout}s") from None

    def stderr(self) -> str:
        try:
            return self.process.stderr.read()
        except Exception:  # pragma: no cover - diagnostics only
            return ""


def initialize(request_id: int = 1) -> dict:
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


def new_session(pid_file: Path, request_id: int = 2) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/new",
        "params": {
            "cwd": str(BACKEND),
            "mcpServers": [
                {
                    "name": "tomatodesk",
                    "command": sys.executable,
                    "args": [str(FAKE_MCP)],
                    "env": [{"name": "FAKE_MCP_PID_FILE", "value": str(pid_file)}],
                }
            ],
        },
    }


def prompt_request(session_id: str, request_id: int = 3) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/prompt",
        "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": "hi"}]},
    }


def cancel_notification(session_id: str) -> dict:
    return {
        "jsonrpc": "2.0",
        "method": "session/cancel",
        "params": {"sessionId": session_id},
    }


def process_alive(pid: int) -> bool:
    if os.name == "nt":
        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == STILL_ACTIVE
        finally:
            ctypes.windll.kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def wait_for_exit(pid: int, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not process_alive(pid):
            return True
        time.sleep(0.05)
    return not process_alive(pid)


def test_cancel_ends_the_turn_and_stops_the_stream(tmp_path):
    provider = SlowProvider(chunks=40, delay=0.1)
    base_url = provider.start()
    harness = Harness(base_url)
    try:
        harness.request(initialize())
        session_id = harness.request(new_session(tmp_path / "mcp.pid"))["result"]["sessionId"]
        harness.send(prompt_request(session_id))
        harness.wait_for_notifications(1)

        started = time.monotonic()
        harness.send(cancel_notification(session_id))
        response = harness.wait_response(3, timeout=2.0)
        elapsed = time.monotonic() - started

        assert response["result"]["stopReason"] == "cancelled"
        assert elapsed < 2.0

        delivered = len(harness.notifications)
        time.sleep(0.5)
        assert len(harness.notifications) == delivered, "chunks arrived after cancel"

        harness.close_stdin()
        assert harness.wait(5.0) == 0
    finally:
        provider.stop()
        if harness.process.poll() is None:
            harness.process.kill()

    for line in harness.raw:
        json.loads(line)


def test_stdin_eof_during_a_turn_exits_zero_without_mcp_children(tmp_path):
    provider = SlowProvider(chunks=40, delay=0.1)
    base_url = provider.start()
    pid_file = tmp_path / "mcp.pid"
    harness = Harness(base_url)
    try:
        harness.request(initialize())
        session_id = harness.request(new_session(pid_file))["result"]["sessionId"]
        harness.send(prompt_request(session_id))
        harness.wait_for_notifications(1)

        started = time.monotonic()
        harness.close_stdin()
        returncode = harness.wait(5.0)
        elapsed = time.monotonic() - started

        assert returncode == 0, harness.stderr()
        assert elapsed < 5.0
        assert pid_file.exists(), "the MCP child never started"
        assert wait_for_exit(int(pid_file.read_text()), 3.0), "MCP child survived its parent"
    finally:
        provider.stop()
        if harness.process.poll() is None:
            harness.process.kill()


def test_stdin_eof_while_idle_exits_zero(tmp_path):
    provider = SlowProvider(chunks=1, delay=0.0)
    base_url = provider.start()
    pid_file = tmp_path / "mcp.pid"
    harness = Harness(base_url)
    try:
        harness.request(initialize())
        harness.request(new_session(pid_file))

        started = time.monotonic()
        harness.close_stdin()
        returncode = harness.wait(5.0)
        elapsed = time.monotonic() - started

        assert returncode == 0, harness.stderr()
        assert elapsed < 5.0
        assert wait_for_exit(int(pid_file.read_text()), 3.0), "MCP child survived its parent"
    finally:
        provider.stop()
        if harness.process.poll() is None:
            harness.process.kill()
