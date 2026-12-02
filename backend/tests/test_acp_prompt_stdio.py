"""Prompt over the real stdio transport, against a local SSE provider.

The in-process tests cover the loop; this one covers the part only the SDK can
get wrong — JSON-RPC routing of ``session/prompt`` and the shape of the
``session/update`` notifications Desk will actually receive.
"""

import json
import os
import queue
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
FAKE_MCP = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"


def event(delta, finish=None):
    return "data: " + json.dumps(
        {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
    ) + "\n\n"


SSE_BODY = event({"content": "Hello"}) + event({"content": " Desk"}, "stop") + "data: [DONE]\n\n"


class ProviderHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        self.rfile.read(length)
        body = SSE_BODY.encode()
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        return


class Harness:
    """One ``tomato-agent acp`` process, driven request by request."""

    def __init__(self, base_url, timeout=30):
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

    def _pump(self):
        for line in self.process.stdout:
            self._lines.put(line)
        self._lines.put(None)

    def request(self, payload):
        self.process.stdin.write(json.dumps(payload) + "\n")
        self.process.stdin.flush()
        deadline = time.monotonic() + self.timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"no response for request {payload['id']}")
            line = self._lines.get(timeout=remaining)
            if line is None:
                raise RuntimeError(f"harness exited before responding to {payload['id']}")
            if not line.strip():
                continue
            self.raw.append(line.strip())
            message = json.loads(line)
            if message.get("method") == "session/update":
                self.notifications.append(message["params"])
                continue
            if message.get("id") == payload["id"]:
                return message

    def close(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait(timeout=self.timeout)
        return self.process.returncode, self.process.stderr.read()


def initialize(request_id=1):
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


def new_session(request_id=2):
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
                    "env": [],
                }
            ],
        },
    }


def test_prompt_streams_chunks_and_reports_stop_reason():
    server = ThreadingHTTPServer(("127.0.0.1", 0), ProviderHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    harness = Harness(f"http://127.0.0.1:{server.server_address[1]}/v1")
    try:
        harness.request(initialize())
        session_id = harness.request(new_session())["result"]["sessionId"]
        result = harness.request(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{"type": "text", "text": "hi"}],
                },
            }
        )
        returncode, stderr = harness.close()
    finally:
        server.shutdown()

    assert returncode == 0, stderr
    for line in harness.raw:
        json.loads(line)

    assert result["result"]["stopReason"] == "end_turn"
    kinds = [item["update"]["sessionUpdate"] for item in harness.notifications]
    assert kinds == ["agent_message_chunk", "agent_message_chunk"]
    assert [item["sessionId"] for item in harness.notifications] == [session_id, session_id]
    assert harness.notifications[0]["update"]["content"]["text"] == "Hello"
    assert harness.notifications[1]["update"]["content"]["text"] == " Desk"
