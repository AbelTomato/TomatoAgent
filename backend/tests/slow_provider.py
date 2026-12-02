"""A deliberately slow SSE provider.

Cancellation and shutdown can only be tested against a stream that is still
running, and ``httpx.MockTransport`` hands over a complete body at once. This
server streams one chunk per interval over chunked encoding, so a test can
cancel a turn while the provider is mid-answer.
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class SlowProvider:
    def __init__(self, *, chunks: int = 40, delay: float = 0.1, prefix: str = "chunk-") -> None:
        self.chunks = chunks
        self.delay = delay
        self.prefix = prefix
        self.requests: list[dict[str, Any]] = []
        self._server: ThreadingHTTPServer | None = None

    def start(self) -> str:
        provider = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802 - http.server API
                length = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(length)
                try:
                    provider.requests.append(json.loads(raw or b"{}"))
                except json.JSONDecodeError:
                    provider.requests.append({})
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.send_header("transfer-encoding", "chunked")
                self.end_headers()
                try:
                    self._stream()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    # The agent cancelled and closed the socket; that is the point.
                    pass
                self.close_connection = True

            def _stream(self) -> None:
                for index in range(provider.chunks):
                    self._event(
                        {"choices": [{"index": 0, "delta": {"content": f"{provider.prefix}{index} "}}]}
                    )
                    time.sleep(provider.delay)
                self._event(
                    {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
                )
                self._event(None)
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()

            def _event(self, payload: dict[str, Any] | None) -> None:
                body = "data: [DONE]\n\n" if payload is None else (
                    "data: " + json.dumps(payload) + "\n\n"
                )
                data = body.encode()
                self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                self.wfile.flush()

            def log_message(self, *args: Any) -> None:
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        self._server = server
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{server.server_address[1]}/v1"

    def stop(self) -> None:
        server = self._server
        self._server = None
        if server is None:
            return
        server.shutdown()
        server.server_close()
