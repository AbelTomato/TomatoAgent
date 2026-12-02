import json
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": 1,
        "clientCapabilities": {
            "fs": {"readTextFile": False, "writeTextFile": False},
            "terminal": False,
            "plan": {},
        },
        "clientInfo": {"name": "tomatodesk", "version": "0.9.3"},
    },
}
ENVIRONMENT = {
    "TOMATODESK_LLM_BASE_URL": "http://127.0.0.1:8787/v1",
    "TOMATODESK_LLM_API_KEY": "local-token",
    "TOMATODESK_LLM_MODEL": "tomatodesk-default",
}
FAKE_MCP = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"


def session_new(command, request_id=2):
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "session/new",
        "params": {
            "cwd": str(BACKEND),
            "mcpServers": [
                {
                    "name": "tomatodesk",
                    "command": command,
                    "args": [str(FAKE_MCP)],
                    "env": [{"name": "TOMATODESK_DB_PATH", "value": "C:/Data/desk.db"}],
                }
            ],
        },
    }


def harness_environment(**overrides):
    environment = dict(os.environ)
    environment.update(ENVIRONMENT)
    environment.update(overrides)
    environment["PYTHONPATH"] = str(BACKEND)
    environment["PYTHONUNBUFFERED"] = "1"
    return environment


def run_harness(arguments, stdin_text, environment):
    return subprocess.run(
        [sys.executable, "-m", "app.cli", *arguments],
        cwd=BACKEND,
        env=environment,
        input=stdin_text,
        text=True,
        capture_output=True,
        timeout=30,
    )


def interact(payloads, environment, timeout=30):
    """Send requests one at a time, like Desk does.

    ACP stops reading after stdin reaches EOF, so batching every request into
    one write races the response loop; the real client waits for each reply.
    """

    process = subprocess.Popen(
        [sys.executable, "-m", "app.cli", "acp"],
        cwd=BACKEND,
        env=environment,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    lines: queue.Queue[str | None] = queue.Queue()

    def pump():
        for line in process.stdout:
            lines.put(line)
        lines.put(None)

    threading.Thread(target=pump, daemon=True).start()
    responses = []
    raw: list[str] = []
    try:
        for payload in payloads:
            process.stdin.write(json.dumps(payload) + "\n")
            process.stdin.flush()
            responses.append(read_response(lines, payload["id"], timeout, raw))
        process.stdin.close()
        process.wait(timeout=timeout)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
    return responses, process.returncode, process.stderr.read(), raw


def read_response(lines, request_id, timeout, raw):
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"no response for request {request_id}")
        line = lines.get(timeout=remaining)
        if line is None:
            raise RuntimeError(f"harness exited before responding to {request_id}")
        if line.strip():
            raw.append(line.strip())
        payload = json.loads(line)
        if payload.get("id") == request_id:
            return payload


def test_initialize_handshake_and_clean_exit():
    responses, returncode, stderr, raw = interact([INITIALIZE], harness_environment())

    assert returncode == 0, stderr
    assert raw, stderr
    for line in raw:
        json.loads(line)

    response = responses[0]
    assert response["id"] == 1
    assert response["result"]["protocolVersion"] == 1
    assert response["result"]["agentInfo"]["name"] == "tomato-agent"
    assert response["result"]["agentCapabilities"]["loadSession"] is False
    assert "systemPrompt" in response["result"]["agentCapabilities"]["sessionCapabilities"]
    assert response["result"]["authMethods"] == []


def test_missing_config_exits_with_code_two():
    environment = harness_environment()
    environment.pop("TOMATODESK_LLM_MODEL")

    result = run_harness(["acp"], "", environment)

    assert result.returncode == 2
    assert "missing config: TOMATODESK_LLM_MODEL" in result.stderr
    assert result.stdout == ""


def test_version_does_not_require_configuration():
    environment = harness_environment()
    for name in list(ENVIRONMENT):
        environment.pop(name)

    result = run_harness(["version"], "", environment)

    assert result.returncode == 0
    assert result.stdout.strip()


def test_session_new_connects_to_mcp():
    responses, returncode, stderr, _ = interact(
        [INITIALIZE, session_new(sys.executable)],
        harness_environment(),
    )

    assert returncode == 0, stderr
    assert responses[1]["result"]["sessionId"]


def test_session_new_reports_mcp_startup_failure():
    responses, returncode, stderr, _ = interact(
        [INITIALIZE, session_new("definitely-not-a-real-binary-tomato")],
        harness_environment(),
    )

    assert returncode == 0, stderr
    assert responses[1]["error"]["code"] == -32603
    assert responses[1]["error"]["data"] == {"code": "mcp_startup_failed"}
