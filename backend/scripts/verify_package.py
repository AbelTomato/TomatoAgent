"""Smoke-check a built ``tomato-agent`` onedir bundle.

Run after ``pyinstaller --clean --noconfirm tomato-agent.spec``:

    python scripts/verify_package.py

The script treats the bundle as Desk would: spawn the executable with an
absolute path, speak ACP over stdin/stdout, and assert the M4.5 acceptance
numbers (handshake under a second, artifact under 60 MB, no HTTP server stack).
Exit code 1 on any failed check, so CI can gate on it.
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
DEFAULT_EXE = BACKEND / "dist" / "tomato-agent" / "tomato-agent.exe"
FAKE_MCP = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"

SIZE_LIMIT_MB = 60.0
HANDSHAKE_LIMIT_SECONDS = 1.0

# Top-level packages that must not be frozen into the archive. Pure-Python
# modules live inside the PYZ, so scanning directories is not enough.
FORBIDDEN_MODULES = (
    "fastapi",
    "uvicorn",
    "starlette",
    "sse_starlette",
    "aiosqlite",
    "tiktoken",
    "mcp",
    "mcp_types",
)

# Legacy engine packages: the harness may only reach app.harness / app.acp /
# app.llm / app.agent.models.
LEGACY_MODULES = (
    "app.api",
    "app.application",
    "app.assistant",
    "app.artifacts",
    "app.desktop",
    "app.engine",
    "app.evals",
    "app.execution",
    "app.github",
    "app.knowledge",
    "app.memory",
    "app.observability",
    "app.projects",
    "app.runs",
    "app.sessions",
    "app.settings",
    "app.workspaces",
    "app.writing",
)

ENVIRONMENT = {
    "TOMATODESK_LLM_BASE_URL": "http://127.0.0.1:8787/v1",
    "TOMATODESK_LLM_API_KEY": "local-token",
    "TOMATODESK_LLM_MODEL": "tomatodesk-default",
}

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


def bundle_size_mb(root: Path) -> float:
    total = sum(item.stat().st_size for item in root.rglob("*") if item.is_file())
    return round(total / (1024 * 1024), 2)


def frozen_modules(exe: Path) -> list[str] | None:
    """List modules inside the PYZ archive, or ``None`` if PyInstaller is absent.

    Pure-Python modules are compiled into the PYZ embedded in the executable, so
    a filename scan cannot see them. PyInstaller is present in the build venv,
    which is where this script is meant to run.
    """

    try:
        import tempfile

        from PyInstaller.archive.readers import CArchiveReader, ZlibArchiveReader
    except ImportError:
        return None

    archive = CArchiveReader(str(exe))
    name = next((entry for entry in archive.toc if entry.startswith("PYZ")), None)
    if name is None:
        return None
    payload = archive.extract(name)
    handle, path = tempfile.mkstemp(suffix=".pyz")
    os.close(handle)
    try:
        Path(path).write_bytes(payload)
        return sorted(ZlibArchiveReader(path).toc)
    finally:
        Path(path).unlink(missing_ok=True)


def module_audit(exe: Path, bundle: Path) -> dict:
    modules = frozen_modules(exe)
    if modules is None:
        # Fall back to the on-disk tree; weaker, but still catches native parts.
        hits = [
            str(item.relative_to(bundle))
            for item in bundle.rglob("*")
            if item.name.split(".")[0].lower() in FORBIDDEN_MODULES
        ]
        return {"name": "module_audit", "ok": not hits, "mode": "filesystem", "hits": hits[:10]}

    forbidden = [
        module
        for module in modules
        if module.split(".")[0] in FORBIDDEN_MODULES
    ]
    legacy = [
        module
        for module in modules
        if any(module == name or module.startswith(name + ".") for name in LEGACY_MODULES)
    ]
    reached = sorted({module.split(".")[0] for module in modules if module.startswith("app.")})
    return {
        "name": "module_audit",
        "ok": not forbidden and not legacy,
        "mode": "pyz",
        "frozen_modules": len(modules),
        "forbidden": forbidden[:10],
        "legacy": legacy[:10],
        "app_packages": reached,
    }


def read_frame(lines: "queue.Queue[str | None]", request_id: int, timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"no response for request {request_id}")
        line = lines.get(timeout=remaining)
        if line is None:
            raise RuntimeError(f"bundle exited before answering request {request_id}")
        if not line.strip():
            continue
        payload = json.loads(line)  # every stdout line must be a protocol frame
        if payload.get("id") == request_id:
            return payload


def spawn(exe: Path, cwd: Path) -> tuple[subprocess.Popen, "queue.Queue[str | None]"]:
    environment = dict(os.environ)
    environment.update(ENVIRONMENT)
    process = subprocess.Popen(
        [str(exe), "acp"],
        cwd=str(cwd),
        env=environment,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    lines: "queue.Queue[str | None]" = queue.Queue()

    def pump() -> None:
        assert process.stdout is not None
        for line in process.stdout:
            lines.put(line)
        lines.put(None)

    threading.Thread(target=pump, daemon=True).start()
    return process, lines


def check_version(exe: Path, cwd: Path) -> dict:
    started = time.monotonic()
    result = subprocess.run(
        [str(exe), "version"],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        timeout=60,
    )
    elapsed = round(time.monotonic() - started, 3)
    ok = result.returncode == 0 and bool(result.stdout.strip())
    return {
        "name": "version",
        "ok": ok,
        "seconds": elapsed,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip()[:400],
    }


def check_handshake(exe: Path, cwd: Path, runs: int = 5) -> dict:
    """Spawn like Desk does and time ``initialize``.

    A single run on Windows is dominated by antivirus and disk noise (±0.15 s),
    so the budget is checked against the median of several cold starts; every
    sample is reported so a regression cannot hide behind the median.
    """

    samples: list[float] = []
    last: dict = {}
    for _ in range(runs):
        started = time.monotonic()
        process, lines = spawn(exe, cwd)
        try:
            assert process.stdin is not None
            process.stdin.write(json.dumps(INITIALIZE) + "\n")
            process.stdin.flush()
            last = read_frame(lines, 1, timeout=30)
            samples.append(round(time.monotonic() - started, 3))
            process.stdin.close()
            process.wait(timeout=15)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        last["returncode"] = process.returncode

    ordered = sorted(samples)
    median = ordered[len(ordered) // 2]
    result = last.get("result") or {}
    ok = (
        result.get("protocolVersion") == 1
        and result.get("agentInfo", {}).get("name") == "tomato-agent"
        and median < HANDSHAKE_LIMIT_SECONDS
        and last.get("returncode") == 0
    )
    return {
        "name": "initialize",
        "ok": ok,
        "median_seconds": median,
        "samples": samples,
        "limit_seconds": HANDSHAKE_LIMIT_SECONDS,
        "protocolVersion": result.get("protocolVersion"),
        "returncode": last.get("returncode"),
    }


def check_session_new(exe: Path, cwd: Path, python: str) -> dict:
    """Prove the frozen binary can spawn an MCP child process."""

    request = {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "session/new",
        "params": {
            "cwd": str(BACKEND),
            "mcpServers": [
                {
                    "name": "tomatodesk",
                    "command": python,
                    "args": [str(FAKE_MCP)],
                    "env": [{"name": "TOMATODESK_DB_PATH", "value": "C:/Data/desk.db"}],
                }
            ],
        },
    }
    process, lines = spawn(exe, cwd)
    try:
        assert process.stdin is not None
        process.stdin.write(json.dumps(INITIALIZE) + "\n")
        process.stdin.flush()
        read_frame(lines, 1, timeout=30)
        process.stdin.write(json.dumps(request) + "\n")
        process.stdin.flush()
        response = read_frame(lines, 2, timeout=60)
        process.stdin.close()
        process.wait(timeout=15)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
    session_id = (response.get("result") or {}).get("sessionId")
    return {
        "name": "session/new",
        "ok": bool(session_id),
        "sessionId": session_id,
        "error": response.get("error"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="verify the tomato-agent onedir bundle")
    parser.add_argument("--exe", default=str(DEFAULT_EXE), help="path to tomato-agent.exe")
    parser.add_argument("--skip-mcp", action="store_true", help="skip the session/new check")
    parser.add_argument("--size-limit-mb", type=float, default=SIZE_LIMIT_MB)
    arguments = parser.parse_args(argv)

    exe = Path(arguments.exe).resolve()
    if not exe.is_file():
        print(f"missing bundle: {exe}", file=sys.stderr)
        return 1

    bundle = exe.parent
    checks = [check_version(exe, BACKEND), check_handshake(exe, BACKEND)]
    if not arguments.skip_mcp:
        checks.append(check_session_new(exe, BACKEND, sys.executable))

    size = bundle_size_mb(bundle)
    checks.append(
        {
            "name": "size",
            "ok": size < arguments.size_limit_mb,
            "size_mb": size,
            "limit_mb": arguments.size_limit_mb,
        }
    )
    checks.append(module_audit(exe, bundle))

    report = {"bundle": str(bundle), "ok": all(check["ok"] for check in checks), "checks": checks}
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
