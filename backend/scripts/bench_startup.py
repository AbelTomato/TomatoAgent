"""Characterise startup cost of the built bundle on this machine.

Runs ``version`` and ``initialize`` alternately so a cold-cache or antivirus
warm-up shows up as a trend rather than being averaged away.
"""

from __future__ import annotations

import json
import os
import queue
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
EXE = BACKEND / "dist" / "tomato-agent" / "tomato-agent.exe"

ENV = {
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
        },
        "clientInfo": {"name": "tomatodesk", "version": "0.9.3"},
    },
}


def timed_version() -> float:
    started = time.perf_counter()
    subprocess.run([str(EXE), "version"], capture_output=True, timeout=60)
    return time.perf_counter() - started


def timed_initialize() -> float:
    environment = dict(os.environ)
    environment.update(ENV)
    started = time.perf_counter()
    process = subprocess.Popen(
        [str(EXE), "acp"],
        cwd=str(BACKEND),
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
    try:
        assert process.stdin is not None
        process.stdin.write(json.dumps(INITIALIZE) + "\n")
        process.stdin.flush()
        while True:
            line = lines.get(timeout=30)
            if line is None:
                raise RuntimeError("bundle exited before initialize")
            if not line.strip():
                continue
            if json.loads(line).get("id") == 1:
                break
        elapsed = time.perf_counter() - started
        process.stdin.close()
        process.wait(timeout=15)
        return elapsed
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def main() -> int:
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    versions: list[float] = []
    handshakes: list[float] = []
    for index in range(rounds):
        versions.append(round(timed_version(), 3))
        handshakes.append(round(timed_initialize(), 3))
        print(f"round {index + 1}: version={versions[-1]:.3f}s initialize={handshakes[-1]:.3f}s")
    print(
        json.dumps(
            {
                "version": {
                    "samples": versions,
                    "median": statistics.median(versions),
                    "min": min(versions),
                },
                "initialize": {
                    "samples": handshakes,
                    "median": statistics.median(handshakes),
                    "min": min(handshakes),
                },
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
