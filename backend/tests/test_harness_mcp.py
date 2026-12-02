import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.harness.mcp import McpError, McpServerSpec, McpSession, spec_from_acp

BACKEND = Path(__file__).resolve().parents[1]
FAKE_SERVER = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"


def spec(**overrides):
    values = {
        "name": "fake",
        "command": sys.executable,
        "args": (str(FAKE_SERVER),),
        "cwd": str(BACKEND),
    }
    values.update(overrides)
    return McpServerSpec(**values)


@pytest.mark.asyncio
async def test_lists_tools_and_strips_schema_marker():
    session = McpSession(spec())
    try:
        tools = await session.start()
    finally:
        await session.close()

    assert [tool.name for tool in tools] == ["search_workstation", "get_capture"]
    assert tools[0].description == "Search captures and notes"
    assert tools[0].parameters["type"] == "object"
    assert "$schema" not in tools[0].parameters


@pytest.mark.asyncio
async def test_calls_a_tool_and_returns_its_text():
    session = McpSession(spec())
    try:
        await session.start()
        result = await session.call_tool("search_workstation", {"query": "tomato"})
    finally:
        await session.close()

    assert '"query": "tomato"' in result


@pytest.mark.asyncio
async def test_tool_error_is_marked_for_the_model():
    session = McpSession(spec())
    try:
        await session.start()
        result = await session.call_tool("fail", {})
    finally:
        await session.close()

    assert '"isError": true' in result
    assert "tool exploded" in result


@pytest.mark.asyncio
async def test_startup_failure_is_reported():
    session = McpSession(
        spec(command="definitely-not-a-real-binary-tomato", args=())
    )

    with pytest.raises(McpError, match="mcp_startup_failed"):
        await session.start()
    await session.close()


def test_spec_from_acp_accepts_typed_env_list():
    server = SimpleNamespace(
        name="tomatodesk",
        command="C:/Apps/tomatodesk.exe",
        args=["--mcp-stdio"],
        env=[
            SimpleNamespace(name="TOMATODESK_DB_PATH", value="C:/Data/desk.db"),
        ],
    )

    converted = spec_from_acp(server, cwd="C:/sandbox")

    assert converted.command == "C:/Apps/tomatodesk.exe"
    assert converted.env == {"TOMATODESK_DB_PATH": "C:/Data/desk.db"}
    assert converted.cwd == "C:/sandbox"


def test_spec_from_acp_rejects_http_transport():
    server = SimpleNamespace(name="remote", url="https://example.test/mcp")

    with pytest.raises(McpError, match="unsupported_mcp_transport"):
        spec_from_acp(server, cwd=None)
