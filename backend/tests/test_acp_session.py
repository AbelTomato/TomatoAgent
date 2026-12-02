import sys
from pathlib import Path

import pytest
from acp import RequestError
from acp.schema import McpServerStdio, SystemPrompt, TextContentBlock

from app.acp.server import TomatoAgent
from app.harness.config import HarnessConfig
from app.harness.prompt import BASE_INSTRUCTION, SNAPSHOT_HEADER

BACKEND = Path(__file__).resolve().parents[1]
FAKE_SERVER = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"
CONFIG = HarnessConfig(
    base_url="http://127.0.0.1:8787/v1",
    model="tomatodesk-default",
    api_key="local-token",
)


def fake_server(name="tomatodesk"):
    return McpServerStdio(
        name=name,
        command=sys.executable,
        args=[str(FAKE_SERVER)],
        env=[],
    )


@pytest.mark.asyncio
async def test_session_exposes_mcp_tools_and_appends_snapshot():
    agent = TomatoAgent(CONFIG)
    try:
        response = await agent.new_session(
            cwd=str(BACKEND),
            mcp_servers=[fake_server()],
            system_prompt=SystemPrompt(
                mode="append",
                content=[TextContentBlock(text="snapshot-v1 captures=3")],
            ),
        )
        state = agent.session(response.session_id)
    finally:
        await agent.aclose()

    assert state is not None
    assert [tool.name for tool in state.tools] == [
        "search_workstation",
        "get_capture",
    ]
    assert state.system_message.role == "system"
    assert state.system_message.content.startswith(BASE_INSTRUCTION)
    assert SNAPSHOT_HEADER in state.system_message.content
    assert "snapshot-v1 captures=3" in state.system_message.content


@pytest.mark.asyncio
async def test_session_without_mcp_has_no_tools():
    agent = TomatoAgent(CONFIG)
    try:
        response = await agent.new_session(cwd=str(BACKEND))
        state = agent.session(response.session_id)
    finally:
        await agent.aclose()

    assert state is not None
    assert state.tools == []
    assert state.system_message.content == BASE_INSTRUCTION


@pytest.mark.asyncio
async def test_mcp_startup_failure_fails_the_session():
    agent = TomatoAgent(CONFIG)
    broken = McpServerStdio(
        name="broken",
        command="definitely-not-a-real-binary-tomato",
        args=[],
        env=[],
    )

    with pytest.raises(RequestError) as caught:
        await agent.new_session(cwd=str(BACKEND), mcp_servers=[broken])
    await agent.aclose()

    assert caught.value.code == -32603
    assert caught.value.data == {"code": "mcp_startup_failed"}
