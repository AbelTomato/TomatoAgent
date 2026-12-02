"""End-to-end prompt turns: fake provider SSE + real fake MCP subprocess."""

import json
import sys
from pathlib import Path

import httpx
import pytest
from acp import RequestError
from acp.schema import McpServerStdio, TextContentBlock

from app.acp.server import TomatoAgent
from app.harness.config import HarnessConfig

BACKEND = Path(__file__).resolve().parents[1]
FAKE_SERVER = BACKEND / "tests" / "fixtures" / "fake_mcp_server.py"
CONFIG = HarnessConfig(
    base_url="http://127.0.0.1:8787/v1",
    model="tomatodesk-default",
    api_key="local-token",
)


def sse(*events):
    lines = ["data: " + json.dumps(event) for event in events]
    lines.append("data: [DONE]")
    return "\n".join(lines) + "\n"


def text_chunk(text, finish=None):
    return {"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": finish}]}


def tool_chunk(call_id, name, arguments, finish=None):
    return {
        "choices": [
            {
                "index": 0,
                "delta": {
                    "tool_calls": [
                        {
                            "index": 0,
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": json.dumps(arguments)},
                        }
                    ]
                },
                "finish_reason": finish,
            }
        ]
    }


class Provider:
    """Scripted provider: each request consumes the next response body."""

    def __init__(self, *bodies):
        self.bodies = list(bodies)
        self.requests = []

    def handler(self, request):
        self.requests.append(json.loads(request.content))
        body = self.bodies.pop(0)
        return httpx.Response(200, text=body)


class FakeConnection:
    def __init__(self):
        self.updates = []

    async def session_update(self, session_id, update):
        self.updates.append(update)


def fake_mcp():
    return McpServerStdio(
        name="tomatodesk",
        command=sys.executable,
        args=[str(FAKE_SERVER)],
        env=[],
    )


async def start_agent(provider, *, mcp=False):
    agent = TomatoAgent(CONFIG, transport=httpx.MockTransport(provider.handler))
    connection = FakeConnection()
    agent.on_connect(connection)
    response = await agent.new_session(
        cwd=str(BACKEND), mcp_servers=[fake_mcp()] if mcp else None
    )
    return agent, connection, response.session_id


@pytest.mark.asyncio
async def test_prompt_streams_the_answer_back_as_chunks():
    provider = Provider(
        sse(text_chunk("Hello"), text_chunk(" there"), text_chunk("", "stop"))
    )
    agent, connection, session_id = await start_agent(provider)
    try:
        response = await agent.prompt(
            session_id=session_id, prompt=[TextContentBlock(text="hi")]
        )
        state = agent.session(session_id)
    finally:
        await agent.aclose()

    assert response.stop_reason == "end_turn"
    kinds = [update.session_update for update in connection.updates]
    assert kinds == ["agent_message_chunk", "agent_message_chunk"]
    assert connection.updates[0].content.text == "Hello"
    assert state.history[-1].role == "assistant"
    assert state.history[-1].content == "Hello there"


@pytest.mark.asyncio
async def test_prompt_runs_a_tool_turn_against_the_mcp_server():
    provider = Provider(
        sse(tool_chunk("call_1", "search_workstation", {"query": "tomato"}, "tool_calls")),
        sse(text_chunk("Found it.", "stop")),
    )
    agent, connection, session_id = await start_agent(provider, mcp=True)
    try:
        response = await agent.prompt(
            session_id=session_id, prompt=[TextContentBlock(text="find tomato")]
        )
    finally:
        await agent.aclose()

    assert response.stop_reason == "end_turn"
    kinds = [update.session_update for update in connection.updates]
    assert kinds == ["tool_call", "tool_call_update", "agent_message_chunk"]

    started, finished = connection.updates[0], connection.updates[1]
    assert started.tool_call_id == "call_1"
    assert started.name == "search_workstation"
    assert finished.status == "completed"
    assert "tomato" in finished.content[0].content.text

    first_payload, second_payload = provider.requests
    assert first_payload["tools"][0]["function"]["name"] == "search_workstation"
    assert [item["role"] for item in second_payload["messages"]] == [
        "system",
        "user",
        "assistant",
        "tool",
    ]


@pytest.mark.asyncio
async def test_second_prompt_reuses_the_transcript():
    provider = Provider(
        sse(text_chunk("first answer", "stop")),
        sse(text_chunk("second answer", "stop")),
    )
    agent, _, session_id = await start_agent(provider)
    try:
        await agent.prompt(session_id=session_id, prompt=[TextContentBlock(text="one")])
        await agent.prompt(session_id=session_id, prompt=[TextContentBlock(text="two")])
    finally:
        await agent.aclose()

    roles = [item["role"] for item in provider.requests[1]["messages"]]
    assert roles == ["system", "user", "assistant", "user"]


@pytest.mark.asyncio
async def test_unknown_session_is_rejected():
    provider = Provider()
    agent, _, _ = await start_agent(provider)
    try:
        with pytest.raises(RequestError) as caught:
            await agent.prompt(session_id="nope", prompt=[TextContentBlock(text="hi")])
    finally:
        await agent.aclose()

    assert caught.value.data == {"code": "unknown_session"}


@pytest.mark.asyncio
async def test_empty_prompt_is_rejected():
    provider = Provider()
    agent, _, session_id = await start_agent(provider)
    try:
        with pytest.raises(RequestError) as caught:
            await agent.prompt(session_id=session_id, prompt=[])
    finally:
        await agent.aclose()

    assert caught.value.data == {"code": "empty_prompt"}


@pytest.mark.asyncio
async def test_provider_failure_becomes_a_json_rpc_error():
    provider = Provider()
    agent = TomatoAgent(
        CONFIG,
        transport=httpx.MockTransport(lambda request: httpx.Response(500, text="boom")),
    )
    try:
        response = await agent.new_session(cwd=str(BACKEND))
        with pytest.raises(RequestError) as caught:
            await agent.prompt(
                session_id=response.session_id, prompt=[TextContentBlock(text="hi")]
            )
    finally:
        await agent.aclose()

    assert caught.value.code == -32603
    assert caught.value.data == {"code": "llm_http_500"}


@pytest.mark.asyncio
async def test_prompt_works_without_a_transport_connection():
    provider = Provider(sse(text_chunk("ok", "stop")))
    agent = TomatoAgent(CONFIG, transport=httpx.MockTransport(provider.handler))
    try:
        response = await agent.new_session(cwd=str(BACKEND))
        result = await agent.prompt(
            session_id=response.session_id, prompt=[TextContentBlock(text="hi")]
        )
    finally:
        await agent.aclose()

    assert result.stop_reason == "end_turn"
