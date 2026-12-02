import json

import httpx
import pytest

from app.agent.models import Message, ToolCall, ToolDefinition
from app.llm.streaming import (
    ChatStreamClient,
    StreamError,
    build_payload,
    iter_deltas,
    parse_sse_line,
)

BASE_URL = "http://127.0.0.1:8787/v1"


def sse(*events):
    lines = []
    for event in events:
        lines.append("data: " + json.dumps(event))
    lines.append("data: [DONE]")
    return "\n".join(lines) + "\n"


def chunk(delta, finish_reason=None):
    return {"choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}]}


def client(handler):
    return ChatStreamClient(
        base_url=BASE_URL,
        api_key="local-token",
        model="tomatodesk-default",
        transport=httpx.MockTransport(handler),
    )


async def collect(stream_client, messages=None, tools=None):
    completion = stream_client.stream(messages or [], tools or [])
    deltas = [delta async for delta in completion]
    return deltas, completion.result


@pytest.mark.asyncio
async def test_streams_text_content_and_finish_reason():
    body = sse(
        chunk({"role": "assistant", "content": "Hel"}),
        chunk({"content": "lo"}),
        chunk({}, "stop"),
    )
    deltas, result = await collect(
        client(lambda request: httpx.Response(200, text=body)),
        [Message(role="user", content="hi")],
    )

    assert [delta.content for delta in deltas if delta.content] == ["Hel", "lo"]
    assert result.content == "Hello"
    assert result.tool_calls == ()
    assert result.finish_reason == "stop"


@pytest.mark.asyncio
async def test_streams_reasoning_content_as_thoughts():
    body = sse(
        chunk({"reasoning_content": "weighing "}),
        chunk({"reasoning_content": "options"}),
        chunk({"content": "done"}),
        chunk({}, "stop"),
    )
    deltas, result = await collect(
        client(lambda request: httpx.Response(200, text=body)),
        [Message(role="user", content="hi")],
    )

    assert "".join(delta.reasoning for delta in deltas) == "weighing options"
    assert result.reasoning == "weighing options"
    assert result.content == "done"


@pytest.mark.asyncio
async def test_reassembles_tool_call_split_across_events():
    body = sse(
        chunk(
            {
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "call_abc",
                        "type": "function",
                        "function": {"name": "search_", "arguments": ""},
                    }
                ]
            }
        ),
        chunk(
            {
                "tool_calls": [
                    {"index": 0, "function": {"name": "workstation", "arguments": '{"query"'}}
                ]
            }
        ),
        chunk(
            {
                "tool_calls": [
                    {"index": 0, "function": {"arguments": ': "tomato"}'}}
                ]
            }
        ),
        chunk({}, "tool_calls"),
    )
    _, result = await collect(
        client(lambda request: httpx.Response(200, text=body)),
        [Message(role="user", content="find it")],
    )

    assert result.finish_reason == "tool_calls"
    assert len(result.tool_calls) == 1
    call = result.tool_calls[0]
    assert call.call_id == "call_abc"
    assert call.name == "search_workstation"
    assert call.arguments == {"query": "tomato"}


@pytest.mark.asyncio
async def test_usage_is_captured_from_a_choices_less_event():
    body = sse(
        chunk({"content": "hi"}),
        {"choices": [], "usage": {"prompt_tokens": 7, "completion_tokens": 2, "total_tokens": 9}},
        chunk({}, "stop"),
    )
    _, result = await collect(
        client(lambda request: httpx.Response(200, text=body)),
        [Message(role="user", content="hi")],
    )

    assert result.usage == {"prompt_tokens": 7, "completion_tokens": 2, "total_tokens": 9}


@pytest.mark.asyncio
async def test_http_error_is_reported_without_leaking_the_body():
    completion = client(lambda request: httpx.Response(401, text="nope")).stream(
        [Message(role="user", content="hi")], []
    )

    with pytest.raises(StreamError) as caught:
        async for _ in completion:
            pass

    assert caught.value.code == "llm_http_401"


@pytest.mark.asyncio
async def test_invalid_json_event_fails_the_stream():
    body = "data: {not json}\n"
    completion = client(lambda request: httpx.Response(200, text=body)).stream(
        [Message(role="user", content="hi")], []
    )

    with pytest.raises(StreamError, match="llm_invalid_stream"):
        async for _ in completion:
            pass


@pytest.mark.asyncio
async def test_invalid_tool_arguments_fail_the_stream():
    body = sse(
        chunk(
            {
                "tool_calls": [
                    {"index": 0, "id": "call_1", "function": {"name": "t", "arguments": "{oops"}}
                ]
            }
        )
    )
    completion = client(lambda request: httpx.Response(200, text=body)).stream(
        [Message(role="user", content="hi")], []
    )

    with pytest.raises(StreamError, match="llm_invalid_tool_arguments"):
        async for _ in completion:
            pass


@pytest.mark.asyncio
async def test_parallel_tool_calls_are_rejected():
    body = sse(
        chunk(
            {
                "tool_calls": [
                    {"index": 0, "id": "call_1", "function": {"name": "a", "arguments": "{}"}},
                    {"index": 1, "id": "call_2", "function": {"name": "b", "arguments": "{}"}},
                ]
            }
        )
    )
    completion = client(lambda request: httpx.Response(200, text=body)).stream(
        [Message(role="user", content="hi")], []
    )

    with pytest.raises(StreamError, match="llm_parallel_tool_calls"):
        async for _ in completion:
            pass


@pytest.mark.asyncio
async def test_result_is_unavailable_before_iteration_finishes():
    body = sse(chunk({"content": "hi"}), chunk({}, "stop"))
    completion = client(lambda request: httpx.Response(200, text=body)).stream(
        [Message(role="user", content="hi")], []
    )

    with pytest.raises(StreamError, match="llm_stream_incomplete"):
        _ = completion.result


@pytest.mark.asyncio
async def test_payload_asks_for_a_single_streamed_tool_call():
    captured = {}

    def handler(request):
        captured.update(json.loads(request.content))
        return httpx.Response(200, text=sse(chunk({"content": "ok"}), chunk({}, "stop")))

    tools = [
        ToolDefinition(
            name="search_workstation",
            description="Search captures",
            parameters={"type": "object", "properties": {"query": {"type": "string"}}},
        )
    ]
    await collect(
        client(handler),
        [Message(role="system", content="sys"), Message(role="user", content="hi")],
        tools,
    )

    assert captured["model"] == "tomatodesk-default"
    assert captured["stream"] is True
    assert captured["tool_choice"] == "auto"
    assert captured["parallel_tool_calls"] is False
    assert captured["tools"][0]["function"]["name"] == "search_workstation"
    assert [item["role"] for item in captured["messages"]] == ["system", "user"]


def test_payload_serialises_tool_turns():
    call = ToolCall(call_id="call_1", name="get_capture", arguments={"id": "c-1"})
    payload = build_payload(
        "m",
        [
            Message(role="assistant", content="", tool_calls=[call]),
            Message(role="tool", content="body", tool_call_id="call_1"),
        ],
        [],
    )

    assistant, tool = payload["messages"]
    assert assistant["tool_calls"][0]["id"] == "call_1"
    assert json.loads(assistant["tool_calls"][0]["function"]["arguments"]) == {"id": "c-1"}
    assert tool["tool_call_id"] == "call_1"
    assert "tools" not in payload


def test_sse_noise_is_ignored():
    assert parse_sse_line(": keep-alive") is None
    assert parse_sse_line("event: message") is None
    assert parse_sse_line("data: [DONE]") is None
    assert list(iter_deltas([": ping", "data: [DONE]"])) == []


def test_tool_message_without_id_is_rejected():
    with pytest.raises(ValueError, match="tool_call_id"):
        build_payload("m", [Message(role="tool", content="x")], [])
