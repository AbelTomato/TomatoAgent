import json

import pytest

from app.agent.models import Message, ToolCall, ToolDefinition
from app.harness.loop import (
    AgentLoop,
    LoopError,
    TextChunk,
    ThoughtChunk,
    ToolFinished,
    ToolStarted,
    stop_reason,
)
from app.harness.mcp import McpError
from app.llm.streaming import StreamDelta, StreamResult

SYSTEM = Message(role="system", content="you are tomato")
TOOLS = [
    ToolDefinition(
        name="search_workstation",
        description="Search captures",
        parameters={"type": "object", "properties": {"query": {"type": "string"}}},
    )
]


class FakeCompletion:
    def __init__(self, deltas, result):
        self._deltas = deltas
        self._result = result

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        for delta in self._deltas:
            yield delta

    @property
    def result(self):
        return self._result


def text_turn(*pieces, finish="stop"):
    deltas = [StreamDelta(content=piece) for piece in pieces]
    return FakeCompletion(
        deltas,
        StreamResult(
            content="".join(pieces),
            reasoning="",
            tool_calls=(),
            finish_reason=finish,
            usage=None,
        ),
    )


def tool_turn(call, *, content=""):
    deltas = [StreamDelta(content=content)] if content else []
    return FakeCompletion(
        deltas,
        StreamResult(
            content=content,
            reasoning="",
            tool_calls=(call,),
            finish_reason="tool_calls",
            usage=None,
        ),
    )


class Recorder:
    def __init__(self):
        self.events = []
        self.requests = []

    async def emit(self, event):
        self.events.append(event)

    def completions(self, *turns):
        def complete(messages, tools):
            self.requests.append((list(messages), list(tools)))
            return turns[len(self.requests) - 1]

        return complete


def build(complete, recorder, call_tool=None, max_rounds=12):
    async def default_tool(name, arguments):
        return json.dumps({"tool": name, "arguments": arguments})

    return AgentLoop(
        system_message=SYSTEM,
        tools=TOOLS,
        complete=complete,
        call_tool=call_tool or default_tool,
        emit=recorder.emit,
        max_rounds=max_rounds,
    )


@pytest.mark.asyncio
async def test_text_only_turn_streams_chunks_and_ends_the_turn():
    recorder = Recorder()
    loop = build(recorder.completions(text_turn("Hel", "lo")), recorder)

    outcome = await loop.run([], "hi")

    assert outcome.stop_reason == "end_turn"
    assert outcome.content == "Hello"
    assert outcome.rounds == 1
    assert [event.text for event in recorder.events] == ["Hel", "lo"]
    assert [item.role for item in outcome.messages] == ["user", "assistant"]
    assert outcome.messages[-1].content == "Hello"
    assert recorder.requests[0][0][0].role == "system"
    assert recorder.requests[0][0][1].content == "hi"
    assert recorder.requests[0][1][0].name == "search_workstation"


@pytest.mark.asyncio
async def test_reasoning_is_emitted_before_the_answer():
    recorder = Recorder()
    completion = FakeCompletion(
        [StreamDelta(reasoning="thinking"), StreamDelta(content="answer")],
        StreamResult(
            content="answer",
            reasoning="thinking",
            tool_calls=(),
            finish_reason="stop",
            usage=None,
        ),
    )
    loop = build(recorder.completions(completion), recorder)

    await loop.run([], "hi")

    assert [type(event) for event in recorder.events] == [ThoughtChunk, TextChunk]
    assert recorder.events[0].text == "thinking"


@pytest.mark.asyncio
async def test_tool_call_round_feeds_the_result_back_to_the_model():
    recorder = Recorder()
    call = ToolCall(call_id="call_1", name="search_workstation", arguments={"query": "tomato"})
    loop = build(
        recorder.completions(tool_turn(call, content="let me look"), text_turn("found 3")),
        recorder,
    )

    outcome = await loop.run([], "find my notes")

    assert outcome.stop_reason == "end_turn"
    assert outcome.content == "found 3"
    assert outcome.rounds == 2
    assert [type(event) for event in recorder.events] == [
        TextChunk,
        ToolStarted,
        ToolFinished,
        TextChunk,
    ]
    assert recorder.events[1].call is call
    assert recorder.events[2].failed is False
    assert json.loads(recorder.events[2].output)["arguments"] == {"query": "tomato"}

    second_messages = recorder.requests[1][0]
    assert [item.role for item in second_messages] == ["system", "user", "assistant", "tool"]
    assert second_messages[2].tool_calls[0].call_id == "call_1"
    assert second_messages[3].tool_call_id == "call_1"

    assert [item.role for item in outcome.messages] == [
        "user",
        "assistant",
        "tool",
        "assistant",
    ]


@pytest.mark.asyncio
async def test_tool_crash_is_reported_to_the_model_instead_of_failing_the_turn():
    recorder = Recorder()
    call = ToolCall(call_id="call_1", name="search_workstation", arguments={})

    async def explode(name, arguments):
        raise McpError("mcp_tool_timeout")

    loop = build(
        recorder.completions(tool_turn(call), text_turn("sorry")),
        recorder,
        call_tool=explode,
    )

    outcome = await loop.run([], "find")

    assert outcome.content == "sorry"
    finished = [event for event in recorder.events if isinstance(event, ToolFinished)][0]
    assert finished.failed is True
    assert json.loads(finished.output) == {"isError": True, "error": "mcp_tool_timeout"}


@pytest.mark.asyncio
async def test_tool_reported_error_marks_the_update_as_failed():
    recorder = Recorder()
    call = ToolCall(call_id="call_1", name="search_workstation", arguments={})

    async def tool_error(name, arguments):
        return json.dumps({"isError": True, "content": "tool exploded"})

    loop = build(
        recorder.completions(tool_turn(call), text_turn("ok")),
        recorder,
        call_tool=tool_error,
    )

    await loop.run([], "find")

    finished = [event for event in recorder.events if isinstance(event, ToolFinished)][0]
    assert finished.failed is True


@pytest.mark.asyncio
async def test_empty_answer_is_a_loop_error():
    recorder = Recorder()
    loop = build(recorder.completions(text_turn("   ")), recorder)

    with pytest.raises(LoopError, match="llm_empty_response"):
        await loop.run([], "hi")


@pytest.mark.asyncio
async def test_round_budget_stops_a_tool_loop():
    recorder = Recorder()
    calls = [
        tool_turn(ToolCall(call_id=f"call_{index}", name="search_workstation", arguments={}))
        for index in range(3)
    ]
    loop = build(recorder.completions(*calls), recorder, max_rounds=3)

    outcome = await loop.run([], "loop forever")

    assert outcome.stop_reason == "max_turn_requests"
    assert outcome.rounds == 3
    assert len(recorder.requests) == 3


@pytest.mark.asyncio
async def test_history_is_replayed_into_the_next_prompt():
    recorder = Recorder()
    loop = build(recorder.completions(text_turn("first"), text_turn("second")), recorder)

    first = await loop.run([], "one")
    second = await loop.run(list(first.messages), "two")

    roles = [item.role for item in recorder.requests[1][0]]
    assert roles == ["system", "user", "assistant", "user"]
    assert second.messages[-1].content == "second"


@pytest.mark.parametrize(
    "finish_reason, expected",
    [
        ("stop", "end_turn"),
        ("length", "max_tokens"),
        ("content_filter", "refusal"),
        (None, "end_turn"),
        ("something_new", "end_turn"),
    ],
)
def test_finish_reason_maps_to_stop_reason(finish_reason, expected):
    assert stop_reason(finish_reason) == expected


@pytest.mark.asyncio
async def test_length_finish_reason_is_surfaced():
    recorder = Recorder()
    loop = build(recorder.completions(text_turn("truncated", finish="length")), recorder)

    outcome = await loop.run([], "hi")

    assert outcome.stop_reason == "max_tokens"
