import json

from app.acp.mapping import (
    MAX_TOOL_OUTPUT_CHARS,
    agent_message_chunk,
    agent_thought_chunk,
    to_update,
    tool_call_finished,
    tool_call_start,
    tool_kind,
    tool_title,
)
from app.agent.models import ToolCall
from app.harness.loop import TextChunk, ThoughtChunk, ToolFinished, ToolStarted

CALL = ToolCall(call_id="call_1", name="search_workstation", arguments={"query": "tomato"})


def frame(update):
    return update.model_dump(by_alias=True, exclude_none=True)


def test_text_and_thought_chunks_use_the_content_chunk_shape():
    message = frame(agent_message_chunk("hi"))
    thought = frame(agent_thought_chunk("hmm"))

    assert message["sessionUpdate"] == "agent_message_chunk"
    assert message["content"] == {"type": "text", "text": "hi"}
    assert thought["sessionUpdate"] == "agent_thought_chunk"
    assert thought["content"] == {"type": "text", "text": "hmm"}


def test_tool_start_announces_name_input_and_kind():
    started = frame(tool_call_start(CALL))

    assert started["sessionUpdate"] == "tool_call"
    assert started["toolCallId"] == "call_1"
    assert started["name"] == "search_workstation"
    assert started["kind"] == "read"
    assert started["status"] == "in_progress"
    assert started["title"] == "search_workstation(query=tomato)"
    assert started["rawInput"] == {"query": "tomato"}


def test_tool_progress_carries_output_and_status():
    finished = frame(tool_call_finished(CALL, "result text", failed=False))
    failed = frame(tool_call_finished(CALL, "boom", failed=True))

    assert finished["sessionUpdate"] == "tool_call_update"
    assert finished["status"] == "completed"
    assert finished["content"][0]["type"] == "content"
    assert finished["content"][0]["content"] == {"type": "text", "text": "result text"}
    assert finished["rawOutput"] == "result text"
    assert failed["status"] == "failed"


def test_long_tool_output_is_clipped_for_the_transcript():
    finished = frame(tool_call_finished(CALL, "x" * (MAX_TOOL_OUTPUT_CHARS + 500), failed=False))
    rendered = finished["content"][0]["content"]["text"]

    assert len(rendered) == MAX_TOOL_OUTPUT_CHARS
    assert rendered.endswith("…")
    assert finished["rawOutput"] == "x" * (MAX_TOOL_OUTPUT_CHARS + 500)


def test_tool_kind_defaults_to_other_for_writes():
    assert tool_kind("get_capture") == "read"
    assert tool_kind("list_repos") == "read"
    assert tool_kind("write_file") == "other"


def test_tool_title_omits_empty_arguments_and_clips_long_ones():
    assert tool_title(ToolCall(call_id="c", name="ping", arguments={})) == "ping"

    long = tool_title(
        ToolCall(call_id="c", name="search", arguments={"query": "y" * 400})
    )
    assert long.startswith("search(query=")
    assert len(long) <= 120


def test_event_dispatch_covers_every_loop_event():
    assert frame(to_update(TextChunk("a")))["sessionUpdate"] == "agent_message_chunk"
    assert frame(to_update(ThoughtChunk("b")))["sessionUpdate"] == "agent_thought_chunk"
    assert frame(to_update(ToolStarted(CALL)))["sessionUpdate"] == "tool_call"
    assert (
        frame(to_update(ToolFinished(CALL, json.dumps({"ok": True}), failed=False)))[
            "sessionUpdate"
        ]
        == "tool_call_update"
    )
