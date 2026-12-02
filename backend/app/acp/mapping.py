"""Translation from harness events to ACP ``session/update`` payloads.

The loop speaks in small transport-neutral events (``TextChunk``,
``ToolStarted`` ...) so it can be tested without a protocol. Everything that
knows about ACP field names and aliases lives here.
"""

from __future__ import annotations

import json
from typing import Any

from acp.schema import (
    AgentMessageChunk,
    AgentThoughtChunk,
    ContentToolCallContent,
    TextContentBlock,
    ToolCallProgress,
    ToolCallStart,
)

from app.agent.models import ToolCall
from app.harness.loop import (
    LoopEvent,
    TextChunk,
    ThoughtChunk,
    ToolFinished,
    ToolStarted,
)

# A tool result is echoed back to the model in full, but the transcript frame
# is capped: Desk renders it in a card, and a 1 MB capture would stall the UI.
MAX_TOOL_OUTPUT_CHARS = 8000
MAX_TITLE_CHARS = 120

_READ_TOOLS = ("search", "get", "list", "read", "find", "lookup", "query")


def to_update(event: LoopEvent) -> Any:
    """Map one loop event onto the ACP update union."""

    if isinstance(event, TextChunk):
        return agent_message_chunk(event.text)
    if isinstance(event, ThoughtChunk):
        return agent_thought_chunk(event.text)
    if isinstance(event, ToolStarted):
        return tool_call_start(event.call)
    if isinstance(event, ToolFinished):
        return tool_call_finished(event.call, event.output, failed=event.failed)
    raise TypeError(f"unsupported loop event: {type(event).__name__}")


def agent_message_chunk(text: str) -> AgentMessageChunk:
    return AgentMessageChunk(content=TextContentBlock(text=text))


def agent_thought_chunk(text: str) -> AgentThoughtChunk:
    return AgentThoughtChunk(content=TextContentBlock(text=text))


def tool_call_start(call: ToolCall) -> ToolCallStart:
    return ToolCallStart(
        tool_call_id=call.call_id,
        title=tool_title(call),
        name=call.name,
        kind=tool_kind(call.name),
        status="in_progress",
        raw_input=call.arguments,
    )


def tool_call_finished(call: ToolCall, output: str, *, failed: bool) -> ToolCallProgress:
    return ToolCallProgress(
        tool_call_id=call.call_id,
        status="failed" if failed else "completed",
        content=[
            ContentToolCallContent(
                content=TextContentBlock(text=_clip(output, MAX_TOOL_OUTPUT_CHARS))
            )
        ],
        raw_output=output,
    )


def tool_kind(name: str) -> str:
    lowered = name.lower()
    return "read" if lowered.startswith(_READ_TOOLS) else "other"


def tool_title(call: ToolCall) -> str:
    if not call.arguments:
        return call.name
    rendered = ", ".join(
        f"{key}={_short(value)}" for key, value in call.arguments.items()
    )
    return _clip(f"{call.name}({rendered})", MAX_TITLE_CHARS)


def _short(value: Any) -> str:
    if isinstance(value, str):
        return _clip(value, 40)
    return _clip(json.dumps(value, ensure_ascii=False), 40)


def _clip(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"
