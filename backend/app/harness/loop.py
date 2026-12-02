"""The model → tool → model loop.

The loop knows nothing about ACP or MCP: it takes a streaming completion
factory, a tool executor and an event sink, and returns a stop reason plus the
new transcript. That keeps the protocol layer thin and lets the loop be tested
with three fakes and no subprocesses.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from app.agent.models import Message, ToolCall, ToolDefinition
from app.harness.mcp import McpError

if TYPE_CHECKING:  # annotations only: keeps httpx out of the handshake path
    from app.llm.streaming import StreamDelta, StreamResult

logger = logging.getLogger(__name__)

# Matches the archived engine's budget: enough for a couple of lookups and a
# summary, small enough that a confused model cannot spin forever.
MAX_ROUNDS = 12


class LoopError(RuntimeError):
    """The turn cannot produce a valid answer; ``code`` is safe to report."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class TextChunk:
    text: str


@dataclass(frozen=True)
class ThoughtChunk:
    text: str


@dataclass(frozen=True)
class ToolStarted:
    call: ToolCall


@dataclass(frozen=True)
class ToolFinished:
    call: ToolCall
    output: str
    failed: bool


LoopEvent = TextChunk | ThoughtChunk | ToolStarted | ToolFinished


@dataclass(frozen=True)
class LoopOutcome:
    stop_reason: str
    content: str
    messages: tuple[Message, ...]
    rounds: int


class Completion(Protocol):
    """Anything shaped like ``StreamedCompletion``."""

    def __aiter__(self) -> Any: ...

    @property
    def result(self) -> StreamResult: ...


Complete = Callable[[list[Message], list[ToolDefinition]], Completion]
CallTool = Callable[[str, dict[str, Any]], Awaitable[str]]
Emit = Callable[[LoopEvent], Awaitable[None]]


class AgentLoop:
    def __init__(
        self,
        *,
        system_message: Message,
        tools: list[ToolDefinition],
        complete: Complete,
        call_tool: CallTool,
        emit: Emit,
        max_rounds: int = MAX_ROUNDS,
    ) -> None:
        self.system_message = system_message
        self.tools = list(tools)
        self.complete = complete
        self.call_tool = call_tool
        self.emit = emit
        self.max_rounds = max_rounds

    async def run(
        self,
        history: list[Message],
        user_text: str,
    ) -> LoopOutcome:
        messages = [self.system_message, *history, Message(role="user", content=user_text)]
        transcript = [*history, Message(role="user", content=user_text)]
        content = ""

        for round_index in range(1, self.max_rounds + 1):
            completion = self.complete(messages, self.tools)
            parts: list[str] = []
            async for delta in completion:
                await self._forward(delta, parts)
            result = completion.result
            content = "".join(parts)

            if not result.tool_calls:
                if not content.strip():
                    raise LoopError("llm_empty_response")
                transcript.append(Message(role="assistant", content=content))
                return LoopOutcome(
                    stop_reason=stop_reason(result.finish_reason),
                    content=content,
                    messages=tuple(transcript),
                    rounds=round_index,
                )

            call = result.tool_calls[0]
            messages.append(Message(role="assistant", content=content, tool_calls=[call]))
            transcript.append(Message(role="assistant", content=content, tool_calls=[call]))

            await self.emit(ToolStarted(call))
            output, failed = await self._execute(call)
            await self.emit(ToolFinished(call, output, failed))

            tool_message = Message(role="tool", content=output, tool_call_id=call.call_id)
            messages.append(tool_message)
            transcript.append(tool_message)
            logger.info(
                "tool round=%d name=%s failed=%s output_chars=%d",
                round_index,
                call.name,
                failed,
                len(output),
            )

        logger.warning("loop budget exhausted rounds=%d", self.max_rounds)
        return LoopOutcome(
            stop_reason="max_turn_requests",
            content=content,
            messages=tuple(transcript),
            rounds=self.max_rounds,
        )

    async def _forward(self, delta: StreamDelta, parts: list[str]) -> None:
        if delta.reasoning:
            await self.emit(ThoughtChunk(delta.reasoning))
        if delta.content:
            parts.append(delta.content)
            await self.emit(TextChunk(delta.content))

    async def _execute(self, call: ToolCall) -> tuple[str, bool]:
        try:
            output = await self.call_tool(call.name, call.arguments)
        except McpError as error:
            logger.warning("tool failed name=%s code=%s", call.name, error.code)
            return _error_output(error.code), True
        except Exception as error:  # a broken tool must not kill the turn
            logger.warning(
                "tool crashed name=%s error=%s", call.name, type(error).__name__
            )
            return _error_output("tool_failed"), True
        return output, _reported_error(output)


def _error_output(code: str) -> str:
    return json.dumps({"isError": True, "error": code}, ensure_ascii=False)


def _reported_error(output: str) -> bool:
    """MCP tool errors arrive as a JSON body rather than an exception."""

    try:
        payload = json.loads(output)
    except (json.JSONDecodeError, TypeError):
        return False
    return isinstance(payload, dict) and payload.get("isError") is True


_STOP_REASONS = {
    "length": "max_tokens",
    "max_tokens": "max_tokens",
    "content_filter": "refusal",
    "refusal": "refusal",
    "cancelled": "cancelled",
}


def stop_reason(finish_reason: str | None) -> str:
    """Provider ``finish_reason`` → ACP ``stopReason``.

    A tool-call turn reports ``end_turn`` too: the turn itself ended normally
    and the tool call is already in the client's transcript.
    """

    if finish_reason is None:
        return "end_turn"
    return _STOP_REASONS.get(finish_reason, "end_turn")
