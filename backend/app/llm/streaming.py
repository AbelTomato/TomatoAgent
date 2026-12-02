"""Streaming chat-completions client for the ACP harness.

Kept independent from ``app.llm.compatible_client`` on purpose: that client
belongs to the archived engine, imports the observability stack, and its
non-streaming ``complete()`` shape is relied on by legacy tests. The harness
builds its own payload here and turns SSE lines into small deltas so the loop
can forward text to ACP the moment it arrives.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

import httpx

from app.agent.models import Message, ToolCall, ToolDefinition

DEFAULT_TIMEOUT_SECONDS = 120.0
_USAGE_FIELDS = ("prompt_tokens", "completion_tokens", "total_tokens")


class StreamError(RuntimeError):
    """The provider stream is unusable; ``code`` is safe to log and report."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class ToolCallFragment:
    """One incremental piece of a tool call, exactly as the provider sent it."""

    index: int
    call_id: str = ""
    name: str = ""
    arguments: str = ""


@dataclass(frozen=True)
class StreamDelta:
    """A single SSE event, already flattened to the fields the loop needs."""

    content: str = ""
    reasoning: str = ""
    tool_calls: tuple[ToolCallFragment, ...] = ()
    finish_reason: str | None = None
    usage: Mapping[str, int] | None = None


@dataclass(frozen=True)
class StreamResult:
    """The reassembled completion, available once iteration finished."""

    content: str
    reasoning: str
    tool_calls: tuple[ToolCall, ...]
    finish_reason: str | None
    usage: Mapping[str, int] | None


def parse_sse_line(line: str) -> StreamDelta | None:
    """Turn one SSE line into a delta, or ``None`` for noise and ``[DONE]``."""

    if not line.startswith("data:"):
        return None
    body = line[5:].strip()
    if not body or body == "[DONE]":
        return None
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as error:
        raise StreamError("llm_invalid_stream") from error
    if not isinstance(payload, dict):
        raise StreamError("llm_invalid_stream")

    usage = _usage(payload.get("usage"))
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices:
        return StreamDelta(usage=usage) if usage else None
    choice = choices[0]
    if not isinstance(choice, dict):
        return StreamDelta(usage=usage) if usage else None

    delta = choice.get("delta")
    delta = delta if isinstance(delta, dict) else {}
    content = delta.get("content")
    reasoning = delta.get("reasoning_content")
    if not isinstance(reasoning, str):
        reasoning = delta.get("reasoning")
    finish_reason = choice.get("finish_reason")

    return StreamDelta(
        content=content if isinstance(content, str) else "",
        reasoning=reasoning if isinstance(reasoning, str) else "",
        tool_calls=_fragments(delta.get("tool_calls")),
        finish_reason=finish_reason if isinstance(finish_reason, str) and finish_reason else None,
        usage=usage,
    )


def iter_deltas(lines: Iterable[str]) -> Iterator[StreamDelta]:
    for line in lines:
        delta = parse_sse_line(line)
        if delta is not None:
            yield delta


def _usage(raw: Any) -> Mapping[str, int] | None:
    if not isinstance(raw, dict):
        return None
    usage = {
        key: value
        for key, value in raw.items()
        if key in _USAGE_FIELDS and isinstance(value, int)
    }
    return usage or None


def _fragments(raw: Any) -> tuple[ToolCallFragment, ...]:
    if not isinstance(raw, list):
        return ()
    fragments: list[ToolCallFragment] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        index = item.get("index", 0)
        if not isinstance(index, int):
            continue
        function = item.get("function")
        function = function if isinstance(function, dict) else {}
        fragments.append(
            ToolCallFragment(
                index=index,
                call_id=item["id"] if isinstance(item.get("id"), str) else "",
                name=function["name"] if isinstance(function.get("name"), str) else "",
                arguments=(
                    function["arguments"]
                    if isinstance(function.get("arguments"), str)
                    else ""
                ),
            )
        )
    return tuple(fragments)


@dataclass
class StreamAccumulator:
    """Reassembles deltas; providers split tool calls across many events."""

    _content: list[str] = field(default_factory=list)
    _reasoning: list[str] = field(default_factory=list)
    _calls: dict[int, dict[str, str]] = field(default_factory=dict)
    _finish_reason: str | None = None
    _usage: Mapping[str, int] | None = None

    def feed(self, delta: StreamDelta) -> None:
        if delta.content:
            self._content.append(delta.content)
        if delta.reasoning:
            self._reasoning.append(delta.reasoning)
        for fragment in delta.tool_calls:
            target = self._calls.setdefault(
                fragment.index, {"id": "", "name": "", "arguments": ""}
            )
            target["id"] += fragment.call_id
            target["name"] += fragment.name
            target["arguments"] += fragment.arguments
        if delta.finish_reason:
            self._finish_reason = delta.finish_reason
        if delta.usage:
            self._usage = delta.usage

    def result(self) -> StreamResult:
        calls = tuple(
            self._tool_call(index, self._calls[index]) for index in sorted(self._calls)
        )
        if len(calls) > 1:
            # The harness runs one tool per turn and asks providers for
            # ``parallel_tool_calls: false``; anything else is a contract breach.
            raise StreamError("llm_parallel_tool_calls")
        return StreamResult(
            content="".join(self._content),
            reasoning="".join(self._reasoning),
            tool_calls=calls,
            finish_reason=self._finish_reason,
            usage=self._usage,
        )

    @staticmethod
    def _tool_call(index: int, raw: Mapping[str, str]) -> ToolCall:
        if not raw["name"]:
            raise StreamError("llm_invalid_tool_call")
        try:
            arguments = json.loads(raw["arguments"] or "{}")
        except json.JSONDecodeError as error:
            raise StreamError("llm_invalid_tool_arguments") from error
        if not isinstance(arguments, dict):
            raise StreamError("llm_invalid_tool_arguments")
        return ToolCall(
            call_id=raw["id"] or f"call_{index}",
            name=raw["name"],
            arguments=arguments,
        )


def message_payload(message: Message) -> dict[str, Any]:
    payload: dict[str, Any] = {"role": message.role, "content": message.content}
    if message.role == "assistant" and message.tool_calls:
        payload["tool_calls"] = [
            {
                "id": call.call_id,
                "type": "function",
                "function": {
                    "name": call.name,
                    "arguments": json.dumps(call.arguments, ensure_ascii=False),
                },
            }
            for call in message.tool_calls
        ]
    if message.role == "tool":
        if not message.tool_call_id:
            raise ValueError("Tool message requires tool_call_id")
        payload["tool_call_id"] = message.tool_call_id
    return payload


def tool_payload(tool: ToolDefinition) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": tool.name,
            "description": tool.description,
            "parameters": tool.parameters,
        },
    }


def build_payload(
    model: str,
    messages: list[Message],
    tools: list[ToolDefinition],
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "model": model,
        "messages": [message_payload(item) for item in messages],
        "stream": True,
    }
    if tools:
        payload["tools"] = [tool_payload(item) for item in tools]
        payload["tool_choice"] = "auto"
        payload["parallel_tool_calls"] = False
    return payload


class ChatStreamClient:
    """One ``/chat/completions`` SSE endpoint, reused across turns."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        extra_headers: Mapping[str, str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not model.strip():
            raise ValueError("model cannot be empty")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be greater than zero")
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.timeout = httpx.Timeout(timeout_seconds)
        self.extra_headers = dict(extra_headers or {})
        self.transport = transport

    def stream(
        self,
        messages: list[Message],
        tools: list[ToolDefinition],
    ) -> StreamedCompletion:
        return StreamedCompletion(self, messages, tools)

    def headers(self) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        headers.update(self.extra_headers)
        return headers


class StreamedCompletion:
    """A single streamed turn: iterate for deltas, then read ``result``.

    Iteration is single-use. The reassembled result is only available after the
    generator finished, so a caller that abandons the stream gets a clear error
    instead of a half-parsed tool call.
    """

    def __init__(
        self,
        client: ChatStreamClient,
        messages: list[Message],
        tools: list[ToolDefinition],
    ) -> None:
        self._client = client
        self._messages = list(messages)
        self._tools = list(tools)
        self._accumulator = StreamAccumulator()
        self._result: StreamResult | None = None
        self._started = False

    def __aiter__(self) -> AsyncIterator[StreamDelta]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[StreamDelta]:
        if self._started:
            raise StreamError("llm_stream_reused")
        self._started = True
        client = self._client
        payload = build_payload(client.model, self._messages, self._tools)
        url = f"{client.base_url}/chat/completions"
        async with httpx.AsyncClient(
            timeout=client.timeout, transport=client.transport
        ) as http:
            async with http.stream(
                "POST", url, headers=client.headers(), json=payload
            ) as response:
                if response.is_error:
                    await response.aread()
                    raise StreamError(f"llm_http_{response.status_code}")
                async for line in response.aiter_lines():
                    delta = parse_sse_line(line)
                    if delta is None:
                        continue
                    self._accumulator.feed(delta)
                    yield delta
        self._result = self._accumulator.result()

    @property
    def result(self) -> StreamResult:
        if self._result is None:
            raise StreamError("llm_stream_incomplete")
        return self._result
