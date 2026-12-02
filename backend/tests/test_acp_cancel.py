"""M4.4: cancellation, turn concurrency and the history budget.

These tests run the real streaming client against a real (slow) HTTP provider,
because cancellation is only meaningful while bytes are still arriving.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest
from acp import RequestError
from acp.schema import TextContentBlock

from app.acp.server import TomatoAgent
from app.agent.models import Message
from app.harness.config import HarnessConfig
from app.harness.session import TurnHandle, await_turn, trim_history
from slow_provider import SlowProvider

BACKEND = Path(__file__).resolve().parents[1]


class FakeConnection:
    def __init__(self) -> None:
        self.updates: list[object] = []

    async def session_update(self, session_id, update) -> None:
        self.updates.append(update)


@pytest.fixture
def provider():
    started: list[SlowProvider] = []

    def make(**kwargs):
        server = SlowProvider(**kwargs)
        started.append(server)
        return server, server.start()

    yield make
    for server in started:
        server.stop()


async def start_agent(base_url: str) -> tuple[TomatoAgent, FakeConnection, str]:
    agent = TomatoAgent(
        HarnessConfig(
            base_url=base_url,
            model="tomatodesk-default",
            api_key="local-token",
        )
    )
    connection = FakeConnection()
    agent.on_connect(connection)
    response = await agent.new_session(cwd=str(BACKEND))
    return agent, connection, response.session_id


async def wait_for_updates(connection: FakeConnection, count: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while len(connection.updates) < count:
        if time.monotonic() > deadline:
            raise AssertionError(f"only {len(connection.updates)} updates arrived")
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_cancel_ends_the_turn_within_two_seconds(provider):
    _, base_url = provider(chunks=40, delay=0.1)
    agent, connection, session_id = await start_agent(base_url)
    task = asyncio.create_task(
        agent.prompt(session_id=session_id, prompt=[TextContentBlock(text="hi")])
    )
    try:
        await wait_for_updates(connection, 1)
        started = time.monotonic()
        await agent.cancel(session_id)
        response = await asyncio.wait_for(task, timeout=2.0)
        elapsed = time.monotonic() - started

        assert response.stop_reason == "cancelled"
        assert elapsed < 2.0

        delivered = len(connection.updates)
        await asyncio.sleep(0.5)
        assert len(connection.updates) == delivered, "chunks arrived after cancel"
        assert agent.session(session_id).history == []
    finally:
        if not task.done():
            task.cancel()
        await agent.aclose()


@pytest.mark.asyncio
async def test_cancelled_turn_leaves_the_session_usable(provider):
    server, base_url = provider(chunks=40, delay=0.1)
    agent, connection, session_id = await start_agent(base_url)
    task = asyncio.create_task(
        agent.prompt(session_id=session_id, prompt=[TextContentBlock(text="hi")])
    )
    try:
        await wait_for_updates(connection, 1)
        await agent.cancel(session_id)
        await asyncio.wait_for(task, timeout=2.0)

        # The cancelled turn must not block the next one, and the dropped turn
        # must not leak into the working transcript.
        server.chunks, server.delay = 2, 0.0
        response = await agent.prompt(
            session_id=session_id, prompt=[TextContentBlock(text="again")]
        )
        state = agent.session(session_id)
    finally:
        if not task.done():
            task.cancel()
        await agent.aclose()

    assert response.stop_reason == "end_turn"
    assert [message.role for message in state.history] == ["user", "assistant"]


@pytest.mark.asyncio
async def test_second_prompt_is_rejected_while_a_turn_is_in_flight(provider):
    _, base_url = provider(chunks=40, delay=0.1)
    agent, connection, session_id = await start_agent(base_url)
    task = asyncio.create_task(
        agent.prompt(session_id=session_id, prompt=[TextContentBlock(text="hi")])
    )
    try:
        await wait_for_updates(connection, 1)
        with pytest.raises(RequestError) as caught:
            await agent.prompt(session_id=session_id, prompt=[TextContentBlock(text="again")])
        assert caught.value.code == -32603
        assert caught.value.data == {"code": "prompt_in_progress"}
        await agent.cancel(session_id)
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        if not task.done():
            task.cancel()
        await agent.aclose()


@pytest.mark.asyncio
async def test_cancel_is_ignored_for_idle_or_unknown_sessions():
    agent = TomatoAgent(
        HarnessConfig(
            base_url="http://127.0.0.1:1/v1",
            model="tomatodesk-default",
            api_key="local-token",
        )
    )
    try:
        response = await agent.new_session(cwd=str(BACKEND))
        await agent.cancel(response.session_id)
        await agent.cancel("not-a-session")
    finally:
        await agent.aclose()


@pytest.mark.asyncio
async def test_turn_that_ignores_cancel_settles_at_the_grace_deadline():
    turn = TurnHandle()

    async def stubborn() -> None:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            pass
        await asyncio.sleep(0.3)

    task = asyncio.create_task(stubborn())
    turn.bind(task)
    turn.cancel()

    started = time.monotonic()
    outcome = await await_turn(task, turn, grace_seconds=0.05)

    assert outcome is None
    assert time.monotonic() - started < 1.0


def test_trim_history_keeps_whole_turns():
    history = [
        Message(role="user", content="one"),
        Message(role="assistant", content="a"),
        Message(role="user", content="two"),
        Message(role="assistant", content="b"),
        Message(role="user", content="three"),
        Message(role="assistant", content="c"),
    ]

    assert trim_history(history, limit=2) == history[-2:]
    assert trim_history(history, limit=4) == history[-4:]
    assert trim_history(history, limit=99) == history


def test_trim_history_never_splits_a_tool_round():
    history = [
        Message(role="user", content="one"),
        Message(role="assistant", content="a"),
        Message(role="user", content="two"),
        Message(role="assistant", content=""),
        Message(role="tool", content="result", tool_call_id="call_1"),
        Message(role="assistant", content="done"),
    ]

    trimmed = trim_history(history, limit=3)

    # The last turn alone is four messages; keeping it whole beats honouring
    # the limit and starting the transcript with an orphan tool result.
    assert trimmed == history[2:]
    assert trimmed[0].role == "user"
