"""Session state, turn cancellation and the history budget.

ACP handlers run in different tasks: ``session/prompt`` owns the turn while
``session/cancel`` is delivered as a notification to another task. The two
paths share exactly two things — the in-flight turn and the transcript — so
both live here instead of inside the protocol layer.

Cancellation is forceful at the task level (the stream may be blocked on a
socket) and cooperative at the event level (a cancelled turn must not emit any
further ``session/update``). ``TurnHandle`` carries both halves.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass, field
from typing import Any

from app.agent.models import Message
from app.harness.mcp import McpSession, McpTool

logger = logging.getLogger(__name__)

# Desk's transcript is authoritative (contract §6); this list is only the
# working set a turn needs to stay coherent. Whole turns are dropped so a tool
# call can never lose its result message.
MAX_HISTORY_MESSAGES = 40

# ``session/cancel`` must settle inside two seconds even if the provider stream
# does not unwind the instant its task is cancelled.
CANCEL_GRACE_SECONDS = 2.0


class TurnHandle:
    """The single in-flight ``session/prompt`` of one session."""

    def __init__(self) -> None:
        self._task: asyncio.Task[Any] | None = None
        self._cancel_requested = False
        self._cancelled = asyncio.Event()

    @property
    def cancel_requested(self) -> bool:
        return self._cancel_requested

    def bind(self, task: asyncio.Task[Any]) -> None:
        """Attach the task that runs the turn.

        ``cancel`` may arrive before the task is created; binding a task after
        the fact still honours that request.
        """

        self._task = task
        if self._cancel_requested and not task.done():
            task.cancel()

    def cancel(self) -> bool:
        """Request cancellation; ``False`` when the turn was already cancelled."""

        if self._cancel_requested:
            return False
        self._cancel_requested = True
        self._cancelled.set()
        if self._task is not None and not self._task.done():
            self._task.cancel()
        return True

    async def wait_cancelled(self) -> None:
        await self._cancelled.wait()


@dataclass
class SessionState:
    session_id: str
    cwd: str
    system_message: Message
    tools: list[McpTool] = field(default_factory=list)
    mcp_sessions: list[McpSession] = field(default_factory=list)
    tool_owners: dict[str, McpSession] = field(default_factory=dict)
    history: list[Message] = field(default_factory=list)
    turn: TurnHandle | None = None


async def await_turn(
    task: asyncio.Task[Any],
    turn: TurnHandle,
    *,
    grace_seconds: float = CANCEL_GRACE_SECONDS,
) -> Any | None:
    """Await a turn; ``None`` means it was cancelled.

    ``asyncio.wait`` is used instead of ``await task`` so the cancellation this
    module causes is not mistaken for the whole request being cancelled: an
    outer cancellation still propagates, an inner one becomes a ``cancelled``
    stop reason. Anything the turn raised is re-raised from ``task.result()``.
    """

    waiter = asyncio.ensure_future(turn.wait_cancelled())
    try:
        await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done():
            done, _ = await asyncio.wait({task}, timeout=grace_seconds)
            if task not in done:
                logger.warning("cancelled turn overran grace=%.1fs", grace_seconds)
                _detach(task)
                return None
    except asyncio.CancelledError:
        # The request itself is going away (stdin EOF, transport closed).
        task.cancel()
        raise
    finally:
        waiter.cancel()
        with contextlib.suppress(BaseException):
            await waiter

    if task.cancelled():
        return None
    return task.result()


def trim_history(history: list[Message], *, limit: int = MAX_HISTORY_MESSAGES) -> list[Message]:
    """Keep the newest whole turns that fit in ``limit`` messages."""

    if limit <= 0 or len(history) <= limit:
        return list(history)
    starts = [index for index, message in enumerate(history) if message.role == "user"]
    if not starts:
        return list(history[-limit:])
    keep_from = starts[-1]
    for start in reversed(starts):
        if len(history) - start > limit:
            break
        keep_from = start
    return list(history[keep_from:])


def _detach(task: asyncio.Task[Any]) -> None:
    """Abandon a task that ignored cancellation without leaking its exception."""

    def consume(done: asyncio.Task[Any]) -> None:
        with contextlib.suppress(BaseException):
            done.exception()

    task.add_done_callback(consume)
