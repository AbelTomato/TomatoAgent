"""ACP v1 agent implementation.

Only the protocol surface lives here. Model calls, MCP tooling and the agent
loop stay in ``app.harness`` so the transport can be tested in isolation.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from acp import (
    PROTOCOL_VERSION,
    InitializeResponse,
    NewSessionResponse,
    PromptResponse,
    RequestError,
    run_agent,
)
from acp.schema import (
    AgentCapabilities,
    Implementation,
    McpCapabilities,
    PromptCapabilities,
    SessionCapabilities,
    SessionSystemPromptCapabilities,
)

from app import __version__
from app.acp.mapping import to_update
from app.agent.models import ToolDefinition
from app.harness.config import HarnessConfig
from app.harness.loop import AgentLoop, LoopError
from app.harness.mcp import McpError, McpSession, McpTool, spec_from_acp
from app.harness.prompt import build_system_message
from app.harness.session import SessionState, TurnHandle, await_turn, trim_history

if TYPE_CHECKING:  # annotations only: httpx is imported on the first prompt
    import httpx

    from app.llm.streaming import ChatStreamClient

logger = logging.getLogger(__name__)

AGENT_NAME = "tomato-agent"
AGENT_TITLE = "Tomato Agent"


class TomatoAgent:
    """ACP agent bound to a single Desk conversation process."""

    def __init__(
        self,
        config: HarnessConfig,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._connection: Any = None
        self._sessions: dict[str, SessionState] = {}
        self._transport = transport
        # Built on the first prompt: importing httpx pulls in ssl, httpcore and
        # certifi, which is ~80 ms of the one-second handshake budget and is
        # useless until a model call actually happens.
        self._stream_client: ChatStreamClient | None = None

    @property
    def stream_client(self) -> ChatStreamClient:
        if self._stream_client is None:
            from app.llm.streaming import ChatStreamClient

            self._stream_client = ChatStreamClient(
                base_url=self.config.base_url,
                api_key=self.config.api_key,
                model=self.config.model,
                extra_headers=self.config.extra_headers,
                transport=self._transport,
            )
        return self._stream_client

    def on_connect(self, connection: Any) -> None:
        self._connection = connection

    def session(self, session_id: str) -> SessionState | None:
        return self._sessions.get(session_id)

    async def initialize(
        self,
        protocol_version: int,
        client_capabilities: Any = None,
        client_info: Any = None,
        **_: Any,
    ) -> InitializeResponse:
        logger.info(
            "initialize protocol=%s client=%s",
            protocol_version,
            getattr(client_info, "name", "unknown"),
        )
        return InitializeResponse(
            protocol_version=PROTOCOL_VERSION,
            agent_info=Implementation(
                name=AGENT_NAME,
                title=AGENT_TITLE,
                version=__version__,
            ),
            agent_capabilities=AgentCapabilities(
                load_session=False,
                prompt_capabilities=PromptCapabilities(),
                mcp_capabilities=McpCapabilities(),
                session_capabilities=SessionCapabilities(
                    system_prompt=SessionSystemPromptCapabilities()
                ),
            ),
            auth_methods=[],
        )

    async def new_session(
        self,
        cwd: str,
        additional_directories: Any = None,
        mcp_servers: Any = None,
        system_prompt: Any = None,
        config_options: Any = None,
        **_: Any,
    ) -> NewSessionResponse:
        sessions: list[McpSession] = []
        tools: list[McpTool] = []
        owners: dict[str, McpSession] = {}
        try:
            for server in mcp_servers or []:
                spec = spec_from_acp(server, cwd=cwd)
                session = McpSession(spec)
                found = await session.start()
                sessions.append(session)
                for tool in found:
                    if tool.name in owners:
                        raise McpError("duplicate_tool_name")
                    owners[tool.name] = session
                    tools.append(tool)
        except McpError as error:
            for session in sessions:
                await session.close()
            logger.warning("session mcp startup failed code=%s", error.code)
            raise RequestError(
                -32603,
                "MCP server failed to start",
                {"code": error.code},
            ) from None

        session_id = uuid4().hex
        self._sessions[session_id] = SessionState(
            session_id=session_id,
            cwd=cwd,
            system_message=build_system_message(_system_prompt_text(system_prompt)),
            tools=tools,
            mcp_sessions=sessions,
            tool_owners=owners,
        )
        logger.info(
            "session created id=%s mcp_servers=%d tools=%d",
            session_id,
            len(sessions),
            len(tools),
        )
        return NewSessionResponse(session_id=session_id)

    async def prompt(
        self,
        session_id: str,
        prompt: Any,
        **_: Any,
    ) -> PromptResponse:
        # Imported here so the handshake never pays for httpx; the module is
        # cached after the first prompt.
        from app.llm.streaming import StreamError

        state = self._sessions.get(session_id)
        if state is None:
            raise RequestError.invalid_params({"code": "unknown_session"})
        if state.turn is not None:
            raise RequestError(-32603, "prompt already in progress", {"code": "prompt_in_progress"})

        text = _prompt_text(prompt)
        if not text.strip():
            raise RequestError.invalid_params({"code": "empty_prompt"})

        turn = TurnHandle()
        state.turn = turn
        task = asyncio.create_task(
            self._build_loop(state, turn).run(state.history, text),
            name=f"turn:{session_id}",
        )
        turn.bind(task)
        try:
            outcome = await await_turn(task, turn)
        except StreamError as error:
            logger.warning("prompt failed code=%s", error.code)
            raise RequestError(
                -32603, "model request failed", {"code": error.code}
            ) from None
        except LoopError as error:
            logger.warning("prompt failed code=%s", error.code)
            raise RequestError(-32603, "turn failed", {"code": error.code}) from None
        finally:
            state.turn = None

        if outcome is None:
            # A cancelled turn is dropped from the working transcript: Desk keeps
            # the authoritative record, and a half-finished tool round would
            # leave an assistant message whose result never arrives.
            logger.info("prompt cancelled id=%s", session_id)
            return PromptResponse(stop_reason="cancelled")

        state.history = trim_history(list(outcome.messages))
        logger.info(
            "prompt finished id=%s stop=%s rounds=%d",
            session_id,
            outcome.stop_reason,
            outcome.rounds,
        )
        return PromptResponse(stop_reason=outcome.stop_reason)

    def _build_loop(self, state: SessionState, turn: TurnHandle) -> AgentLoop:
        return AgentLoop(
            system_message=state.system_message,
            tools=[
                ToolDefinition(
                    name=tool.name,
                    description=tool.description,
                    parameters=tool.parameters,
                )
                for tool in state.tools
            ],
            complete=self.stream_client.stream,
            call_tool=self._tool_caller(state),
            emit=self._emitter(state, turn),
        )

    @staticmethod
    def _tool_caller(state: SessionState) -> Any:
        async def call(name: str, arguments: dict[str, Any]) -> str:
            session = state.tool_owners.get(name)
            if session is None:
                raise McpError("unknown_tool")
            return await session.call_tool(name, arguments)

        return call

    def _emitter(self, state: SessionState, turn: TurnHandle) -> Any:
        async def emit(event: Any) -> None:
            # A cancelled turn must not push further frames: Desk has already
            # been told the turn stopped. This also covers a task that ignored
            # cancellation until the grace timeout expired.
            if turn.cancel_requested:
                return
            await self._send_update(state.session_id, to_update(event))

        return emit

    async def _send_update(self, session_id: str, update: Any) -> None:
        if self._connection is None:
            # Unit tests drive the agent without a transport; the turn must
            # still complete instead of failing on a missing notification sink.
            return
        await self._connection.session_update(session_id=session_id, update=update)

    async def cancel(self, session_id: str, **_: Any) -> None:
        """``session/cancel`` is a notification: report through ``stopReason``."""

        state = self._sessions.get(session_id)
        if state is None:
            logger.info("cancel ignored unknown session id=%s", session_id)
            return
        turn = state.turn
        if turn is None:
            logger.info("cancel ignored idle session id=%s", session_id)
            return
        if not turn.cancel():
            logger.info("cancel already requested id=%s", session_id)
            return
        logger.info("cancel accepted id=%s", session_id)

    async def aclose(self) -> None:
        sessions = list(self._sessions.values())
        self._sessions.clear()
        for state in sessions:
            if state.turn is not None:
                state.turn.cancel()
        for state in sessions:
            for session in state.mcp_sessions:
                await session.close()


def _system_prompt_text(system_prompt: Any) -> str:
    if system_prompt is None:
        return ""
    content = getattr(system_prompt, "content", None)
    if content is None and isinstance(system_prompt, dict):
        content = system_prompt.get("content")
    texts: list[str] = []
    for block in content or []:
        text = getattr(block, "text", None)
        if text is None and isinstance(block, dict):
            text = block.get("text")
        if isinstance(text, str) and text.strip():
            texts.append(text)
    return "\n\n".join(texts)


def _prompt_text(prompt: Any) -> str:
    """Join the text blocks of a ``session/prompt`` payload.

    Images and resources are out of scope for M4 (see the plan's exclusions),
    so they are skipped rather than forwarded as broken text.
    """

    texts: list[str] = []
    for block in prompt or []:
        text = getattr(block, "text", None)
        if text is None and isinstance(block, dict):
            text = block.get("text")
        if isinstance(text, str) and text.strip():
            texts.append(text)
    return "\n\n".join(texts)


async def serve(config: HarnessConfig) -> int:
    agent = TomatoAgent(config)
    try:
        await run_agent(agent)
    finally:
        await agent.aclose()
    return 0
