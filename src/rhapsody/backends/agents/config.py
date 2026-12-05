"""RHAPSODY's agent types: what an agent is and what one turn returns, for every engine.

These dataclasses belong to RHAPSODY, not to an engine (decision D1 in
:mod:`rhapsody.backends.agents.contract`). An agent backend maps them to its engine's own types;
engine-only settings go in ``AgentSpec.options``, as a typed options object of that backend (for
example ``DragonAgentOptions``). They import nothing from any engine.

- :class:`AgentSpec`: one agent (id, role, tools, MCP servers, limits, starting history).
- :class:`TurnResult`: the outcome of one turn (answer, error, messages added, usage, and the
  tool calls a suspended turn waits on).
- :class:`ToolCall`: a tool call the engine did not run, for the owner to run (D3).
- :class:`MCPServer`: an MCP server whose tools an agent can call.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from dataclasses import field
from typing import Any

__all__ = ["AgentSpec", "MCPServer", "ToolCall", "TurnResult"]

# Roles a starting history may hold. The system prompt is ``AgentSpec.role``, never a message.
_HISTORY_ROLES = ("user", "assistant", "tool")


@dataclass(frozen=True)
class MCPServer:
    """An MCP server whose tools an agent can call.

    The fields are those of Dragon's ``MCPServerConfig``; only ``timeout`` has another default.
    An engine that cannot honour one of them refuses the agent at start (D5).

    Args:
        url: The server's HTTP or HTTPS endpoint.
        alias: A short label, unique per agent, that scopes the server's tool names.
        token: A bearer token, if the server needs one.
        max_retries: Connection attempts before giving up.
        retry_delay: Seconds between attempts.
        timeout: Seconds one request to the server may take, a tool call included: a tool call
            that takes longer fails. ``None`` (the default) leaves the bound to the backend,
            which keeps it no shorter than the agent's ``turn_timeout``; the Dragon backend
            uses ``turn_timeout`` itself. On Dragon the same bound also applies to each request
            while connecting.

    Raises:
        ValueError: If ``alias`` is empty, or ``timeout`` is neither ``None`` nor a finite
            number of seconds > 0.
    """

    url: str
    alias: str
    token: str | None = None
    max_retries: int = 3
    retry_delay: float = 0.5
    timeout: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.alias, str) or not self.alias.strip():
            raise ValueError(f"MCPServer needs a non-empty alias (url={self.url!r})")
        timeout = self.timeout
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError(
                f"MCPServer {self.alias!r}: timeout must be None or a finite number of seconds "
                f"> 0, got {timeout!r}"
            )


@dataclass
class AgentSpec:
    """One agent, for any agent backend.

    Args:
        agent_id: The agent's name, chosen by its owner and used as given (D4).
        role: The system prompt.
        tools: A reference to the agent's tools that the engine interprets, for example
            ``"package.module:attribute"`` for Dragon.
        mcp_servers: MCP servers whose tools the agent can call.
        max_tool_call_iterations: Most model and tool rounds in one turn.
        turn_timeout: Seconds one turn may take; ``None`` means no limit.
        initial_messages: The conversation the agent starts from, for example a saved one: user,
            assistant and tool messages, in order, as chat-message dicts. A saved conversation is
            each turn's input (its prompt as a user message, or the tool results it handed back,
            D3), then its ``TurnResult.new_messages``, fed back in as they are. The backend keeps
            the messages as given, tool-call ids included, even those of another engine. The
            last assistant message may have tool calls with no results yet: an engine that
            suspends turns then waits for them, and one that never does refuses the history
            (D3). Empty means a new conversation. A backend that cannot start from a history
            refuses a non-empty one (D5).
        options: Settings only one engine has, as that backend's options type; ``None`` means
            the backend's defaults.

    Raises:
        ValueError: If ``agent_id`` is not a non-empty string, or a message of
            ``initial_messages`` is not a chat message of a user, the assistant or a tool.
    """

    agent_id: str
    role: str = ""
    tools: str | None = None
    mcp_servers: list[MCPServer] = field(default_factory=list)
    max_tool_call_iterations: int = 20
    turn_timeout: float | None = 600.0
    initial_messages: list[dict[str, Any]] = field(default_factory=list)
    options: Any = None

    def __post_init__(self) -> None:
        if not isinstance(self.agent_id, str) or not self.agent_id.strip():
            raise ValueError(
                f"AgentSpec.agent_id must be a non-empty string, got {self.agent_id!r}"
            )
        if not isinstance(self.initial_messages, list):
            raise ValueError(
                f"AgentSpec {self.agent_id!r}: initial_messages must be a list of messages, got "
                f"{type(self.initial_messages).__name__}"
            )
        for index, message in enumerate(self.initial_messages):
            problem = _message_problem(message)
            if problem is not None:
                raise ValueError(
                    f"AgentSpec {self.agent_id!r}: initial_messages[{index}] {problem}"
                )


def _message_problem(message: Any) -> str | None:
    """Why ``message`` cannot be part of a starting history, or None if it can."""
    if not isinstance(message, dict):
        return f"is a {type(message).__name__}, not a dict"
    role = message.get("role")
    if role == "system":
        return "is a system message: set the system prompt with AgentSpec.role"
    if role not in _HISTORY_ROLES:
        return f"has role {role!r}, not one of {list(_HISTORY_ROLES)}"
    content = message.get("content")
    if role == "assistant":
        tool_calls = message.get("tool_calls")
        if tool_calls is not None:
            problem = _tool_calls_problem(tool_calls)
            if problem is not None:
                return problem
        if isinstance(content, str) or (content is None and tool_calls):
            return None
        return "is an assistant message with neither string content nor tool_calls"
    if not isinstance(content, str):
        return f"is a {role} message without string content"
    if role == "tool" and not _is_name(message.get("tool_call_id")):
        return "is a tool message without a tool_call_id"
    return None


def _tool_calls_problem(tool_calls: Any) -> str | None:
    """Why an assistant message's ``tool_calls`` cannot be kept as given, or None if they can."""
    if not isinstance(tool_calls, list):
        return f"has tool_calls that are a {type(tool_calls).__name__}, not a list"
    for index, call in enumerate(tool_calls):
        function = call.get("function") if isinstance(call, dict) else None
        if not _is_name(call.get("id") if isinstance(call, dict) else None):
            return f"has tool_calls[{index}] without an id"
        if not isinstance(function, dict) or not _is_name(function.get("name")):
            return f"has tool_calls[{index}] without a function name"
    return None


def _is_name(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


@dataclass
class ToolCall:
    """A tool call the engine did not run: a suspended turn waits for its result (D3).

    The assistant's message that made the call, the last of the turn's ``new_messages``, holds
    the same call with the same id. The owner runs it and hands its result back in the agent's
    next turn, as a tool message whose ``tool_call_id`` is ``id``.

    Args:
        id: The call's id, as the model gave it.
        name: The tool's name.
        arguments: The call's arguments: the model's JSON, parsed as an object.

    Raises:
        ValueError: If ``id`` or ``name`` is not a non-empty string, or ``arguments`` is not a
            dict.
    """

    id: str
    name: str
    arguments: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in ("id", "name"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"ToolCall.{name} must be a non-empty string, got {value!r}")
        if not isinstance(self.arguments, dict):
            raise ValueError(
                f"ToolCall {self.id!r}: arguments must be a dict, got "
                f"{type(self.arguments).__name__}"
            )


@dataclass
class TurnResult:
    """The outcome of one turn that the engine ran; the turn task's ``return_value`` (D2).

    A turn's status is its task's final state (D3); ``ok`` says whether ``error`` is unset, and
    ``suspended`` whether the turn stopped on tool calls for the owner to run.

    Args:
        agent_id: The agent that ran the turn.
        turn: The turn's index since this start of the agent, from 0 (D4).
        answer: The final answer, or ``None`` if the turn failed or is suspended.
        error: Why the turn failed, or ``None``.
        new_messages: The messages the turn added to the conversation after its input, its
            prompt or the tool results it handed back (D3): the assistant's tool calls, the
            results of the tools it ran and the final answer. The input is not one of them.
        elapsed: Seconds the turn took in the engine.
        usage: Token usage under the contract's ``USAGE_KEYS``, or ``None``.
        session_ended: True if the agent's session ended with this turn: no later turn can run.
        pending_tool_calls: The tool calls the turn stopped on, for the owner to run; empty
            unless the turn is suspended (D3). The agent's next turn hands back their results.

    Raises:
        ValueError: If ``pending_tool_calls`` is not a list of ``ToolCall`` objects with
            distinct ids, or holds calls and the turn also has an answer, an error or
            ``session_ended`` (D3).
    """

    agent_id: str
    turn: int
    answer: str | None
    error: str | None
    new_messages: list[dict[str, Any]] = field(default_factory=list)
    elapsed: float = 0.0
    usage: dict[str, Any] | None = None
    session_ended: bool = False
    pending_tool_calls: list[ToolCall] = field(default_factory=list)

    def __post_init__(self) -> None:
        calls = self.pending_tool_calls
        if not isinstance(calls, list):
            raise ValueError(
                "TurnResult.pending_tool_calls must be a list of ToolCall, got "
                f"{type(calls).__name__}"
            )
        if not calls:
            return
        if not all(isinstance(call, ToolCall) for call in calls):
            raise ValueError("TurnResult.pending_tool_calls must hold ToolCall objects")
        ids = [call.id for call in calls]
        if len(set(ids)) != len(ids):
            raise ValueError(f"TurnResult.pending_tool_calls repeat an id: {ids}")
        if self.answer is not None or self.error is not None:
            raise ValueError("a suspended turn has no answer and no error (D3)")
        if self.session_ended:
            raise ValueError("a suspended turn waits for results, so its session goes on (D3)")

    @property
    def ok(self) -> bool:
        """True if the turn succeeded (no ``error``)."""
        return self.error is None

    @property
    def suspended(self) -> bool:
        """True if the turn stopped on tool calls for the owner to run (D3)."""
        return bool(self.pending_tool_calls)
