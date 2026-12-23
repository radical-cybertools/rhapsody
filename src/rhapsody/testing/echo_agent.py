"""EchoAgentBackend: an agent engine for tests, with no Dragon, and the template for a new engine.

It passes :class:`rhapsody.testing.agents.AgentBackendConformance`. :class:`EchoEngine` is its
``AgentEngine``, the handles the suite needs; an engine's ``engine`` fixture can follow it::

    class TestEcho(AgentBackendConformance):
        @pytest_asyncio.fixture
        async def engine(self):
            backend = EchoAgentBackend()
            yield EchoEngine(backend)
            await backend.shutdown()

Each turn answers ``"<agent_id> re: <prompt>"``. The agent keeps its conversation, starting from
``AgentSpec.initial_messages`` (:meth:`history`). It honours every engine-neutral field except
tools: a spec with ``tools`` or ``mcp_servers`` is refused for that agent (D5). A held prompt
(:meth:`hold`) makes its turn wait, so tests can catch a turn in flight; ``turn_timeout`` bounds
that wait, and a turn that reaches it fails, as on any engine.

A suspending prompt (:meth:`suspend`) makes its turn stop on two tool calls for the owner to run
(D3); the agent's next turn hands back their results and is answered
``"<agent_id> re: <result>; <result>"``. An agent started from a history whose last assistant
message has tool calls with no results waits for those results. With ``suspends=False`` it is an
engine that never suspends a turn, and refuses such a history (D3, D5). Neither class needs pytest.
"""

from __future__ import annotations

import asyncio
import json
from collections import deque
from collections.abc import Callable
from collections.abc import Iterable

from rhapsody.api.errors import TaskExecutionError
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import MCPServer
from rhapsody.backends.agents.config import ToolCall
from rhapsody.backends.agents.config import TurnResult
from rhapsody.backends.agents.contract import AgentBackend
from rhapsody.backends.agents.contract import AgentState

__all__ = ["EchoAgentBackend", "EchoEngine"]


class _Agent:
    def __init__(self, spec: AgentSpec) -> None:
        self.spec = spec
        self.state = AgentState.ALIVE
        self.history = list(spec.initial_messages)
        self.pending = _pending_calls(self.history)  # the calls the agent waits on (D3)
        self.queue: deque[dict] = deque()
        self.running: asyncio.Task | None = None
        self.stop: asyncio.Task | None = None  # the stop that ends it, once STOPPING
        self.turns = 0
        self.in_flight = 0
        self.max_in_flight = 0


class EchoAgentBackend(AgentBackend):
    def __init__(self, name: str = "agents", *, suspends: bool = True) -> None:
        super().__init__(name)
        self._agents: dict[str, _Agent] = {}
        self._state = "running"
        self.gates: dict[str, asyncio.Event] = {}
        self.started: set[tuple[str, str]] = set()
        self.suspends = suspends
        self.suspending: set[str] = set()

    def hold(self, prompt: str) -> asyncio.Event:
        """Make the turn with ``prompt`` wait until the returned event is set.

        ``EchoEngine.hold`` wraps it into the release callable of ``AgentEngine.hold``.
        """
        self.gates[prompt] = asyncio.Event()
        return self.gates[prompt]

    def suspend(self, prompt: str) -> None:
        """Make the turn with ``prompt`` stop on two tool calls for the owner to run (D3)."""
        if not self.suspends:
            raise RuntimeError(f"agent backend {self.name!r} never suspends a turn")
        self.suspending.add(prompt)

    def history(self, agent_id: str) -> list[dict]:
        """A copy of the conversation the agent holds: its starting history, then its turns'."""
        return list(self._agents[agent_id].history)

    def max_in_flight(self, agent_id: str) -> int:
        """The most turns of the agent that ran at once (the contract allows one)."""
        return self._agents[agent_id].max_in_flight

    # -- the agent lifecycle

    @property
    def agents(self) -> dict[str, AgentState]:
        return {agent_id: agent.state for agent_id, agent in self._agents.items()}

    def agent_state(self, agent_id: str) -> AgentState | None:
        agent = self._agents.get(agent_id)
        return None if agent is None else agent.state

    async def start_agents(self, specs: Iterable[AgentSpec]) -> dict[str, BaseException]:
        failures: dict[str, BaseException] = {}
        for spec in self._check_specs(specs):
            old = self._agents.get(spec.agent_id)
            if old is not None and old.state is AgentState.ALIVE:
                failures[spec.agent_id] = ValueError(f"duplicate agent_id {spec.agent_id!r}")
            elif spec.tools is not None or spec.mcp_servers:
                failures[spec.agent_id] = NotImplementedError("EchoAgentBackend runs no tools (D5)")
            else:
                try:
                    agent = _Agent(spec)
                except ValueError as exc:  # a pending call it cannot hand to the owner
                    failures[spec.agent_id] = exc
                    continue
                if agent.pending and not self.suspends:
                    failures[spec.agent_id] = NotImplementedError(
                        f"agent {spec.agent_id!r}: its history ends with tool calls that have no "
                        "results, and this backend never suspends a turn, so no turn could hand "
                        "them back (D3)"
                    )
                else:
                    self._agents[spec.agent_id] = agent
        return failures

    async def stop_agents(self, agent_ids=None, timeout=None) -> dict[str, BaseException]:
        ids = list(self._agents) if agent_ids is None else list(agent_ids)
        unknown = [i for i in ids if i not in self._agents]
        if unknown:
            raise ValueError(f"no agents {unknown} on backend {self.name!r}")
        selected = [self._agents[i] for i in ids]
        under_way = {
            agent.stop
            for agent in selected
            if agent.state is AgentState.STOPPING and agent.stop is not None
        }
        stopping = [agent for agent in selected if agent.state is AgentState.ALIVE]
        for agent in stopping:
            agent.state = AgentState.STOPPING
            while agent.queue:
                self._fail(agent.queue.popleft(), "agent stopped")
        stop = None
        if stopping:
            stop = asyncio.ensure_future(self._stop(stopping, timeout))
            for agent in stopping:
                agent.stop = stop

        # The stops run as tasks, and asyncio.wait never cancels what it waits on: a caller
        # cancelled here leaves them running to the end, so no agent stays STOPPING. An agent
        # another stop is ending is waited for until the timeout.
        errors: dict[str, BaseException] = {}
        if under_way:
            await asyncio.wait(under_way, timeout=timeout)
            for agent in selected:
                if agent.stop in under_way and not agent.stop.done():
                    errors[agent.spec.agent_id] = TimeoutError(
                        f"agent {agent.spec.agent_id!r} is still being stopped by an earlier stop"
                    )
        if stop is not None:
            await asyncio.wait([stop])
            stop.result()
        return errors

    async def _stop(self, stopping: list[_Agent], timeout: float | None) -> None:
        """Let the running turns of ``stopping`` agents end within ``timeout``, then cancel them."""
        running = [agent.running for agent in stopping if agent.running is not None]
        if running:
            _, late = await asyncio.wait(running, timeout=timeout)
            for task in late:
                task.cancel()  # _turn fails its turn "agent stopped"
            await asyncio.gather(*late, return_exceptions=True)
        for agent in stopping:
            agent.state = AgentState.STOPPED

    # -- turns

    async def submit_tasks(self, tasks: list[dict]) -> None:
        for task in tasks:
            agent = self._agents.get(task.get("agent_id"))
            if task.get("agent_id") is None:
                self._fail(task, "EchoAgentBackend runs turns of agents only: set agent_id")
            elif agent is None or agent.state is not AgentState.ALIVE:
                self._fail(task, f"agent {task['agent_id']!r} is unknown or stopped")
            else:
                self._callback_func(task, "RUNNING")
                agent.queue.append(task)
                self._run_next(agent)

    def _run_next(self, agent: _Agent) -> None:
        if agent.running is None and agent.queue and agent.state is AgentState.ALIVE:
            agent.running = asyncio.ensure_future(self._turn(agent, agent.queue.popleft()))

    async def _turn(self, agent: _Agent, task: dict) -> None:
        agent_id, prompt, results = agent.spec.agent_id, task["prompt"], task.get("tool_results")
        agent.in_flight += 1
        agent.max_in_flight = max(agent.max_in_flight, agent.in_flight)
        self.started.add((agent_id, prompt))
        try:
            if prompt in self.gates:
                limit = agent.spec.turn_timeout
                try:
                    await asyncio.wait_for(self.gates[prompt].wait(), limit)
                except asyncio.TimeoutError:
                    self._time_out(agent, task, limit)
                    return
            refusal = _refusal(agent, results)
            if refusal is not None:
                self._fail(task, refusal)  # the agent keeps waiting, or not, as it did
                return
            if results is None:
                agent.history.append({"role": "user", "content": prompt})
                said = prompt
            else:
                agent.history.extend(results)
                said = "; ".join(result["content"] for result in results)
            sent = len(agent.history)
            pending: list[ToolCall] = []
            if results is None and prompt in self.suspending:
                answer = None
                # Ids unique within the conversation, also after a restart from it (D3).
                pending = [
                    ToolCall(f"{agent_id}-m{sent}-c{k}", name, {"prompt": prompt})
                    for k, name in enumerate(("lookup", "simulate"))
                ]
                new = [{"role": "assistant", "content": None, "tool_calls": _calls_of(pending)}]
            else:
                answer = f"{agent_id} re: {said}"
                new = [{"role": "assistant", "content": answer}]  # added after the turn's input
            agent.history.extend(new)
            agent.pending = pending
            usage = {"prompt_tokens": sent, "output_tokens": 1, "cached_prompt_tokens": 0}
            usage.update(model_calls=1, partial=False)
            task["return_value"] = TurnResult(
                agent_id,
                agent.turns,
                answer,
                None,
                new,
                elapsed=0.0,
                usage=usage,
                pending_tool_calls=pending,
            )
            task["response"], task["usage"] = answer, usage
            agent.turns += 1
            self._callback_func(task, "DONE")
        except asyncio.CancelledError:
            self._fail(task, "agent stopped")
        finally:
            agent.in_flight -= 1
            agent.running = None
            self._run_next(agent)

    def _time_out(self, agent: _Agent, task: dict, limit: float) -> None:
        """End a turn that reached ``turn_timeout``: FAILED, with the result of the turn it ran; the
        agent stays, waiting on the calls it waited on."""
        error = f"TimeoutError: turn exceeded {limit} s"
        usage = {"prompt_tokens": 0, "output_tokens": 0, "cached_prompt_tokens": 0}
        usage.update(model_calls=0, partial=False)
        task["return_value"] = TurnResult(
            agent.spec.agent_id, agent.turns, None, error, [], elapsed=limit, usage=usage
        )
        task["response"], task["usage"] = None, usage
        agent.turns += 1
        self._fail(task, error)

    def _fail(self, task: dict, message: str) -> None:
        task["exception"] = TaskExecutionError(task["uid"], message)
        self._callback_func(task, "FAILED")

    async def cancel_task(self, uid: str) -> bool:
        return False  # D6: stop_agents is the way to end an agent

    # -- backend lifecycle

    async def shutdown(self) -> None:
        if self._state == "running":
            self._state = "shutting_down"
            await self.stop_agents()
            self._state = "shutdown"

    def state(self) -> str:
        return self._state


def _refusal(agent: _Agent, results: list[dict] | None) -> str | None:
    """Why the agent cannot take this turn (D3), or None: a waiting agent takes only the result of
    each call it waits on, and an agent that waits on none takes no results."""
    waiting = [call.id for call in agent.pending]
    agent_id = agent.spec.agent_id
    if results is None:
        if waiting:
            return (
                f"agent {agent_id!r} waits for the results of tool calls {waiting}: hand them "
                "back with tool_results"
            )
        return None
    if not waiting:
        return f"agent {agent_id!r} waits for no tool results"
    given = [result["tool_call_id"] for result in results]
    if sorted(given) != sorted(waiting):
        return f"agent {agent_id!r} waits for the results of tool calls {waiting}, got {given}"
    return None


def _pending_calls(history: list[dict]) -> list[ToolCall]:
    """The tool calls of the history's last assistant message that no tool message answers, if only
    tool messages follow it."""
    for index in range(len(history) - 1, -1, -1):
        if history[index]["role"] != "tool":
            break
    else:
        return []
    message = history[index]
    if message["role"] != "assistant":
        return []
    answered = {later.get("tool_call_id") for later in history[index + 1 :]}
    return [
        ToolCall(call["id"], call["function"]["name"], _arguments(call))
        for call in message.get("tool_calls") or ()
        if call["id"] not in answered
    ]


def _arguments(call: dict) -> dict:
    """The call's arguments as a dict; never ``{}`` in place of arguments it cannot read (D3).

    No ``arguments``, ``None`` or ``""`` means none; any other value must be an object, or a JSON
    object as text. (The chat route, as vLLM, is laxer: it reads any falsy value as none.)
    """
    arguments = call["function"].get("arguments")
    if arguments is None or arguments == "":
        arguments = {}
    if isinstance(arguments, str):
        try:
            arguments = json.loads(arguments)
        except ValueError:
            arguments = None
    if not isinstance(arguments, dict):
        raise ValueError(
            f"tool call {call['id']!r} has arguments that are not a JSON object, so the agent "
            "cannot wait for its result (D3)"
        )
    return arguments


def _calls_of(calls: list[ToolCall]) -> list[dict]:
    """The calls as the assistant's message holds them, in the chat-message shape."""
    return [
        {
            "id": call.id,
            "type": "function",
            "function": {"name": call.name, "arguments": json.dumps(call.arguments)},
        }
        for call in calls
    ]


class EchoEngine:
    """The :class:`rhapsody.testing.agents.AgentEngine` of an :class:`EchoAgentBackend`."""

    def __init__(self, backend: EchoAgentBackend) -> None:
        self.backend = backend
        # The optional parts of the contract the engine does not implement (AgentEngine).
        self.unsupported = frozenset() if backend.suspends else frozenset({"suspend"})

    def hold(self, prompt: str) -> Callable[[], None]:
        return self.backend.hold(prompt).set

    def running(self, agent_id: str, prompt: str) -> bool:
        return (agent_id, prompt) in self.backend.started

    def max_in_flight(self, agent_id: str) -> int:
        return self.backend.max_in_flight(agent_id)

    def answer(self, agent_id: str, prompt: str) -> str:
        return f"{agent_id} re: {prompt}"

    def history(self, agent_id: str) -> list[dict]:
        return self.backend.history(agent_id)

    def suspend(self, prompt: str) -> None:
        self.backend.suspend(prompt)

    def unsupported_spec(self, agent_id: str) -> AgentSpec:
        # EchoAgentBackend runs no tools, so an MCP server is a field it cannot honour (D5).
        return AgentSpec(
            agent_id, mcp_servers=[MCPServer(url="http://localhost:1/mcp", alias="sim")]
        )
