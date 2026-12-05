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
``AgentSpec.initial_messages``. It honours every engine-neutral field except tools: a spec with
``tools`` or ``mcp_servers`` is refused for that agent (D5). A held prompt (:meth:`hold`) makes its
turn wait, so tests can catch a turn in flight. Neither class needs pytest.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
from collections.abc import Iterable

from rhapsody.api.errors import TaskExecutionError
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import MCPServer
from rhapsody.backends.agents.config import TurnResult
from rhapsody.backends.agents.contract import AgentBackend
from rhapsody.backends.agents.contract import AgentState

__all__ = ["EchoAgentBackend", "EchoEngine"]


class _Agent:
    def __init__(self, spec: AgentSpec) -> None:
        self.spec = spec
        self.state = AgentState.ALIVE
        self.history = list(spec.initial_messages)
        self.queue: deque[dict] = deque()
        self.running: asyncio.Task | None = None
        self.turns = 0
        self.in_flight = 0
        self.max_in_flight = 0


class EchoAgentBackend(AgentBackend):
    def __init__(self, name: str = "agents") -> None:
        super().__init__(name)
        self._agents: dict[str, _Agent] = {}
        self._state = "running"
        self.gates: dict[str, asyncio.Event] = {}
        self.started: set[tuple[str, str]] = set()

    def hold(self, prompt: str) -> asyncio.Event:
        """Make the turn with ``prompt`` wait until the returned event is set.

        ``EchoEngine.hold`` wraps it into the release callable of ``AgentEngine.hold``.
        """
        self.gates[prompt] = asyncio.Event()
        return self.gates[prompt]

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
                self._agents[spec.agent_id] = _Agent(spec)
        return failures

    async def stop_agents(self, agent_ids=None, timeout=None) -> dict[str, BaseException]:
        ids = list(self._agents) if agent_ids is None else list(agent_ids)
        unknown = [i for i in ids if i not in self._agents]
        if unknown:
            raise ValueError(f"no agents {unknown} on backend {self.name!r}")
        stopping = [self._agents[i] for i in ids if self._agents[i].state is AgentState.ALIVE]
        for agent in stopping:
            agent.state = AgentState.STOPPING
            while agent.queue:
                self._fail(agent.queue.popleft(), "agent stopped")
        running = [agent.running for agent in stopping if agent.running is not None]
        if running:
            _, late = await asyncio.wait(running, timeout=timeout)
            for task in late:
                task.cancel()  # _turn fails its turn "agent stopped"
            await asyncio.gather(*late, return_exceptions=True)
        for agent in stopping:
            agent.state = AgentState.STOPPED
        return {}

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
        agent_id, prompt = agent.spec.agent_id, task["prompt"]
        agent.in_flight += 1
        agent.max_in_flight = max(agent.max_in_flight, agent.in_flight)
        self.started.add((agent_id, prompt))
        try:
            if prompt in self.gates:
                await self.gates[prompt].wait()
            answer = f"{agent_id} re: {prompt}"
            agent.history.append({"role": "user", "content": prompt})
            sent = len(agent.history)
            new = [{"role": "assistant", "content": answer}]  # what the turn added after its prompt
            agent.history.extend(new)
            usage = {"prompt_tokens": sent, "output_tokens": 1, "cached_prompt_tokens": 0}
            usage.update(model_calls=1, partial=False)
            task["return_value"] = TurnResult(agent_id, agent.turns, answer, None, new, 0.0, usage)
            task["response"], task["usage"] = answer, usage
            agent.turns += 1
            self._callback_func(task, "DONE")
        except asyncio.CancelledError:
            self._fail(task, "agent stopped")
        finally:
            agent.in_flight -= 1
            agent.running = None
            self._run_next(agent)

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


class EchoEngine:
    """The :class:`rhapsody.testing.agents.AgentEngine` of an :class:`EchoAgentBackend`."""

    def __init__(self, backend: EchoAgentBackend) -> None:
        self.backend = backend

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

    def unsupported_spec(self, agent_id: str) -> AgentSpec:
        # EchoAgentBackend runs no tools, so an MCP server is a field it cannot honour (D5).
        return AgentSpec(
            agent_id, mcp_servers=[MCPServer(url="http://localhost:1/mcp", alias="sim")]
        )
