"""The agent contract on EchoAgentBackend: a non-Dragon engine passes the same suite as Dragon's."""

import asyncio

import pytest

from rhapsody.api import AITask
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.contract import AgentState
from rhapsody.testing.agents import AgentBackendConformance
from rhapsody.testing.agents import _parsed
from rhapsody.testing.echo_agent import EchoAgentBackend
from rhapsody.testing.echo_agent import EchoEngine


@pytest.fixture
async def echo_engine():
    backend = EchoAgentBackend()
    yield EchoEngine(backend)
    await backend.shutdown()


class TestEchoAgentBackendConformance(AgentBackendConformance):
    @pytest.fixture
    def engine(self, echo_engine):
        return echo_engine


class TestEchoAgentBackendThatNeverSuspendsConformance(AgentBackendConformance):
    """An engine that takes a starting history but never suspends a turn (D3)."""

    @pytest.fixture
    async def engine(self):
        backend = EchoAgentBackend(suspends=False)
        yield EchoEngine(backend)
        await backend.shutdown()


class EchoEngineWithoutSuspend:
    """An engine fixture written before suspended turns: neither ``unsupported`` nor
    ``suspend()``."""

    def __init__(self, backend: EchoAgentBackend) -> None:
        self.backend = backend
        self._engine = EchoEngine(backend)

    def __getattr__(self, name):
        if name in ("unsupported", "suspend"):
            raise AttributeError(name)
        return getattr(self._engine, name)


class TestEchoAgentBackendWithoutTheSuspendHandleConformance(AgentBackendConformance):
    """The checks that make a turn suspend skip without ``suspend()``; the rest still run."""

    @pytest.fixture
    async def engine(self):
        backend = EchoAgentBackend()
        yield EchoEngineWithoutSuspend(backend)
        await backend.shutdown()


@pytest.mark.parametrize(
    "arguments",
    ["{not json", "[13]", [], 0, False, "  "],
    ids=["not-json", "not-an-object", "a-list", "zero", "false", "blank"],
)
async def test_a_pending_call_whose_arguments_are_not_an_object_is_refused_at_start(arguments):
    """The engine cannot hand such a call to the owner as a ToolCall (D3), so it reports the agent
    as not started instead of guessing ``{}``."""
    backend = EchoAgentBackend()
    call = {"id": "c1", "type": "function", "function": {"name": "f", "arguments": arguments}}
    history = [
        {"role": "user", "content": "go"},
        {"role": "assistant", "content": None, "tool_calls": [call]},
    ]

    failures = await backend.start_agents(
        [AgentSpec("a0", initial_messages=history), AgentSpec("a1")]
    )

    assert set(failures) == {"a0"}
    assert isinstance(failures["a0"], ValueError)
    assert "JSON object" in str(failures["a0"])
    assert backend.agents == {"a1": AgentState.ALIVE}
    await backend.shutdown()


def test_an_engine_that_never_suspends_has_no_suspend():
    with pytest.raises(RuntimeError, match="never suspends"):
        EchoAgentBackend(suspends=False).suspend("needs a tool")


@pytest.mark.parametrize("given", [{}, {"arguments": None}, {"arguments": ""}])
async def test_a_pending_call_with_no_arguments_has_none(given):
    """No ``arguments``, null or empty text: as the chat route reads them."""
    backend = EchoAgentBackend()
    call = {"id": "c1", "type": "function", "function": {"name": "f", **given}}
    history = [
        {"role": "user", "content": "go"},
        {"role": "assistant", "content": None, "tool_calls": [call]},
    ]

    assert await backend.start_agents([AgentSpec("a0", initial_messages=history)]) == {}
    assert [(c.id, c.arguments) for c in backend._agents["a0"].pending] == [("c1", {})]
    await backend.shutdown()


async def test_a_held_turn_fails_at_turn_timeout_and_the_agent_s_next_turn_runs():
    backend = EchoAgentBackend()
    ended: dict[str, tuple[str, dict]] = {}
    both = asyncio.Event()

    def callback(task, state):
        if state in ("DONE", "FAILED"):
            ended[task["uid"]] = (state, task)
            if len(ended) == 2:
                both.set()

    backend.register_callback(callback)
    assert await backend.start_agents([AgentSpec("a0", turn_timeout=0.05)]) == {}
    release = backend.hold("slow")
    await backend.submit_tasks(
        [
            AITask(prompt="slow", uid="t0", backend="agents", agent_id="a0"),
            AITask(prompt="next", uid="t1", backend="agents", agent_id="a0"),
        ]
    )

    await asyncio.wait_for(both.wait(), 5)
    state, task = ended["t0"]
    assert state == "FAILED" and "turn exceeded 0.05 s" in str(task["exception"])
    result = task["return_value"]
    assert (result.turn, result.answer) == (0, None)
    assert result.error == "TimeoutError: turn exceeded 0.05 s"
    state, task = ended["t1"]
    assert state == "DONE" and task["response"] == "a0 re: next"
    assert task["return_value"].turn == 1
    assert backend.agent_state("a0") is AgentState.ALIVE
    release.set()
    await backend.shutdown()


class EchoWithUsageInAnotherOrder(EchoAgentBackend):
    """Reports each turn's usage keys in reverse order: the contract names the keys, not an
    order."""

    def register_callback(self, func):
        def reordered(task, state):
            if task.get("usage"):
                task["usage"] = dict(reversed(list(task["usage"].items())))
            func(task, state)

        super().register_callback(reordered)


class TestEchoAgentBackendWithUsageInAnotherOrderConformance(AgentBackendConformance):
    @pytest.fixture
    async def engine(self):
        backend = EchoWithUsageInAnotherOrder()
        yield EchoEngine(backend)
        await backend.shutdown()


def test_the_suite_reads_only_null_and_empty_text_as_no_arguments():
    assert _parsed(None) == {} and _parsed("") == {}
    assert _parsed('{"q": 1}') == {"q": 1} and _parsed({"q": 1}) == {"q": 1}
    assert _parsed([]) == [] and _parsed(0) == 0  # what the engine wrote, for the check to see


async def cancelled_stop(backend, ended, timeout):
    """Start a0 with turn t0 running (held) and t1 queued; cancel a stop of a0 mid-wait."""
    backend.register_callback(
        lambda task, state: ended.update({task["uid"]: state}) if state != "RUNNING" else None
    )
    assert await backend.start_agents([AgentSpec("a0")]) == {}
    release = backend.hold("slow")
    await backend.submit_tasks(
        [
            AITask(prompt="slow", uid="t0", backend="agents", agent_id="a0"),
            AITask(prompt="next", uid="t1", backend="agents", agent_id="a0"),
        ]
    )
    stopping = asyncio.ensure_future(backend.stop_agents(["a0"], timeout=timeout))
    await asyncio.sleep(0.05)
    stopping.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stopping
    assert ended == {"t1": "FAILED"}
    return release


async def test_a_cancelled_stop_still_stops_the_agent():
    backend, ended = EchoAgentBackend(), {}
    await cancelled_stop(backend, ended, timeout=0.2)

    await asyncio.wait_for(_until(lambda: backend.agent_state("a0") is AgentState.STOPPED), 5)
    assert ended == {"t0": "FAILED", "t1": "FAILED"}
    await backend.shutdown()


async def test_a_stop_of_a_stopping_agent_waits_for_the_stop_under_way():
    backend, ended = EchoAgentBackend(), {}
    release = await cancelled_stop(backend, ended, timeout=5.0)

    again = asyncio.ensure_future(backend.stop_agents(["a0"], timeout=5.0))
    await asyncio.sleep(0.1)
    assert not again.done()
    release.set()

    assert await asyncio.wait_for(again, 5) == {}
    assert ended == {"t0": "DONE", "t1": "FAILED"}
    assert backend.agent_state("a0") is AgentState.STOPPED
    await backend.shutdown()


async def test_shutdown_waits_for_a_stop_under_way():
    backend, ended = EchoAgentBackend(), {}
    release = await cancelled_stop(backend, ended, timeout=5.0)

    shutting_down = asyncio.ensure_future(backend.shutdown())
    await asyncio.sleep(0.1)
    assert not shutting_down.done()
    release.set()

    await asyncio.wait_for(shutting_down, 5)
    assert ended == {"t0": "DONE", "t1": "FAILED"}
    assert backend.agent_state("a0") is AgentState.STOPPED


async def _until(condition):
    while not condition():
        await asyncio.sleep(0.01)
