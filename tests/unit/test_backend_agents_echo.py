"""The agent contract on EchoAgentBackend: a non-Dragon engine passes the same suite as Dragon's."""

import pytest

from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.contract import AgentState
from rhapsody.testing.agents import AgentBackendConformance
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


@pytest.mark.parametrize("arguments", ["{not json", "[13]"], ids=["not-json", "not-an-object"])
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
