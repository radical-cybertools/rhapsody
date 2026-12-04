"""The agent contract on EchoAgentBackend: a non-Dragon engine passes the same suite as Dragon's."""

from types import SimpleNamespace

import pytest

from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import MCPServer
from rhapsody.backends.agents.contract import AgentState
from rhapsody.testing.agents import AgentBackendConformance
from rhapsody.testing.echo_agent import EchoAgentBackend


def handles(backend: EchoAgentBackend, **more) -> SimpleNamespace:
    """The engine handles the conformance suite needs, for an EchoAgentBackend."""

    def hold(prompt):
        return backend.hold(prompt).set

    def max_in_flight(agent_id):
        return backend._agents[agent_id].max_in_flight

    return SimpleNamespace(
        backend=backend,
        hold=hold,
        running=lambda agent_id, prompt: (agent_id, prompt) in backend.started,
        max_in_flight=max_in_flight,
        answer=lambda agent_id, prompt: f"{agent_id} re: {prompt}",
        history=backend.history,
        unsupported_spec=lambda agent_id: AgentSpec(
            agent_id, mcp_servers=[MCPServer(url="http://localhost:1/mcp", alias="sim")]
        ),
        **more,
    )


@pytest.fixture
async def echo_engine():
    backend = EchoAgentBackend()
    yield handles(backend, suspend=backend.suspend)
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
        yield handles(backend, unsupported=frozenset({"suspend"}))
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
