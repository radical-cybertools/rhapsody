"""The agent contract on EchoAgentBackend: a non-Dragon engine passes the same suite as Dragon's."""

from types import SimpleNamespace

import pytest

from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import MCPServer
from rhapsody.testing.agents import AgentBackendConformance
from rhapsody.testing.echo_agent import EchoAgentBackend


@pytest.fixture
async def echo_engine():
    backend = EchoAgentBackend()

    def hold(prompt):
        return backend.hold(prompt).set

    def max_in_flight(agent_id):
        return backend._agents[agent_id].max_in_flight

    yield SimpleNamespace(
        backend=backend,
        hold=hold,
        running=lambda agent_id, prompt: (agent_id, prompt) in backend.started,
        max_in_flight=max_in_flight,
        answer=lambda agent_id, prompt: f"{agent_id} re: {prompt}",
        history=backend.history,
        suspend=backend.suspend,
        unsupported_spec=lambda agent_id: AgentSpec(
            agent_id, mcp_servers=[MCPServer(url="http://localhost:1/mcp", alias="sim")]
        ),
    )
    await backend.shutdown()


class TestEchoAgentBackendConformance(AgentBackendConformance):
    @pytest.fixture
    def engine(self, echo_engine):
        return echo_engine
