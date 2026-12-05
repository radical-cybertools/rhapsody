"""The agent contract on EchoAgentBackend: a non-Dragon engine passes the same suite as Dragon's."""

import pytest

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
