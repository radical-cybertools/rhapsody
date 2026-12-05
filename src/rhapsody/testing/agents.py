"""One test suite every agent backend passes: the contract of ``rhapsody.backends.agents.contract``.

An engine's test module subclasses :class:`AgentBackendConformance` and gives it an ``engine``
fixture: an :class:`AgentEngine` holding a running backend named ``"agents"`` and the few handles of
its engine that the checks need. The turns go through a real ``Session``. In an engine's own
package::

    import pytest_asyncio

    from rhapsody.testing.agents import AgentBackendConformance


    class TestMyAgentBackend(AgentBackendConformance):
        @pytest_asyncio.fixture
        async def engine(self):
            backend = MyAgentBackend(name="agents")
            yield MyEngine(backend)  # an AgentEngine
            await backend.shutdown()

:class:`rhapsody.testing.echo_agent.EchoEngine` is a complete ``AgentEngine``, for
:class:`rhapsody.testing.echo_agent.EchoAgentBackend`, a small engine with no Dragon. RHAPSODY
runs the suite against it and against the Dragon backend on a fake Batch. Each check carries its
``asyncio`` mark, so the suite runs in pytest-asyncio's auto and strict modes. It needs pytest and
pytest-asyncio: ``pip install 'rhapsody-py[testing]'``.
"""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from typing import Callable
from typing import Protocol

try:
    import pytest
    import pytest_asyncio  # noqa: F401  # runs the async checks; fail here, not by skipping them
except ImportError as exc:  # pragma: no cover - depends on the environment
    raise ImportError(
        "rhapsody.testing.agents needs pytest and pytest-asyncio: "
        "pip install 'rhapsody-py[testing]'"
    ) from exc

from rhapsody.api import AITask
from rhapsody.api import Session
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import TurnResult
from rhapsody.backends.agents.contract import USAGE_KEYS
from rhapsody.backends.agents.contract import AgentBackend
from rhapsody.backends.agents.contract import AgentState

__all__ = ["AgentBackendConformance", "AgentEngine"]

TURN_TIMEOUT = 30.0
WAIT_TIMEOUT = 10.0


class AgentEngine(Protocol):
    """What the suite needs from one engine besides the backend."""

    backend: AgentBackend  # running, named "agents"

    def hold(self, prompt: str) -> Callable[[], None]:
        """Make the turn with ``prompt`` wait once it is running; return what releases it."""

    def running(self, agent_id: str, prompt: str) -> bool:
        """True once the agent's turn with ``prompt`` is running in the engine."""

    def max_in_flight(self, agent_id: str) -> int:
        """The most turns of the agent the engine has run at once."""

    def answer(self, agent_id: str, prompt: str) -> str:
        """The answer the engine gives to ``prompt``."""

    def unsupported_spec(self, agent_id: str) -> AgentSpec:
        """A spec with a non-default field this engine cannot honour (D5)."""


async def wait_until(condition, timeout: float = WAIT_TIMEOUT) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.01)


def turn(uid: str, agent_id: str, prompt: str | None = None) -> AITask:
    return AITask(prompt=prompt or uid, uid=uid, backend="agents", agent_id=agent_id)


async def settle(futures: list, timeout: float = TURN_TIMEOUT) -> None:
    """Wait for every turn; failures stay on the tasks (``state``, ``exception``)."""
    await asyncio.wait_for(asyncio.gather(*futures, return_exceptions=True), timeout)


class AgentBackendConformance:
    """The contract's checks; subclass it and provide the ``engine`` fixture.

    A slower engine raises ``turn_timeout`` (how long a check waits for its turns to end) and
    ``wait_timeout`` (how long it waits for a turn to start or an agent to change state) in its
    subclass.
    """

    turn_timeout: float = TURN_TIMEOUT
    wait_timeout: float = WAIT_TIMEOUT

    @pytest.fixture
    def session(self, engine, tmp_path):
        # Not closed here: the engine fixture shuts its backend down.
        return Session([engine.backend], work_dir=str(tmp_path))

    # ----------------------------------------------------------------------- start (D4)

    @pytest.mark.asyncio
    async def test_start_returns_no_failures_and_agents_are_alive(self, engine):
        backend = engine.backend

        failures = await backend.start_agents([AgentSpec("a0"), AgentSpec("a1")])

        assert failures == {}
        assert backend.agents == {"a0": AgentState.ALIVE, "a1": AgentState.ALIVE}
        assert backend.agent_state("a0") is AgentState.ALIVE
        assert backend.agent_state("nobody") is None

    @pytest.mark.asyncio
    async def test_start_reports_the_id_of_a_live_agent(self, engine):
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0")])

        failures = await backend.start_agents([AgentSpec("a0"), AgentSpec("a1")])

        assert set(failures) == {"a0"}
        assert isinstance(failures["a0"], ValueError)
        assert "duplicate agent_id" in str(failures["a0"])
        assert backend.agents == {"a0": AgentState.ALIVE, "a1": AgentState.ALIVE}

    @pytest.mark.asyncio
    async def test_start_raises_on_one_id_twice_in_one_call(self, engine):
        with pytest.raises(ValueError, match="duplicate agent_id"):
            await engine.backend.start_agents([AgentSpec("a0"), AgentSpec("a0")])

        assert engine.backend.agents == {}

    @pytest.mark.asyncio
    async def test_start_raises_on_a_spec_that_is_not_an_agent_spec(self, engine):
        with pytest.raises(TypeError, match="AgentSpec"):
            await engine.backend.start_agents([AgentSpec("a0"), SimpleNamespace(agent_id="a1")])

        assert engine.backend.agents == {}

    @pytest.mark.asyncio
    async def test_start_reports_a_field_the_engine_cannot_honour(self, engine):
        backend = engine.backend

        failures = await backend.start_agents([AgentSpec("ok"), engine.unsupported_spec("odd")])

        assert set(failures) == {"odd"}
        assert isinstance(failures["odd"], NotImplementedError)
        assert backend.agent_state("ok") is AgentState.ALIVE
        assert backend.agent_state("odd") in (None, AgentState.DEAD)

    # ----------------------------------------------------------------------- turns (D2)

    @pytest.mark.asyncio
    async def test_turns_run_in_submit_order_one_in_flight_per_agent(self, engine, session):
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0"), AgentSpec("a1")])
        release = engine.hold("a0-m0")
        turns = {(a, k): turn(f"{a}.t{k}", a, f"{a}-m{k}") for a in ("a0", "a1") for k in range(5)}

        futures = await session.submit_tasks(list(turns.values()))
        await wait_until(lambda: engine.running("a0", "a0-m0"), self.wait_timeout)
        await asyncio.sleep(0.1)
        held = engine.max_in_flight("a0")
        release()
        await settle(futures, self.turn_timeout)

        assert held == 1
        assert {task["state"] for task in turns.values()} == {"DONE"}
        for a in ("a0", "a1"):
            results = [turns[(a, k)]["return_value"] for k in range(5)]
            assert [r.turn for r in results] == list(range(5))
            assert [r.answer for r in results] == [engine.answer(a, f"{a}-m{k}") for k in range(5)]
            assert engine.max_in_flight(a) == 1

    @pytest.mark.asyncio
    async def test_engine_run_turn_returns_a_rhapsody_turn_result(self, engine, session):
        await engine.backend.start_agents([AgentSpec("a0")])
        task = turn("t0", "a0", "hello")

        await settle(await session.submit_tasks([task]), self.turn_timeout)

        result = task["return_value"]
        assert task["state"] == "DONE"
        assert type(result) is TurnResult
        assert (result.agent_id, result.turn, result.ok, result.session_ended) == (
            "a0",
            0,
            True,
            False,
        )
        assert task["response"] == result.answer == engine.answer("a0", "hello")
        assert tuple(task["usage"]) == USAGE_KEYS
        assert result.usage == task["usage"]

    @pytest.mark.asyncio
    async def test_turn_of_an_unknown_agent_fails_without_a_return_value(self, engine, session):
        task = turn("t0", "nobody")

        await settle(await session.submit_tasks([task]), self.turn_timeout)

        assert task["state"] == "FAILED"
        assert task["exception"] is not None
        assert "nobody" in str(task["exception"])
        assert task.get("return_value") is None

    @pytest.mark.asyncio
    async def test_turn_without_agent_id_fails(self, engine, session):
        task = AITask(prompt="hi", uid="p0", backend="agents")

        await settle(await session.submit_tasks([task]), self.turn_timeout)

        assert task["state"] == "FAILED"
        assert "agent_id" in str(task["exception"])

    # ----------------------------------------------------------------------- stop (D4, D6)

    @pytest.mark.asyncio
    async def test_stop_fails_queued_turns_and_lets_the_running_one_finish(self, engine, session):
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0"), AgentSpec("a1")])
        release = engine.hold("slow")
        running = turn("t0", "a0", "slow")
        queued = [turn(f"t{k}", "a0") for k in (1, 2)]
        futures = await session.submit_tasks([running, *queued])
        await wait_until(lambda: engine.running("a0", "slow"), self.wait_timeout)

        stopping = asyncio.ensure_future(backend.stop_agents(["a0"], timeout=10.0))
        await wait_until(
            lambda: backend.agent_state("a0") is AgentState.STOPPING, self.wait_timeout
        )
        release()
        failures = await asyncio.wait_for(stopping, self.turn_timeout)
        await settle(futures, self.turn_timeout)

        assert failures == {}
        assert running["state"] == "DONE"
        for task in queued:
            assert task["state"] == "FAILED"
            assert "agent stopped" in str(task["exception"])
            assert task.get("return_value") is None
        assert backend.agents == {"a0": AgentState.STOPPED, "a1": AgentState.ALIVE}

    @pytest.mark.asyncio
    async def test_turn_of_a_stopped_agent_fails(self, engine, session):
        await engine.backend.start_agents([AgentSpec("a0")])
        await engine.backend.stop_agents(["a0"])
        task = turn("t0", "a0")

        await settle(await session.submit_tasks([task]), self.turn_timeout)

        assert task["state"] == "FAILED"
        assert "stopped" in str(task["exception"])

    @pytest.mark.asyncio
    async def test_stop_of_an_unknown_id_raises(self, engine):
        with pytest.raises(ValueError, match="nobody"):
            await engine.backend.stop_agents(["nobody"])

    @pytest.mark.asyncio
    async def test_a_stopped_id_starts_again_from_turn_zero(self, engine, session):
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0")])
        first = turn("t0", "a0")
        await settle(await session.submit_tasks([first]), self.turn_timeout)
        await backend.stop_agents(["a0"])

        assert await backend.start_agents([AgentSpec("a0")]) == {}
        again = turn("t1", "a0")
        await settle(await session.submit_tasks([again]), self.turn_timeout)

        assert again["state"] == "DONE"
        assert again["return_value"].turn == 0  # D4: turn counts restart with the agent

    @pytest.mark.asyncio
    async def test_cancel_of_one_turn_is_refused_or_ends_it(self, engine, session):
        """D6: ``cancel_task`` returns False (the turn goes on) or True (the turn ends)."""
        await engine.backend.start_agents([AgentSpec("a0")])
        release = engine.hold("slow")
        task = turn("t0", "a0", "slow")
        futures = await session.submit_tasks([task])
        await wait_until(lambda: engine.running("a0", "slow"), self.wait_timeout)

        cancelled = await engine.backend.cancel_task("t0")
        release()
        await settle(futures, self.turn_timeout)

        assert cancelled in (True, False)
        assert task["state"] == ("CANCELED" if cancelled else "DONE")
