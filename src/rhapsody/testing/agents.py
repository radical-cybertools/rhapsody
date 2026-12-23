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

Some parts of the contract are optional: an engine names those it does not implement in
``AgentEngine.unsupported``, and the suite skips their checks. Checks that compare conversations
need ``AgentEngine.history``, and skip without it.

:class:`rhapsody.testing.echo_agent.EchoEngine` is a complete ``AgentEngine``, for
:class:`rhapsody.testing.echo_agent.EchoAgentBackend`, a small engine with no Dragon. RHAPSODY
runs the suite against it and against the Dragon backend on a fake Batch. Each check carries its
``asyncio`` mark, so the suite runs in pytest-asyncio's auto and strict modes. It needs pytest and
pytest-asyncio: ``pip install 'rhapsody-py[testing]'``.
"""

from __future__ import annotations

import asyncio
import copy
import json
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
from rhapsody.backends.agents.config import ToolCall
from rhapsody.backends.agents.config import TurnResult
from rhapsody.backends.agents.contract import USAGE_KEYS
from rhapsody.backends.agents.contract import AgentBackend
from rhapsody.backends.agents.contract import AgentState

__all__ = ["AgentBackendConformance", "AgentEngine"]

TURN_TIMEOUT = 30.0
WAIT_TIMEOUT = 10.0

# A conversation another engine recorded: its tool-call ids are not this engine's, and its first
# assistant message has tool calls and no content.
FOREIGN_HISTORY = [
    {"role": "user", "content": "Did run 12 converge?"},
    {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "toolu_01XyZ9",
                "type": "function",
                "function": {"name": "lookup", "arguments": '{"run": 12}'},
            }
        ],
    },
    {"role": "tool", "tool_call_id": "toolu_01XyZ9", "name": "lookup", "content": '{"ok": true}'},
    {"role": "assistant", "content": "Run 12 converged."},
]

# The end of a conversation whose last turn stopped on a tool call: the call has no result yet,
# and the assistant's message has no "content" key at all.
PENDING_TOOL_CALLS = [
    {"role": "user", "content": "Now run 13."},
    {
        "role": "assistant",
        "tool_calls": [
            {
                "id": "call-7f3a",
                "type": "function",
                "function": {"name": "simulate", "arguments": '{"run": 13}'},
            }
        ],
    },
]


class AgentEngine(Protocol):
    """What the suite needs from one engine besides the backend.

    ``unsupported``, ``history`` and ``suspend`` are optional: an engine without ``unsupported``
    implements every optional part, and the checks that need ``history`` or ``suspend`` skip
    without them.
    """

    backend: AgentBackend  # running, named "agents"

    #: The optional parts of the contract the engine does not implement; the suite skips their
    #: checks. ``"initial_messages"``: it refuses a starting history (D5). ``"suspend"``: it never
    #: ends a turn suspended on tool calls (D3). ``"usage"``: it reports no token counts, so a
    #: turn's ``usage`` is None.
    unsupported: frozenset[str]

    def history(self, agent_id: str) -> list[dict]:
        """The conversation the engine holds for the agent: chat messages, no system prompt."""

    def suspend(self, prompt: str) -> None:
        """Make the turn with ``prompt`` stop on two tool calls or more for the owner to run
        (D3)."""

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


def results_turn(uid: str, agent_id: str, results: list[dict]) -> AITask:
    """A turn that hands back tool results instead of a prompt (D3)."""
    return AITask(prompt=None, uid=uid, backend="agents", agent_id=agent_id, tool_results=results)


def results_for(calls: list[ToolCall]) -> list[dict]:
    """One tool message per call, as an owner that ran them sends them back."""
    return [
        {"role": "tool", "tool_call_id": c.id, "name": c.name, "content": f"ran {c.id}"}
        for c in calls
    ]


def unanswered_calls(messages: list[dict]) -> list[tuple[str, str, dict]]:
    """Each call of the last assistant message that no later tool message answers.

    Returns ``(id, name, arguments)`` per call. Only tool messages may follow that message.
    """
    made = [k for k, message in enumerate(messages) if message.get("role") == "assistant"]
    assert made, "no assistant message made the calls"
    ran = messages[made[-1] + 1 :]
    assert all(message.get("role") == "tool" for message in ran), "only tool results follow"
    answered = {message.get("tool_call_id") for message in ran}
    return [
        (call["id"], call["function"]["name"], _parsed(call["function"].get("arguments")))
        for call in messages[made[-1]].get("tool_calls") or ()
        if call["id"] not in answered
    ]


def _parsed(arguments) -> dict:
    """A call's arguments as a chat message holds them: a JSON string, or already a dict.

    Only ``None`` and ``""`` mean no arguments; any other value is returned as it is read, so a
    check that compares it sees what the engine wrote.
    """
    if arguments is None or arguments == "":
        return {}
    return json.loads(arguments) if isinstance(arguments, str) else arguments


async def settle(futures: list, timeout: float = TURN_TIMEOUT) -> None:
    """Wait for every turn; failures stay on the tasks (``state``, ``exception``)."""
    await asyncio.wait_for(asyncio.gather(*futures, return_exceptions=True), timeout)


def implements(engine, part: str) -> bool:
    """False if the engine names ``part`` in its ``unsupported`` set."""
    return part not in getattr(engine, "unsupported", frozenset())


def skip_unless_implemented(engine, part: str) -> None:
    if not implements(engine, part):
        pytest.skip(f"the engine does not implement {part}")


def can_suspend(engine) -> bool:
    """True if the engine suspends turns and its fixture gives ``suspend(prompt)``."""
    return implements(engine, "suspend") and hasattr(engine, "suspend")


def skip_unless_it_can_suspend(engine) -> None:
    """Skip a check that makes a turn suspend, as the checks that need ``history`` skip."""
    skip_unless_implemented(engine, "suspend")
    if not hasattr(engine, "suspend"):
        pytest.skip("the engine gives no suspend(prompt)")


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
        if implements(engine, "usage"):
            assert sorted(task["usage"]) == sorted(USAGE_KEYS)  # these keys, in any order
        else:
            assert task["usage"] is None
        assert result.usage == task["usage"]
        # new_messages start after the prompt: an owner keeps the prompt itself.
        prompt = {"role": "user", "content": "hello"}
        assert prompt not in [{k: m.get(k) for k in prompt} for m in result.new_messages]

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

    # ----------------------------------------------------------------------- starting history

    @pytest.mark.asyncio
    async def test_an_engine_without_initial_messages_refuses_them(self, engine):
        """D5: an engine that does not implement ``initial_messages`` refuses them at start."""
        if implements(engine, "initial_messages"):
            pytest.skip("the engine takes a starting history")
        spec = AgentSpec("a0", initial_messages=copy.deepcopy(FOREIGN_HISTORY))

        failures = await engine.backend.start_agents([spec])

        assert set(failures) == {"a0"}
        assert isinstance(failures["a0"], NotImplementedError)

    @pytest.mark.asyncio
    async def test_start_from_another_engines_history(self, engine, session):
        """A history with another engine's tool-call ids starts; turns count again from 0 (D4)."""
        skip_unless_implemented(engine, "initial_messages")
        backend = engine.backend
        spec = AgentSpec("a0", initial_messages=copy.deepcopy(FOREIGN_HISTORY))

        assert await backend.start_agents([spec]) == {}
        assert backend.agent_state("a0") is AgentState.ALIVE
        task = turn("t0", "a0", "And run 13?")
        await settle(await session.submit_tasks([task]), self.turn_timeout)

        assert task["state"] == "DONE"
        assert task["return_value"].turn == 0

    @pytest.mark.asyncio
    async def test_start_from_a_history_that_ends_with_tool_calls_pending(self, engine):
        """A conversation saved while a turn waited for tool results starts on an engine that
        suspends turns. An engine that never does refuses it (D3, D5): no turn could hand the
        results back.

        How the next turn hands back the results is checked with the suspended turns.
        """
        skip_unless_implemented(engine, "initial_messages")
        backend = engine.backend
        history = copy.deepcopy([*FOREIGN_HISTORY, *PENDING_TOOL_CALLS])

        failures = await backend.start_agents([AgentSpec("a0", initial_messages=history)])

        if implements(engine, "suspend"):
            assert failures == {}
            assert backend.agent_state("a0") is AgentState.ALIVE
        else:
            assert set(failures) == {"a0"}
            assert isinstance(failures["a0"], NotImplementedError)
            assert backend.agent_state("a0") in (None, AgentState.DEAD)

    @pytest.mark.parametrize("pending", [False, True], ids=["answered", "tool-calls-pending"])
    @pytest.mark.asyncio
    async def test_a_starting_history_is_kept_as_given(self, engine, pending):
        """Tool-call ids from another engine, and calls with no results yet, stay as they are."""
        skip_unless_implemented(engine, "initial_messages")
        if pending:
            skip_unless_implemented(engine, "suspend")
        if not hasattr(engine, "history"):
            pytest.skip("the engine gives no history(agent_id)")
        given = [*FOREIGN_HISTORY, *PENDING_TOOL_CALLS] if pending else FOREIGN_HISTORY
        spec = AgentSpec("a0", initial_messages=copy.deepcopy(given))

        assert await engine.backend.start_agents([spec]) == {}

        assert engine.history("a0") == given

    @pytest.mark.asyncio
    async def test_inputs_and_new_messages_rebuild_the_conversation(self, engine, session):
        """The round trip an owner relies on: each turn's input (its prompt as a user message, or
        the tool results it handed back), then its ``new_messages``, started as
        ``initial_messages``, give a new agent the conversation of the first."""
        skip_unless_implemented(engine, "initial_messages")
        if not hasattr(engine, "history"):
            pytest.skip("the engine gives no history(agent_id)")
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0")])
        prompts = ["first", "second", "third"]
        tasks = [turn(f"t{k}", "a0", prompt) for k, prompt in enumerate(prompts)]
        await settle(await session.submit_tasks(tasks), self.turn_timeout)
        saved = []
        for prompt, task in zip(prompts, tasks):
            assert task["state"] == "DONE"
            saved += [{"role": "user", "content": prompt}, *task["return_value"].new_messages]
        if can_suspend(engine):
            engine.suspend("needs a tool")
            asked = turn("t3", "a0", "needs a tool")
            await settle(await session.submit_tasks([asked]), self.turn_timeout)
            results = results_for(asked["return_value"].pending_tool_calls)
            resumed = results_turn("t4", "a0", results)
            await settle(await session.submit_tasks([resumed]), self.turn_timeout)
            assert resumed["state"] == "DONE"
            saved += [{"role": "user", "content": "needs a tool"}]
            saved += [*asked["return_value"].new_messages, *results]
            saved += resumed["return_value"].new_messages

        assert await backend.start_agents([AgentSpec("a1", initial_messages=saved)]) == {}

        assert engine.history("a0") == saved
        assert engine.history("a1") == saved

    # ----------------------------------------------------------------------- suspended turns (D3)

    @pytest.mark.asyncio
    async def test_a_turn_suspends_and_the_next_hands_back_the_results(self, engine, session):
        skip_unless_it_can_suspend(engine)
        await engine.backend.start_agents([AgentSpec("a0")])
        engine.suspend("needs a tool")
        first = turn("t0", "a0", "needs a tool")
        await settle(await session.submit_tasks([first]), self.turn_timeout)

        result = first["return_value"]
        assert first["state"] == "DONE"
        assert first["response"] is None
        if implements(engine, "usage"):
            assert sorted(first["usage"]) == sorted(USAGE_KEYS)  # these keys, in any order
        else:
            assert first["usage"] is None
        assert (result.suspended, result.ok, result.session_ended) == (True, True, False)
        assert (result.answer, result.error) == (None, None)
        calls = result.pending_tool_calls
        assert len(calls) >= 2, "suspend(prompt) must stop a turn on two tool calls or more"
        assert all(type(call) is ToolCall for call in calls)
        assert len({call.id for call in calls}) == len(calls)
        # new_messages end with the assistant's message that made the calls, then the results of
        # those the engine ran: the pending calls are that message's calls with no result.
        # In any order: D3 does not order them.
        pending = sorted((call.id, call.name, call.arguments) for call in calls)
        assert sorted(unanswered_calls(result.new_messages)) == pending

        second = results_turn("t1", "a0", results_for(calls))
        after = turn("t2", "a0", "and then?")
        await settle(await session.submit_tasks([second, after]), self.turn_timeout)

        resumed = second["return_value"]
        assert second["state"] == "DONE"
        assert (resumed.turn, resumed.suspended, resumed.ok) == (1, False, True)
        assert isinstance(resumed.answer, str)
        assert second["response"] == resumed.answer
        # new_messages start after the results handed back: the owner keeps those itself.
        handed_back = {call.id for call in calls}
        assert not [m for m in resumed.new_messages if m.get("tool_call_id") in handed_back]
        assert after["state"] == "DONE"  # the agent no longer waits
        assert after["return_value"].turn == 2

    @pytest.mark.asyncio
    async def test_a_waiting_agent_fails_turns_that_do_not_hand_back_each_result(
        self, engine, session
    ):
        """A prompt, a missing result, an unknown id or an extra result fails; the agent keeps
        waiting."""
        skip_unless_it_can_suspend(engine)
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0")])
        engine.suspend("needs a tool")
        first = turn("t0", "a0", "needs a tool")
        await settle(await session.submit_tasks([first]), self.turn_timeout)
        calls = first["return_value"].pending_tool_calls
        results = results_for(calls)
        extra = {"role": "tool", "tool_call_id": "not-a-pending-call", "content": "x"}
        wrong = [
            turn("t1", "a0", "a new question"),
            results_turn("t2", "a0", results[:-1]),
            results_turn("t3", "a0", [extra, *results[1:]]),
            results_turn("t4", "a0", [*results, extra]),
        ]
        right = results_turn("t5", "a0", results)

        await settle(await session.submit_tasks([*wrong, right]), self.turn_timeout)

        for task in wrong:
            assert task["state"] == "FAILED"
            assert task.get("return_value") is None
        assert right["state"] == "DONE"
        assert right["return_value"].turn == 1
        assert backend.agent_state("a0") is AgentState.ALIVE

    @pytest.mark.asyncio
    async def test_tool_results_for_an_agent_that_waits_for_none_fail(self, engine, session):
        """Every engine: an engine that never suspends has no agent waiting for results."""
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0")])
        results = [{"role": "tool", "tool_call_id": "call-1", "content": "x"}]
        stray = results_turn("t0", "a0", results)
        after = turn("t1", "a0", "hello")

        await settle(await session.submit_tasks([stray, after]), self.turn_timeout)

        assert stray["state"] == "FAILED"
        assert stray.get("return_value") is None
        assert after["state"] == "DONE"
        assert after["return_value"].turn == 0
        assert backend.agent_state("a0") is AgentState.ALIVE

    @pytest.mark.asyncio
    async def test_an_agent_started_from_tool_calls_pending_waits_for_their_results(
        self, engine, session
    ):
        skip_unless_implemented(engine, "initial_messages")
        skip_unless_implemented(engine, "suspend")
        history = copy.deepcopy([*FOREIGN_HISTORY, *PENDING_TOOL_CALLS])
        await engine.backend.start_agents([AgentSpec("a0", initial_messages=history)])
        pending = history[-1]["tool_calls"][0]
        prompt = turn("t0", "a0", "a new question")
        results = [{"role": "tool", "tool_call_id": pending["id"], "content": "converged"}]
        resumed = results_turn("t1", "a0", results)

        await settle(await session.submit_tasks([prompt, resumed]), self.turn_timeout)

        assert prompt["state"] == "FAILED"
        assert resumed["state"] == "DONE"
        assert (resumed["return_value"].turn, resumed["return_value"].suspended) == (0, False)

    @pytest.mark.asyncio
    async def test_an_agent_started_from_partly_answered_tool_calls_waits_for_the_rest(
        self, engine, session
    ):
        skip_unless_implemented(engine, "initial_messages")
        skip_unless_implemented(engine, "suspend")
        made = {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": f"call-{name}",
                    "type": "function",
                    "function": {"name": name, "arguments": '{"run": 13}'},
                }
                for name in ("lookup", "simulate")
            ],
        }
        history = [
            {"role": "user", "content": "Look run 13 up, and simulate it."},
            made,
            {"role": "tool", "tool_call_id": "call-lookup", "content": "not found"},
        ]
        await engine.backend.start_agents([AgentSpec("a0", initial_messages=history)])
        simulated = {"role": "tool", "tool_call_id": "call-simulate", "content": "converged"}
        both = results_turn("t0", "a0", [dict(history[-1]), simulated])
        rest = results_turn("t1", "a0", [simulated])

        await settle(await session.submit_tasks([both, rest]), self.turn_timeout)

        assert both["state"] == "FAILED"
        assert rest["state"] == "DONE"
        assert (rest["return_value"].turn, rest["return_value"].suspended) == (0, False)

    @pytest.mark.asyncio
    async def test_a_waiting_agent_stops_and_restarts_waiting_for_the_same_calls(
        self, engine, session
    ):
        """D3, D6: a waiting agent has no turn in flight, so it stops at once.

        Started again from its saved conversation, it waits for the same calls. A call it makes
        later has a new id, so the first results, sent again, fail.
        """
        skip_unless_implemented(engine, "initial_messages")
        skip_unless_it_can_suspend(engine)
        backend = engine.backend
        await backend.start_agents([AgentSpec("a0")])
        engine.suspend("needs a tool")
        hello, asked = turn("t0", "a0", "hello"), turn("t1", "a0", "needs a tool")
        await settle(await session.submit_tasks([hello, asked]), self.turn_timeout)
        calls = asked["return_value"].pending_tool_calls
        saved = []
        for task in (hello, asked):
            saved += [{"role": "user", "content": task["prompt"]}]
            saved += task["return_value"].new_messages

        assert await asyncio.wait_for(backend.stop_agents(["a0"]), 5.0) == {}
        assert backend.agent_state("a0") is AgentState.STOPPED
        assert await backend.start_agents([AgentSpec("a0", initial_messages=saved)]) == {}
        first = results_for(calls)
        resumed = results_turn("t2", "a0", first)
        engine.suspend("needs another")
        again = turn("t3", "a0", "needs another")
        await settle(await session.submit_tasks([resumed, again]), self.turn_timeout)
        stale = results_turn("t4", "a0", first)  # the first results, sent again with a new uid
        await settle(await session.submit_tasks([stale]), self.turn_timeout)

        assert resumed["state"] == "DONE"
        assert resumed["return_value"].turn == 0  # D4: turns count again from 0
        assert again["state"] == "DONE"
        new_ids = {call.id for call in again["return_value"].pending_tool_calls}
        assert new_ids
        assert not new_ids & {call.id for call in calls}
        assert stale["state"] == "FAILED"
        assert backend.agent_state("a0") is AgentState.ALIVE
