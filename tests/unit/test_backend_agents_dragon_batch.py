"""DragonBatchAgentBackend on a fake Batch: no Dragon runtime, real monitor, real session driver.

Dragon is replaced at its boundaries only (``fake_batch_agents``): the Batch handle and its
generator sessions, and the ``dragon.ai.agent.batch`` pieces the backend calls through
``_dragon_types()``: ``agent_session`` (the session body), ``stop_agents`` (a copy of Dragon's), and
Dragon's ``AgentSpec`` and ``MCPServerConfig`` that the backend builds from RHAPSODY's spec. The
backend and the ``BatchMonitor`` run for real.
"""

import asyncio
import dataclasses
import functools
import logging
import os
import pickle
import subprocess
import sys
import threading
import time
from types import MappingProxyType
from types import SimpleNamespace

import pytest
from fake_batch_agents import FakeAgentRuntime
from fake_batch_agents import FakeBatch
from fake_batch_agents import FakeDragonSpec
from fake_batch_agents import FakeDragonSpecWithTemplate
from fake_batch_agents import FakeExecutionBackend
from fake_batch_agents import FakeInferenceBackend
from fake_batch_agents import FakeMCPServerConfig
from fake_batch_agents import FakeRuntimeOptions
from fake_batch_agents import FakeTaskCancelledError
from fake_batch_agents import TurnHooks
from fake_batch_agents import fake_agent_session
from fake_batch_agents import fake_stop_agents

from rhapsody.api import AITask
from rhapsody.api import Session
from rhapsody.api.errors import BackendError
from rhapsody.api.errors import TaskExecutionError
from rhapsody.backends.agents import contract
from rhapsody.backends.agents import dragon_batch as dragon_module
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import MCPServer
from rhapsody.backends.agents.config import TurnResult
from rhapsody.backends.agents.contract import AgentState
from rhapsody.backends.agents.dragon import DragonAgentOptions
from rhapsody.backends.agents.dragon_batch import DragonBatchAgentBackend
from rhapsody.backends.execution import _batch_monitor as monitor_module
from rhapsody.testing.agents import AgentBackendConformance

TERMINAL = {"DONE", "FAILED", "CANCELED"}


class Callbacks:
    """The backend's task callback: every state change, in order."""

    def __init__(self):
        self.calls: list[tuple[str, str]] = []
        self.tasks: dict[str, dict] = {}

    def __call__(self, task, state):
        self.calls.append((task["uid"], state))
        self.tasks[task["uid"]] = task

    def terminal(self) -> dict[str, str]:
        return {uid: state for uid, state in self.calls if state in TERMINAL}

    def terminal_count(self) -> int:
        return sum(state in TERMINAL for _, state in self.calls)

    def state(self, uid):
        states = [s for u, s in self.calls if u == uid]
        return states[-1] if states else None


async def wait_until(condition, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.01)


def turn(uid, agent_id, prompt=None):
    return AITask(prompt=prompt or uid, uid=uid, backend="agents", agent_id=agent_id)


def fake_dragon(hooks, agent_spec) -> SimpleNamespace:
    """The ``_dragon_types()`` namespace: Dragon's agent pieces, with the fake session body."""
    return SimpleNamespace(
        AgentSpec=agent_spec,
        MCPServerConfig=FakeMCPServerConfig,
        agent_session=fake_agent_session(hooks),
        stop_agents=fake_stop_agents,
    )


@pytest.fixture
def hooks(monkeypatch):
    FakeAgentRuntime.reset()
    hooks = TurnHooks()
    dragon_types = fake_dragon(hooks, FakeDragonSpec)
    monkeypatch.setattr(dragon_module, "_dragon_types", lambda: dragon_types)
    monkeypatch.setattr(monitor_module, "TaskCancelledError", FakeTaskCancelledError)
    yield hooks
    for gate in hooks.gates.values():
        gate.set()


@pytest.fixture
async def owner(tmp_path, hooks):
    # After ``hooks``, so that the fake Dragon is still in place when the owner shuts down.
    hpc = FakeExecutionBackend(FakeBatch(log_root=tmp_path))
    yield hpc
    await hpc.shutdown()


@pytest.fixture
def make_agents(owner, hooks):
    """Build agent backends on the owner; shut each down on teardown."""
    made = []

    async def make(**kwargs):
        kwargs.setdefault("execution_backend", owner)
        kwargs.setdefault("inference_backend", FakeInferenceBackend())
        kwargs.setdefault("start_timeout", 10.0)  # a start that is never seen fails, not hangs
        kwargs.setdefault("stop_timeout", 2.0)
        kwargs.setdefault("join_timeout", 5.0)
        backend = await DragonBatchAgentBackend(**kwargs)
        callbacks = Callbacks()
        backend.register_callback(callbacks)
        backend.callbacks = callbacks
        made.append(backend)
        return backend

    yield make
    # Teardown runs on the test's loop through the owner fixture's shutdown.


@pytest.fixture
async def agents(make_agents):
    return await make_agents()


async def start(backend, *ids, **spec_kwargs):
    specs = [AgentSpec(i, **spec_kwargs) for i in ids]
    return await backend.start_agents(specs)


def queues(mapping):
    return DragonAgentOptions(inference_queues=mapping)


def generator_of(backend, agent_id):
    """The fake session of the agent's latest start."""
    [generator] = [
        g for g in backend._batch.generators if g.options["name"] == f"agent:{agent_id}"
    ][-1:]
    return generator


# --------------------------------------------------------------------------- scale and order


async def test_100_agents_10_turns_all_complete_in_order_no_duplicates(agents):
    ids = [f"a{i}" for i in range(100)]
    assert await start(agents, *ids) == {}

    for k in range(10):
        await agents.submit_tasks([turn(f"{a}.t{k}", a, f"m{k}") for a in ids])
    await wait_until(lambda: agents.callbacks.terminal_count() >= 1000, timeout=60.0)

    terminal = agents.callbacks.terminal()
    assert agents.callbacks.terminal_count() == 1000 == len(terminal)  # no uid twice
    assert set(terminal.values()) == {"DONE"}
    for a in ids:
        results = [agents.callbacks.tasks[f"{a}.t{k}"]["return_value"] for k in range(10)]
        assert [r.turn for r in results] == list(range(10))
        assert [r.answer for r in results] == [f"{a} re: m{k}" for k in range(10)]
        assert generator_of(agents, a).max_outstanding == 1


async def test_one_turn_in_flight_per_agent(agents, hooks):
    await start(agents, "a0")
    gate = hooks.gate("first")

    await agents.submit_tasks(
        [turn(f"t{k}", "a0", "first" if k == 0 else f"m{k}") for k in range(5)]
    )
    await wait_until(lambda: ("a0", "first") in hooks.started_turns)
    await asyncio.sleep(0.1)

    assert generator_of(agents, "a0").sent_values == [None, "first"]
    gate.set()
    await wait_until(lambda: agents.callbacks.terminal_count() == 5)
    assert generator_of(agents, "a0").sent_values == [None, "first", "m1", "m2", "m3", "m4"]


# --------------------------------------------------------------------------- start


async def test_start_failure_reported_per_agent(agents, hooks):
    good = [AgentSpec(f"ok{i}") for i in range(7)]
    bad = [AgentSpec(f"bad{i}") for i in range(3)]
    hooks.fail_start.update(b.agent_id for b in bad)

    failures = await agents.start_agents(good[:4] + bad + good[4:])

    assert set(failures) == {"bad0", "bad1", "bad2"}
    assert all("cannot start" in str(e) for e in failures.values())
    assert {agents.agent_state(b.agent_id) for b in bad} == {AgentState.DEAD}
    await agents.submit_tasks([turn(f"{s.agent_id}.t", s.agent_id) for s in good + bad])
    await wait_until(lambda: agents.callbacks.terminal_count() == 10)
    terminal = agents.callbacks.terminal()
    assert {terminal[f"{s.agent_id}.t"] for s in good} == {"DONE"}
    assert {terminal[f"{b.agent_id}.t"] for b in bad} == {"FAILED"}
    for b in bad:  # refused at submit, with the start's cause
        assert "cannot start" in str(agents.callbacks.tasks[f"{b.agent_id}.t"]["exception"])


async def test_a_refused_session_fails_only_its_agent(agents):
    agents._batch.fail_generator = RuntimeError("no room")

    failures = await start(agents, "a0")

    assert isinstance(failures["a0"], RuntimeError) and "no room" in str(failures["a0"])
    assert agents.agent_state("a0") is AgentState.DEAD
    agents._batch.fail_generator = None
    assert await start(agents, "a0") == {}  # a DEAD id starts again
    assert agents.agent_state("a0") is AgentState.ALIVE


async def test_missing_host_in_inference_queues_is_start_failure(agents):
    spec = AgentSpec("a0", options=queues({"node-a": object()}))

    failures = await agents.start_agents([spec])

    assert isinstance(failures["a0"], LookupError) and "node-b" in str(failures["a0"])
    assert agents.agent_state("a0") is None
    assert agents._batch.generators == []


async def test_start_timeout_reports_and_stops_agent(make_agents, hooks):
    agents = await make_agents(start_timeout=0.2, stop_timeout=0.2)
    slow_start = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()

    started = time.monotonic()
    failures = await start(agents, "slow", "quick")

    assert time.monotonic() - started < 2.0
    assert set(failures) == {"slow"} and isinstance(failures["slow"], TimeoutError)
    assert agents.agent_state("slow") is AgentState.STOPPED
    assert agents.agent_state("quick") is AgentState.ALIVE
    slow_start.set()


async def test_a_turn_submitted_while_its_agent_starts_waits_for_the_start(make_agents, hooks):
    agents = await make_agents()
    slow_start = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()
    starting = asyncio.ensure_future(start(agents, "slow"))
    await wait_until(lambda: agents.agent_state("slow") is AgentState.STARTING)

    await agents.submit_tasks([turn("t0", "slow")])
    await asyncio.sleep(0.2)
    assert agents.callbacks.terminal() == {}
    assert generator_of(agents, "slow").sent_values == [None]  # sent only once it started
    slow_start.set()

    assert await starting == {}
    await wait_until(lambda: agents.callbacks.terminal() == {"t0": "DONE"})


async def test_pipeline_with_other_queues_is_refused_for_the_backend_s_life(make_agents):
    """Dragon keeps a pipeline's client for as long as the process runs any agent, so a pipeline
    keeps its first queues, even after its own agents stopped."""
    agents = await make_agents(inference_backend=None)
    first = {"node-a": object(), "node-b": object()}
    other = {**first, "node-b": object()}
    on = lambda name, mapping: DragonAgentOptions(inference_queues=mapping, pipeline=name)  # noqa: E731

    assert await agents.start_agents([AgentSpec("a0", options=on("p", first))]) == {}
    assert await agents.start_agents([AgentSpec("a1", options=on("p", dict(first)))]) == {}
    failures = await agents.start_agents([AgentSpec("b0", options=on("p", other))])
    assert isinstance(failures["b0"], ValueError) and "node-b" in str(failures["b0"])
    assert agents.agent_state("b0") is None
    assert await agents.start_agents([AgentSpec("b1", options=on("q", other))]) == {}

    assert await agents.stop_agents(["a0", "a1"]) == {}
    failures = await agents.start_agents([AgentSpec("b0", options=on("p", other))])
    assert isinstance(failures["b0"], ValueError)
    assert await agents.start_agents([AgentSpec("b0", options=on("p", first))]) == {}


async def test_a_refused_session_does_not_set_its_pipeline_s_queues(make_agents):
    agents = await make_agents(inference_backend=None)
    first = {"node-a": object(), "node-b": object()}
    other = {"node-a": object(), "node-b": object()}
    on = lambda mapping: DragonAgentOptions(inference_queues=mapping, pipeline="p")  # noqa: E731
    agents._batch.fail_generator = RuntimeError("refused")

    failures = await agents.start_agents([AgentSpec("a0", options=on(first))])

    assert "refused" in str(failures["a0"])
    agents._batch.fail_generator = None
    assert await agents.start_agents([AgentSpec("b0", options=on(other))]) == {}


async def test_backend_refuses_an_execution_backend_that_runs_dragon_agent_backend(owner):
    other = dragon_module.DragonAgentBackend.__new__(dragon_module.DragonAgentBackend)
    other._name = "agents-178"  # only its type and name matter here
    owner._dependents.append(other)

    try:
        with pytest.raises(BackendError, match="already runs DragonAgentBackend 'agents-178'"):
            await DragonBatchAgentBackend(
                execution_backend=owner, inference_backend=FakeInferenceBackend()
            )
        assert owner._dependents == [other]  # nothing cloned, nothing registered
    finally:
        owner._dependents.remove(other)


async def test_stop_during_start_resolves_the_start(make_agents):
    agents = await make_agents(start_timeout=None)
    gate = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()
    starting = asyncio.ensure_future(start(agents, "slow"))
    await wait_until(lambda: agents.agent_state("slow") is AgentState.STARTING)

    errors = await agents.stop_agents(["slow"], timeout=0.1)

    failures = await asyncio.wait_for(starting, 5)
    assert isinstance(failures["slow"], RuntimeError) and "stopped before" in str(failures["slow"])
    assert agents.agent_state("slow") is AgentState.STOPPED
    assert set(errors) == {"slow"}  # the priming still runs: Dragon cannot close it yet
    gate.set()


async def test_a_session_a_stop_could_not_close_is_closed_at_shutdown(make_agents):
    agents = await make_agents(start_timeout=None)
    gate = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()
    starting = asyncio.ensure_future(start(agents, "slow"))
    await wait_until(lambda: agents.agent_state("slow") is AgentState.STARTING)
    assert isinstance((await agents.stop_agents(["slow"], timeout=0.1))["slow"], TimeoutError)
    await asyncio.wait_for(starting, 5)
    session = generator_of(agents, "slow")
    assert not session.closed

    gate.set()
    await agents.shutdown()

    assert session.closed


async def test_priming_that_fails_while_stopping_leaves_the_agent_dead(make_agents, hooks):
    agents = await make_agents(start_timeout=None)
    gate = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()
    hooks.fail_start.add("slow")
    starting = asyncio.ensure_future(start(agents, "slow"))
    await wait_until(lambda: agents.agent_state("slow") is AgentState.STARTING)

    stopping = asyncio.ensure_future(agents.stop_agents(["slow"], timeout=5))
    await asyncio.sleep(0.05)
    gate.set()
    await asyncio.wait_for(stopping, 5)

    failures = await asyncio.wait_for(starting, 5)
    assert "cannot start" in str(failures["slow"])
    assert agents.agent_state("slow") is AgentState.DEAD


async def test_a_cancelled_priming_is_a_start_failure(make_agents):
    agents = await make_agents(start_timeout=2.0)
    agents._batch.runtime.crash_on[None] = FakeTaskCancelledError("session cancelled")

    failures = await start(agents, "a0")

    assert isinstance(failures["a0"], FakeTaskCancelledError), failures
    assert agents.agent_state("a0") is AgentState.DEAD


async def test_shutdown_during_start_resolves_the_start(make_agents):
    agents = await make_agents(start_timeout=None)
    gate = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()
    starting = asyncio.ensure_future(start(agents, "slow"))
    await wait_until(lambda: agents.agent_state("slow") is AgentState.STARTING)

    await asyncio.wait_for(agents.shutdown(), 10)

    failures = await asyncio.wait_for(starting, 5)
    assert isinstance(failures["slow"], RuntimeError) and "stopped before" in str(failures["slow"])
    assert agents.agent_state("slow") is AgentState.STOPPED
    gate.set()


async def test_a_turn_queued_during_a_failed_start_fails_with_its_cause(make_agents, hooks):
    agents = await make_agents(start_timeout=None)
    gate = agents._batch.runtime.start_gates["agent:slow"] = threading.Event()
    hooks.fail_start.add("slow")
    starting = asyncio.ensure_future(start(agents, "slow"))
    await wait_until(lambda: agents.agent_state("slow") is AgentState.STARTING)

    await agents.submit_tasks([turn("t0", "slow")])
    gate.set()
    await asyncio.wait_for(starting, 5)

    await wait_until(lambda: agents.callbacks.terminal() == {"t0": "FAILED"})
    assert "did not start" in str(agents.callbacks.tasks["t0"]["exception"])


async def test_start_rejects_an_agent_that_is_already_running(agents):
    await start(agents, "a0")

    failures = await start(agents, "a0")

    assert isinstance(failures["a0"], ValueError) and "duplicate agent_id" in str(failures["a0"])
    assert agents.agent_state("a0") is AgentState.ALIVE


async def test_start_refuses_one_id_twice_in_one_call(agents):
    with pytest.raises(ValueError, match="duplicate agent_id"):
        await start(agents, "a0", "a0")

    assert agents.agents == {}


async def test_stops_and_shutdown_go_through_dragon_s_stop_agents(agents, hooks, monkeypatch):
    stopped = []
    dragon = dragon_module._dragon_types()

    def recording_stop_agents(sessions, timeout=None):
        stopped.append(sorted(sessions))
        return fake_stop_agents(sessions, timeout)

    recording = SimpleNamespace(**{**vars(dragon), "stop_agents": recording_stop_agents})
    monkeypatch.setattr(dragon_module, "_dragon_types", lambda: recording)
    await start(agents, "a0", "a1")
    await agents.submit_tasks([turn("t0", "a0"), turn("t1", "a1")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 2)

    assert await agents.stop_agents(["a0"]) == {}
    assert stopped == [["a0"]]
    await agents.shutdown()
    assert stopped == [["a0"], ["a1"]]


async def test_restart_after_stop_same_id(agents):
    await start(agents, "a0")
    await agents.submit_tasks([turn("t0", "a0")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)
    assert await agents.stop_agents(["a0"]) == {}

    assert await start(agents, "a0") == {}
    await agents.submit_tasks([turn("t1", "a0")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 2)

    assert agents.callbacks.tasks["t1"]["return_value"].turn == 0  # a new session
    assert agents.agent_state("a0") is AgentState.ALIVE


async def test_inference_queues_give_every_host_the_inference_backends_queue(make_agents):
    inference = FakeInferenceBackend()
    agents = await make_agents(inference_backend=inference)

    assert agents.hosts == ("node-a", "node-b")
    assert agents.inference_queues() == {"node-a": inference.queue, "node-b": inference.queue}


async def test_without_an_inference_backend_each_agent_gives_its_own_queues(make_agents):
    agents = await make_agents(inference_backend=None)
    per_host = {"node-a": object(), "node-b": object()}

    with pytest.raises(ValueError, match="no inference_backend"):
        agents.inference_queues()
    failures = await agents.start_agents(
        [AgentSpec("a0"), AgentSpec("a1", options=queues(per_host))]
    )

    assert set(failures) == {"a0"} and isinstance(failures["a0"], ValueError)
    assert dragon_spec_of(agents, "a1").inference_queues == per_host
    await agents.submit_tasks([turn("t0", "a1")])
    await wait_until(lambda: agents.callbacks.terminal() == {"t0": "DONE"})


# --------------------------------------------------------------------------- turns


async def test_usage_and_return_value_set(agents):
    await start(agents, "a0")

    await agents.submit_tasks([turn("t0", "a0", "hello")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)

    task = agents.callbacks.tasks["t0"]
    assert agents.callbacks.state("t0") == "DONE"
    assert isinstance(task["return_value"], TurnResult)
    assert task["response"] == task["return_value"].answer == "a0 re: hello"
    assert task["usage"] is None and task["return_value"].usage is None  # Dragon reports none
    assert task.get("stdout") is None and task.get("stderr") is None


async def test_turn_error_result_fails_only_that_turn(agents, hooks):
    await start(agents, "a0")
    hooks.errors["bad"] = "model error"

    await agents.submit_tasks([turn("t0", "a0", "bad"), turn("t1", "a0", "good")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 2)

    failed = agents.callbacks.tasks["t0"]
    assert agents.callbacks.terminal() == {"t0": "FAILED", "t1": "DONE"}
    assert isinstance(failed["exception"], TaskExecutionError)
    assert "model error" in str(failed["exception"])
    assert failed["return_value"].error == "model error" and failed["usage"] is None
    assert agents.agent_state("a0") is AgentState.ALIVE


async def test_session_death_mid_turn_fails_running_and_queued_with_cause(agents):
    await start(agents, "a0")
    cause = RuntimeError("generator died")
    agents._batch.runtime.crash_on["m2"] = cause

    await agents.submit_tasks([turn(f"t{k}", "a0", f"m{k}") for k in range(5)])
    await wait_until(lambda: agents.callbacks.terminal_count() == 5)

    terminal = agents.callbacks.terminal()
    assert (terminal["t0"], terminal["t1"]) == ("DONE", "DONE")
    for uid in ("t2", "t3", "t4"):
        assert terminal[uid] == "FAILED"
        assert "agent 'a0' session ended: RuntimeError: generator died" in str(
            agents.callbacks.tasks[uid]["exception"]
        )
    assert agents.callbacks.tasks["t2"]["exception"].__cause__ is cause
    assert "m3" not in generator_of(agents, "a0").sent_values  # never reached Dragon
    assert agents.agent_state("a0") is AgentState.DEAD

    await agents.submit_tasks([turn("t5", "a0")])
    assert "is dead" in str(agents.callbacks.tasks["t5"]["exception"])


async def test_inner_session_end_marks_agent_dead_and_fails_queued(agents, hooks):
    await start(agents, "a0")
    hooks.inner_death.add("m1")

    await agents.submit_tasks([turn(f"t{k}", "a0", f"m{k}") for k in range(4)])
    await wait_until(lambda: agents.callbacks.terminal_count() == 4)

    terminal = agents.callbacks.terminal()
    assert terminal == {"t0": "DONE", "t1": "FAILED", "t2": "FAILED", "t3": "FAILED"}
    assert "session ended: RuntimeError: agent runtime is closed" in str(
        agents.callbacks.tasks["t3"]["exception"]
    )
    assert agents.agent_state("a0") is AgentState.DEAD
    assert "m2" not in generator_of(agents, "a0").sent_values
    await wait_until(lambda: generator_of(agents, "a0").closed)  # the session is closed


async def test_send_after_remote_close_fails_turn_and_queue(agents):
    await start(agents, "a0")
    generator_of(agents, "a0")._mark_closed("closed by the owner")

    await agents.submit_tasks([turn("t0", "a0"), turn("t1", "a0")])

    assert agents.callbacks.terminal() == {"t0": "FAILED", "t1": "FAILED"}
    assert "session ended: closed" in str(agents.callbacks.tasks["t1"]["exception"])
    assert agents.agent_state("a0") is AgentState.DEAD


async def test_cancelled_error_while_alive_is_failed_not_canceled(agents):
    await start(agents, "a0")
    agents._batch.runtime.crash_on["x"] = FakeTaskCancelledError("closed by teardown")

    await agents.submit_tasks([turn("t0", "a0", "x"), turn("t1", "a0")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 2)

    assert agents.callbacks.terminal() == {"t0": "FAILED", "t1": "FAILED"}
    assert "session ended: closed by teardown" in str(agents.callbacks.tasks["t0"]["exception"])
    assert agents.agent_state("a0") is AgentState.DEAD


async def test_runtime_lost_turns_fail_and_shutdown_completes(agents, hooks):
    await start(agents, "a0")
    hooks.gate("stuck")
    await agents.submit_tasks([turn("t0", "a0", "stuck")])
    await wait_until(lambda: ("a0", "stuck") in hooks.started_turns)

    agents._batch.runtime.lose()
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)
    await asyncio.wait_for(agents.shutdown(), 10.0)

    assert "session ended: RuntimeError" in str(agents.callbacks.tasks["t0"]["exception"])
    assert agents.agent_state("a0") is AgentState.DEAD
    assert agents.state() == "shutdown"


async def test_unreadable_turn_result_fails_the_turn_and_keeps_the_agent(agents, hooks):
    await start(agents, "a0")
    gate = hooks.gate("slow")
    await agents.submit_tasks([turn("t0", "a0", "slow"), turn("t1", "a0")])
    [key] = [k for k, (_, uid) in agents._in_flight.items() if uid == "t0"]

    # A result without the shape of Dragon's TurnResult, delivered as the monitor would.
    agents._deliver([(key, "not a TurnResult", None, False, "", "")])
    gate.set()
    await wait_until(lambda: agents.callbacks.terminal_count() == 2)

    assert agents.callbacks.terminal() == {"t0": "FAILED", "t1": "DONE"}
    assert "cannot read the turn's result" in str(agents.callbacks.tasks["t0"]["exception"])
    assert agents.agent_state("a0") is AgentState.ALIVE


# --------------------------------------------------------------------------- refusals


async def test_task_without_agent_id_fails(agents):
    plain = AITask(prompt="hi", uid="p0", backend="agents")

    await agents.submit_tasks([plain])

    assert agents.callbacks.terminal() == {"p0": "FAILED"}
    assert "set agent_id" in str(plain["exception"])


async def test_a_turn_that_hands_back_tool_results_is_refused(agents):
    """D3: Dragon never suspends a turn, so no agent waits for tool results."""
    await start(agents, "a0")
    results = [{"role": "tool", "tool_call_id": "call-1", "content": "x"}]
    task = AITask(prompt=None, uid="t0", backend="agents", agent_id="a0", tool_results=results)

    await agents.submit_tasks([task])

    assert agents.callbacks.terminal() == {"t0": "FAILED"}
    assert "never suspends" in str(task["exception"])
    assert generator_of(agents, "a0").sent_values == [None]


async def test_duplicate_uid_rejected_not_overwritten(agents, hooks):
    await start(agents, "a0")
    gate = hooks.gate("first")
    await agents.submit_tasks([turn("t0", "a0", "first")])

    duplicate = turn("t0", "a0", "second")
    await agents.submit_tasks([duplicate])
    assert "duplicate uid" in str(duplicate["exception"])
    gate.set()
    await wait_until(lambda: agents.callbacks.terminal_count() == 2)

    assert agents.callbacks.calls[-1] == ("t0", "DONE")
    assert agents.callbacks.tasks["t0"]["response"] == "a0 re: first"
    assert generator_of(agents, "a0").sent_values == [None, "first"]


async def test_prompt_must_be_one_string(agents):
    await start(agents, "a0")
    task = {"uid": "d0", "agent_id": "a0", "prompt": ["a", "b"]}

    await agents.submit_tasks([task])

    assert "one string prompt" in str(task["exception"])


async def test_unknown_agent_fails(agents):
    task = turn("t0", "nobody")

    await agents.submit_tasks([task])

    assert "no agent 'nobody'" in str(task["exception"])


async def test_stopped_agent_fails(agents):
    await start(agents, "a0")
    await agents.stop_agents(["a0"])
    task = turn("t0", "a0")

    await agents.submit_tasks([task])

    assert "is stopped" in str(task["exception"])


async def test_cancel_task_returns_false_and_logs(agents, hooks, caplog):
    await start(agents, "a0")
    gate = hooks.gate("slow")
    await agents.submit_tasks([turn("t0", "a0", "slow")])

    with caplog.at_level(logging.WARNING):
        assert await agents.cancel_task("t0") is False
    gate.set()
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)

    assert "stop_agents" in caplog.text
    assert agents.callbacks.terminal() == {"t0": "DONE"}
    assert generator_of(agents, "a0").cancel_calls == 0


# --------------------------------------------------------------------------- stop


async def test_stop_lets_the_running_turn_finish_within_the_timeout(agents, hooks):
    await start(agents, "a0")
    gate = hooks.gate("slow")
    await agents.submit_tasks([turn("t0", "a0", "slow")])
    await wait_until(lambda: ("a0", "slow") in hooks.started_turns)

    stopping = asyncio.ensure_future(agents.stop_agents(["a0"], timeout=5.0))
    await asyncio.sleep(0.1)
    gate.set()

    assert await stopping == {}
    assert agents.callbacks.terminal() == {"t0": "DONE"}
    assert agents.agent_state("a0") is AgentState.STOPPED
    assert generator_of(agents, "a0").closed


async def test_bounded_stop_leaves_every_turn_terminal(agents, hooks):
    await start(agents, "a0", "a1")
    gate = hooks.gate("blocked")
    await agents.submit_tasks([turn("t0", "a0", "blocked")])
    await agents.submit_tasks([turn(f"t{k}", "a0") for k in (1, 2, 3)])
    await wait_until(lambda: ("a0", "blocked") in hooks.started_turns)

    started = time.monotonic()
    failures = await agents.stop_agents(["a0"], timeout=0.2)
    elapsed = time.monotonic() - started

    assert elapsed < 1.0
    assert set(failures) == {"a0"} and isinstance(failures["a0"], TimeoutError)
    assert agents.callbacks.terminal() == {f"t{k}": "FAILED" for k in range(4)}
    assert all(
        "agent stopped" in str(agents.callbacks.tasks[f"t{k}"]["exception"]) for k in range(4)
    )
    assert generator_of(agents, "a0").sent_values == [None, "blocked"]
    assert agents.agent_state("a0") is AgentState.STOPPED
    assert agents.agent_state("a1") is AgentState.ALIVE

    gate.set()  # the late completion is ignored
    await wait_until(lambda: generator_of(agents, "a0").submitted[-1].done)
    await asyncio.sleep(0.2)
    assert agents.callbacks.terminal_count() == 4


async def cancelled_stop(agents, hooks, timeout):
    """Start a0 with turn t0 running (held) and t1 queued; cancel a stop of a0 mid-wait."""
    await start(agents, "a0")
    gate = hooks.gate("blocked")
    await agents.submit_tasks([turn("t0", "a0", "blocked"), turn("t1", "a0")])
    await wait_until(lambda: ("a0", "blocked") in hooks.started_turns)
    stopping = asyncio.ensure_future(agents.stop_agents(["a0"], timeout=timeout))
    await asyncio.sleep(0.05)
    stopping.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stopping
    assert agents.callbacks.terminal() == {"t1": "FAILED"}
    return gate


async def test_a_cancelled_stop_still_stops_the_agent(agents, hooks):
    await cancelled_stop(agents, hooks, timeout=0.3)

    await wait_until(lambda: agents.agent_state("a0") is AgentState.STOPPED)
    assert agents.callbacks.terminal() == {"t0": "FAILED", "t1": "FAILED"}
    assert "agent stopped" in str(agents.callbacks.tasks["t0"]["exception"])
    assert generator_of(agents, "a0").cancel_calls == 1  # the stop tried to close the session


async def test_a_stop_of_a_stopping_agent_waits_for_the_stop_under_way(agents, hooks):
    gate = await cancelled_stop(agents, hooks, timeout=5.0)

    again = asyncio.ensure_future(agents.stop_agents(["a0"], timeout=5.0))
    await asyncio.sleep(0.1)
    assert not again.done()
    assert agents.agent_state("a0") is AgentState.STOPPING
    gate.set()

    assert await asyncio.wait_for(again, 5.0) == {}
    assert agents.callbacks.terminal() == {"t0": "DONE", "t1": "FAILED"}
    assert agents.agent_state("a0") is AgentState.STOPPED
    assert generator_of(agents, "a0").closed


async def test_shutdown_waits_for_a_stop_under_way(agents, hooks):
    gate = await cancelled_stop(agents, hooks, timeout=5.0)

    shutting_down = asyncio.ensure_future(agents.shutdown())
    await asyncio.sleep(0.1)
    assert not shutting_down.done()
    gate.set()

    await asyncio.wait_for(shutting_down, 5.0)
    assert agents.callbacks.terminal() == {"t0": "DONE", "t1": "FAILED"}
    assert agents.agent_state("a0") is AgentState.STOPPED
    assert generator_of(agents, "a0").closed


async def test_stop_of_an_unknown_agent_raises(agents):
    with pytest.raises(ValueError, match="nobody"):
        await agents.stop_agents(["nobody"])


# --------------------------------------------------------------------------- lifecycle


async def test_clone_registered_as_dependent_and_sessions_are_dragons(agents, owner):
    await start(agents, "a0")

    assert owner._dependents == [agents]
    assert agents._batch is not owner.batch
    assert agents._batch.client_id != owner.batch.client_id
    assert agents._batch.runtime is owner.batch.runtime
    session = generator_of(agents, "a0")
    assert session.options == {  # Dragon's start_agents, with the output sent to os.devnull
        "name": "agent:a0",
        "io_bound": True,
        "stdout": os.devnull,
        "stderr": os.devnull,
    }
    assert session._target.__name__ == "agent_session"
    assert session.sent_values == [None]  # primed


async def test_shutdown_owner_first(agents, owner):
    await start(agents, "a0")
    await agents.submit_tasks([turn("t0", "a0"), turn("t1", "a0")])
    client_dir = agents._batch.log_dir().parent
    clone_id, owner_id = agents._batch.client_id, owner.batch.client_id

    await owner.shutdown()
    await agents.shutdown()  # Session.close() calls it again: a no-op

    runtime = owner.batch.runtime
    assert runtime.join_order == [clone_id, owner_id]
    assert runtime.last_client_joined == owner_id and not runtime.killed
    assert not client_dir.exists()
    assert agents.state() == "shutdown"
    assert set(agents.callbacks.terminal()) == {"t0", "t1"}


async def test_shutdown_dependent_first(agents, owner):
    await start(agents, "a0")
    clone_id, owner_id = agents._batch.client_id, owner.batch.client_id

    await agents.shutdown()
    await owner.shutdown()

    runtime = owner.batch.runtime
    assert runtime.join_order == [clone_id, owner_id]
    assert runtime.last_client_joined == owner_id and not runtime.killed
    assert agents.state() == "shutdown"


async def test_shutdown_fails_queued_turns_and_leaves_none_running(make_agents, hooks):
    agents = await make_agents(stop_timeout=0.2)
    await start(agents, "a0")
    hooks.gate("stuck")
    await agents.submit_tasks([turn("t0", "a0", "stuck"), turn("t1", "a0")])

    await asyncio.wait_for(agents.shutdown(), 10.0)

    assert agents.callbacks.terminal() == {"t0": "FAILED", "t1": "FAILED"}
    assert agents._turns == {}


async def test_clone_join_failure_keeps_reference_and_never_terminates(agents, owner):
    await start(agents, "a0")
    clone = agents._batch
    clone.join_error = RuntimeError("join timed out")

    await agents.shutdown()

    assert agents._batch is clone
    assert not owner.batch.runtime.killed
    assert agents.state() == "shutdown"


async def test_submit_after_shutdown_fails(agents):
    await start(agents, "a0")
    await agents.shutdown()
    task = turn("t0", "a0")

    await agents.submit_tasks([task])

    assert isinstance(task["exception"], BackendError)


async def test_an_inference_backend_needs_an_input_queue(owner, hooks):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend(False)
    )

    with pytest.raises(BackendError, match=r"use_async_streaming=True.*batch_type='dynamic'"):
        await backend

    assert owner._dependents == [backend]  # registered before the clone: its shutdown is free
    assert owner.batch.runtime.join_order != []  # the clone was joined
    assert owner.batch.runtime.attached == 1


async def test_no_inference_backend_is_allowed(owner, hooks):
    backend = await DragonBatchAgentBackend(execution_backend=owner)

    assert backend.state() == "running"
    await backend.shutdown()


async def test_start_before_await_raises(owner):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )

    with pytest.raises(RuntimeError, match="running"):
        await backend.start_agents([])


# --------------------------------------------------------------------------- through a Session


async def test_session_routes_turns_to_the_agent_backend(agents, tmp_path):
    await start(agents, "a0")
    session = Session([agents], work_dir=str(tmp_path))

    [future] = await session.submit_tasks([turn("t0", "a0", "hello")])

    result = await asyncio.wait_for(future, 10.0)
    assert result["response"] == "a0 re: hello"


async def test_session_repeat_of_running_turn_never_reaches_backend(agents, hooks, tmp_path):
    await start(agents, "a0")
    gate = hooks.gate("hello")
    session = Session([agents], work_dir=str(tmp_path))

    [first] = await session.submit_tasks([turn("t0", "a0", "hello")])
    [repeat] = await session.submit_tasks([turn("t0", "a0", "hello")])
    gate.set()
    await asyncio.wait_for(asyncio.gather(first, repeat), 10.0)

    assert generator_of(agents, "a0").sent_values == [None, "hello"]


# Resent turns (contract D4): a Session catches a repeat of a uid it keeps; anywhere else the turn
# reaches Dragon and runs again, since Dragon's send takes no key.


async def test_session_repeat_of_an_ended_turn_gets_its_result_and_never_reaches_backend(
    agents, tmp_path
):
    await start(agents, "a0")
    session = Session([agents], work_dir=str(tmp_path))
    first = turn("t0", "a0", "hello")
    await asyncio.wait_for(asyncio.gather(*await session.submit_tasks([first])), 10.0)

    repeat = turn("t0", "a0", "hello")
    await asyncio.wait_for(asyncio.gather(*await session.submit_tasks([repeat])), 10.0)

    assert repeat["state"] == "DONE"
    assert repeat["return_value"] is first["return_value"]
    assert repeat["response"] == first["response"] == "a0 re: hello"
    assert generator_of(agents, "a0").sent_values == [None, "hello"]


@pytest.mark.parametrize("new_session", [False, True], ids=["session-keeps-none", "new-session"])
async def test_a_turn_resent_where_no_session_keeps_its_uid_runs_again(
    agents, tmp_path, new_session
):
    """Through a Session that keeps no ended turn, or a new Session, as an owner that restarted
    would use."""
    await start(agents, "a0")
    first = turn("t0", "a0", "hello")
    session = Session([agents], work_dir=str(tmp_path), retained_tasks=None if new_session else 0)
    await asyncio.wait_for(asyncio.gather(*await session.submit_tasks([first])), 10.0)

    resent = turn("t0", "a0", "hello")
    if new_session:
        # It takes the backend's callbacks; that is safe here only because no turn is running.
        session = Session([agents], work_dir=str(tmp_path))
    await asyncio.wait_for(asyncio.gather(*await session.submit_tasks([resent])), 10.0)

    assert resent["state"] == "DONE"
    assert (first["return_value"].turn, resent["return_value"].turn) == (0, 1)
    assert generator_of(agents, "a0").sent_values == [None, "hello", "hello"]


# --------------------------------------------------------------------------- RHAPSODY spec -> Dragon's


def dragon_spec_of(backend, agent_id):
    """The Dragon ``AgentSpec`` the agent's session was opened with."""
    (spec,) = generator_of(backend, agent_id)._args
    return spec


async def test_options_none_gives_dragons_defaults(agents):
    assert await agents.start_agents([AgentSpec("a0")]) == {}

    spec = dragon_spec_of(agents, "a0")
    assert type(spec) is FakeDragonSpec
    assert (spec.pipeline, spec.memory, spec.max_history_messages, spec.tool_context) == (
        "default",
        None,
        None,
        None,
    )
    assert spec.runtime == FakeRuntimeOptions()  # Dragon's own default


async def test_inference_queues_default_to_the_backends_map(agents):
    await agents.start_agents([AgentSpec("a0")])

    assert dragon_spec_of(agents, "a0").inference_queues == agents.inference_queues()


async def test_options_of_another_type_are_refused_for_that_agent(agents):
    failures = await agents.start_agents(
        [AgentSpec("a0", options={"pipeline": "other"}), AgentSpec("a1")]
    )

    assert set(failures) == {"a0"}
    assert isinstance(failures["a0"], TypeError)
    assert "DragonAgentOptions" in str(failures["a0"]) and "dict" in str(failures["a0"])
    assert agents.agent_state("a0") is None
    assert agents.agent_state("a1") is AgentState.ALIVE


async def test_every_field_maps_to_dragons_spec(agents):
    runtime = FakeRuntimeOptions(max_concurrent_llm_requests=8)
    spec = AgentSpec(
        "a0",
        role="You are an analyst.",
        tools="pkg.tools:registry",
        mcp_servers=[
            MCPServer(
                url="http://sim:8000/mcp",
                alias="sim",
                token="tok",
                max_retries=5,
                retry_delay=1.5,
                timeout=9.0,
            )
        ],
        max_tool_call_iterations=7,
        turn_timeout=42.0,
        options=DragonAgentOptions(
            pipeline="model-b",
            memory="memory-config",
            runtime=runtime,
            max_history_messages=12,
            tool_context={"run": 12},
        ),
    )

    assert await agents.start_agents([spec]) == {}

    assert dragon_spec_of(agents, "a0") == FakeDragonSpec(
        agent_id="a0",
        inference_queues=agents.inference_queues(),
        role="You are an analyst.",
        tools="pkg.tools:registry",
        mcp_servers=[
            FakeMCPServerConfig(
                url="http://sim:8000/mcp",
                alias="sim",
                token="tok",
                max_retries=5,
                retry_delay=1.5,
                timeout=9.0,
            )
        ],
        pipeline="model-b",
        max_tool_call_iterations=7,
        memory="memory-config",
        max_history_messages=12,
        turn_timeout=42.0,
        runtime=runtime,
        tool_context={"run": 12},
    )


async def test_turn_timeout_none_passes_through(agents):
    await agents.start_agents([AgentSpec("a0", turn_timeout=None)])

    assert dragon_spec_of(agents, "a0").turn_timeout is None


# Dragon gives MCPServerConfig.timeout to fastmcp.Client(timeout=...), which bounds every
# request on the connection with it, tool calls included. So an MCPServer without a timeout gets
# the agent's turn_timeout: a tool call may take as long as its turn.


@pytest.mark.parametrize(
    ("turn", "expected"),
    [({}, 600.0), ({"turn_timeout": 42.0}, 42.0), ({"turn_timeout": 7200.0}, 7200.0)],
    ids=["default-turn-timeout", "short-turn", "long-turn"],
)
async def test_mcp_timeout_none_becomes_the_turn_timeout(agents, turn, expected):
    spec = AgentSpec("a0", mcp_servers=[MCPServer(url="http://sim:8000/mcp", alias="sim")], **turn)

    assert await agents.start_agents([spec]) == {}

    assert [server.timeout for server in dragon_spec_of(agents, "a0").mcp_servers] == [expected]


async def test_mcp_timeout_none_with_no_turn_timeout_is_no_bound(agents):
    spec = AgentSpec(
        "a0",
        turn_timeout=None,
        mcp_servers=[MCPServer(url="http://sim:8000/mcp", alias="sim")],
    )

    assert await agents.start_agents([spec]) == {}

    # fastmcp reads a None timeout as no bound per request.
    assert dragon_spec_of(agents, "a0").mcp_servers[0].timeout is None


@pytest.mark.parametrize("turn_timeout", [60.0, None])
async def test_an_mcp_timeout_that_is_set_wins_over_the_turn_timeout(agents, turn_timeout):
    spec = AgentSpec(
        "a0",
        turn_timeout=turn_timeout,
        mcp_servers=[
            MCPServer(url="http://sim:8000/mcp", alias="short", timeout=2.0),
            MCPServer(url="http://sim:8000/mcp", alias="long", timeout=900.0),
            MCPServer(url="http://sim:8001/mcp", alias="default"),
        ],
    )

    assert await agents.start_agents([spec]) == {}

    timeouts = {s.alias: s.timeout for s in dragon_spec_of(agents, "a0").mcp_servers}
    assert timeouts == {"short": 2.0, "long": 900.0, "default": turn_timeout}


async def test_initial_messages_are_refused_until_dragon_takes_a_history(agents):
    history = [{"role": "user", "content": "earlier question"}]

    failures = await agents.start_agents(
        [AgentSpec("a0", initial_messages=history), AgentSpec("a1")]
    )

    assert set(failures) == {"a0"}
    error = failures["a0"]
    assert isinstance(error, NotImplementedError)
    assert "initial_messages" in str(error) and "D5" in str(error) and "U11" in str(error)
    assert agents.agent_state("a0") is None
    assert [g.options["name"] for g in agents._batch.generators] == ["agent:a1"]


async def test_dragons_own_spec_check_is_reported_for_that_agent(agents):
    bad = AgentSpec("a0", options=DragonAgentOptions(max_history_messages=0))

    failures = await agents.start_agents([bad, AgentSpec("a1")])

    assert set(failures) == {"a0"}
    assert isinstance(failures["a0"], ValueError) and "max_history_messages" in str(failures["a0"])
    assert agents.agent_state("a0") is None
    assert agents.agent_state("a1") is AgentState.ALIVE


# reply_format_prompt and chat_template_kwargs exist only in Dragon builds whose AgentSpec has
# them (FakeDragonSpecWithTemplate); the hooks fixture gives an earlier build without them
# (FakeDragonSpec, as Dragon 0.15.0 builds without them).


@pytest.fixture
def template_dragon(monkeypatch, hooks):
    """A Dragon whose ``AgentSpec`` takes ``chat_template_kwargs`` and ``reply_format_prompt``.

    Returns the keywords each ``AgentSpec`` was built with: Dragon turns ``{}`` into None itself,
    so only they show what the backend sent.
    """
    sent = []

    @functools.wraps(FakeDragonSpecWithTemplate)  # inspect.signature() sees Dragon's fields
    def agent_spec(**kwargs):
        sent.append(kwargs)
        return FakeDragonSpecWithTemplate(**kwargs)

    dragon_types = SimpleNamespace(
        **{**vars(dragon_module._dragon_types()), "AgentSpec": agent_spec}
    )
    monkeypatch.setattr(dragon_module, "_dragon_types", lambda: dragon_types)
    return sent


async def test_template_fields_unset_are_not_sent_to_dragon(agents, template_dragon):
    assert await agents.start_agents([AgentSpec("a0", options=DragonAgentOptions())]) == {}

    spec = dragon_spec_of(agents, "a0")
    assert type(spec) is FakeDragonSpecWithTemplate
    assert (spec.chat_template_kwargs, spec.reply_format_prompt) == (None, None)
    assert not {"chat_template_kwargs", "reply_format_prompt"} & set(template_dragon[0])


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("chat_template_kwargs", {"enable_thinking": False}, {"enable_thinking": False}),
        (
            "chat_template_kwargs",
            MappingProxyType({"enable_thinking": False}),
            {"enable_thinking": False},
        ),
        ("reply_format_prompt", "Reply with one JSON object.", "Reply with one JSON object."),
        ("reply_format_prompt", "", ""),  # no reply-format prompt at all: not Dragon's default
    ],
    ids=["kwargs", "kwargs-mapping", "prompt", "prompt-empty"],
)
async def test_template_field_set_reaches_dragons_spec(
    agents, template_dragon, field, value, expected
):
    options = DragonAgentOptions(**{field: value})

    assert await agents.start_agents([AgentSpec("a0", options=options)]) == {}

    sent = getattr(dragon_spec_of(agents, "a0"), field)
    assert sent == expected and type(sent) is type(expected)  # a plain dict, as Dragon needs


async def test_template_kwargs_are_copied_for_each_agent(agents, template_dragon):
    shared = {"enable_thinking": False}
    options = DragonAgentOptions(chat_template_kwargs=shared)

    await agents.start_agents([AgentSpec("a0", options=options), AgentSpec("a1", options=options)])
    shared["enable_thinking"] = True

    sent = [kwargs["chat_template_kwargs"] for kwargs in template_dragon]
    assert sent == [{"enable_thinking": False}] * 2
    assert sent[0] is not sent[1]  # what RHAPSODY passed, before Dragon's own copy
    assert all(kwargs is not shared for kwargs in sent)


async def test_empty_template_kwargs_are_left_out_as_none_is(agents, template_dragon):
    """Dragon adds nothing for ``{}``, as for None; so it is not sent either."""
    options = DragonAgentOptions(chat_template_kwargs={})

    assert await agents.start_agents([AgentSpec("a0", options=options)]) == {}

    assert "chat_template_kwargs" not in template_dragon[0]
    assert dragon_spec_of(agents, "a0").chat_template_kwargs is None


@pytest.mark.parametrize(
    "options",
    [
        DragonAgentOptions(),
        DragonAgentOptions(chat_template_kwargs=None, reply_format_prompt=None),
        DragonAgentOptions(chat_template_kwargs={}),
    ],
    ids=["default", "none", "empty-kwargs"],
)
async def test_a_dragon_without_the_template_fields_runs_agents_that_leave_them_unset(
    agents, options
):
    assert await agents.start_agents([AgentSpec("a0", options=options)]) == {}

    spec = dragon_spec_of(agents, "a0")
    assert type(spec) is FakeDragonSpec
    await agents.submit_tasks([turn("t0", "a0", "hello")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)
    assert agents.callbacks.state("t0") == "DONE"


@pytest.mark.parametrize(
    ("options", "named"),
    [
        (
            DragonAgentOptions(chat_template_kwargs={"enable_thinking": False}),
            ["chat_template_kwargs"],
        ),
        (DragonAgentOptions(reply_format_prompt="Reply in JSON."), ["reply_format_prompt"]),
        (DragonAgentOptions(reply_format_prompt=""), ["reply_format_prompt"]),
        (
            DragonAgentOptions(chat_template_kwargs={"x": 1}, reply_format_prompt=""),
            ["chat_template_kwargs", "reply_format_prompt"],
        ),
    ],
    ids=["kwargs", "prompt", "prompt-empty", "both"],
)
async def test_a_dragon_without_the_template_fields_refuses_an_agent_that_sets_one(
    agents, options, named
):
    """D5: the agent is reported as not started, with a reason naming each field; Dragon's raw
    ``TypeError`` never reaches the caller, and the other agents start."""
    failures = await agents.start_agents([AgentSpec("a0", options=options), AgentSpec("a1")])

    assert set(failures) == {"a0"}
    error = failures["a0"]
    assert type(error) is NotImplementedError
    text = str(error)
    assert "'a0'" in text and "D5" in text
    assert all(name in text for name in named)
    assert [
        name for name in ("chat_template_kwargs", "reply_format_prompt") if name in text
    ] == named
    assert agents.agent_state("a0") is None
    assert [g.options["name"] for g in agents._batch.generators] == ["agent:a1"]


@pytest.mark.parametrize(
    ("options", "error", "words"),
    [
        (DragonAgentOptions(chat_template_kwargs=["enable_thinking"]), TypeError, "must be a dict"),
        (DragonAgentOptions(chat_template_kwargs=[]), TypeError, "must be a dict"),  # falsy, not {}
        (DragonAgentOptions(chat_template_kwargs={1: True}), TypeError, "keys must be strings"),
        (DragonAgentOptions(chat_template_kwargs={"messages": []}), ValueError, "messages"),
        (DragonAgentOptions(reply_format_prompt=["text"]), TypeError, "must be a str"),
    ],
    ids=[
        "kwargs-list",
        "kwargs-empty-list",
        "kwargs-int-key",
        "kwargs-reserved-key",
        "prompt-list",
    ],
)
async def test_dragons_own_template_checks_are_reported_for_that_agent(
    agents, template_dragon, options, error, words
):
    """RHAPSODY leaves the values to Dragon's checks; their errors name the agent."""
    failures = await agents.start_agents([AgentSpec("a0", options=options), AgentSpec("a1")])

    assert set(failures) == {"a0"}
    assert type(failures["a0"]) is error
    assert words in str(failures["a0"]) and "'a0'" in str(failures["a0"])
    assert agents.agent_state("a1") is AgentState.ALIVE


async def test_a_dragon_spec_taking_any_keyword_gets_the_fields(agents, monkeypatch):
    """A constructor with ``**kwargs`` may take the fields: they go to Dragon, which decides."""
    built = []

    def agent_spec(agent_id, inference_queues, **kwargs):
        built.append(kwargs)
        return FakeDragonSpec(agent_id=agent_id, inference_queues=inference_queues)

    dragon_types = SimpleNamespace(
        **{**vars(dragon_module._dragon_types()), "AgentSpec": agent_spec}
    )
    monkeypatch.setattr(dragon_module, "_dragon_types", lambda: dragon_types)
    options = DragonAgentOptions(reply_format_prompt="", chat_template_kwargs={"x": 1})

    assert await agents.start_agents([AgentSpec("a0", options=options)]) == {}

    assert (built[0]["reply_format_prompt"], built[0]["chat_template_kwargs"]) == ("", {"x": 1})


def test_options_with_template_fields_pickle():
    options = DragonAgentOptions(
        chat_template_kwargs={"enable_thinking": False}, reply_format_prompt=""
    )

    copy = pickle.loads(pickle.dumps(options))

    assert copy == options
    assert (copy.chat_template_kwargs, copy.reply_format_prompt) == ({"enable_thinking": False}, "")


def test_template_fields_come_last_and_default_to_none():
    names = [f.name for f in dataclasses.fields(DragonAgentOptions)]

    assert names[-2:] == ["reply_format_prompt", "chat_template_kwargs"]  # Dragon's order
    assert (
        DragonAgentOptions().chat_template_kwargs,
        DragonAgentOptions().reply_format_prompt,
    ) == (
        None,
        None,
    )


async def test_turn_result_carries_the_dragon_turns_messages_and_elapsed(agents):
    await start(agents, "a0")

    await agents.submit_tasks([turn("t0", "a0", "hello")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)

    result = agents.callbacks.tasks["t0"]["return_value"]
    assert type(result) is TurnResult
    assert (result.agent_id, result.turn, result.error) == ("a0", 0, None)
    assert (result.new_messages, result.elapsed) == ([], 0.0)  # what the fake session returned
    assert result.usage is None is agents.callbacks.tasks["t0"]["usage"]


@pytest.mark.parametrize("with_prompt", [True, False], ids=["prompt-first", "after-prompt"])
async def test_new_messages_start_after_the_prompt(agents, hooks, with_prompt):
    """The contract's ``new_messages`` hold what the turn added after its prompt, whether or not
    Dragon's own result starts with the prompt."""
    await start(agents, "a0")
    added = [{"role": "assistant", "content": "a0 re: hello"}]
    hooks.new_messages["hello"] = [{"role": "user", "content": "hello"}] * with_prompt + added

    await agents.submit_tasks([turn("t0", "a0", "hello")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)

    assert agents.callbacks.tasks["t0"]["return_value"].new_messages == added


async def test_new_messages_keep_a_later_user_message(agents, hooks):
    """Only a first message that is the prompt is dropped."""
    await start(agents, "a0")
    messages = [{"role": "user", "content": "another"}, {"role": "assistant", "content": "x"}]
    hooks.new_messages["hello"] = messages

    await agents.submit_tasks([turn("t0", "a0", "hello")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)

    assert agents.callbacks.tasks["t0"]["return_value"].new_messages == messages


async def test_a_session_that_ends_fails_its_turn_without_a_return_value(agents, hooks):
    """Dragon's session ends by raising: the turn fails with the session's end, and the agent is
    DEAD."""
    await start(agents, "a0")
    hooks.inner_death.add("m0")

    await agents.submit_tasks([turn("t0", "a0", "m0")])
    await wait_until(lambda: agents.callbacks.terminal_count() == 1)

    task = agents.callbacks.tasks["t0"]
    assert task.get("return_value") is None and agents.callbacks.state("t0") == "FAILED"
    assert "session ended" in str(task["exception"])
    assert agents.agent_state("a0") is AgentState.DEAD


async def test_a_turn_failed_outside_dragon_has_no_return_value(agents):
    task = turn("t0", "nobody")

    await agents.submit_tasks([task])

    assert task.get("return_value") is None


def test_agent_state_is_the_contracts():
    assert AgentState is contract.AgentState


def test_dragon_batch_agent_backend_is_an_agent_backend():
    assert issubclass(DragonBatchAgentBackend, contract.AgentBackend)


def test_backend_is_unavailable_and_options_still_build_without_dragon():
    code = (
        'import sys\nsys.modules["dragon"] = None\n'
        "from rhapsody.backends.agents import dragon_batch\n"
        "assert not dragon_batch.DragonBatchAgentBackend.is_available()\n"
        "assert dragon_batch.DragonAgentOptions().pipeline == 'default'\n"
        "print('dragon-none-ok')\n"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}

    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=120, env=env
    )

    assert result.returncode == 0, result.stderr
    assert "dragon-none-ok" in result.stdout


# --------------------------------------------------------------------------- set-up and shutdown


class SlowClone:
    """``_clone_batch`` that waits for ``release`` before it clones; keeps every clone it made."""

    def __init__(self, clone):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.clones = []
        self._clone = clone

    def __call__(self, batch):
        self.entered.set()
        assert self.release.wait(10), "the test never released the clone"
        clone = self._clone(batch)
        self.clones.append(clone)
        return clone


@pytest.fixture
def slow_clone(monkeypatch):
    slow = SlowClone(dragon_module._clone_batch)
    monkeypatch.setattr(dragon_module, "_clone_batch", slow)
    yield slow
    slow.release.set()


async def awaited(backend):
    return await backend


async def test_a_shutdown_while_the_handle_is_cloned_waits_and_leaves_nothing_running(
    owner, hooks, slow_clone
):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)

    shutting = asyncio.ensure_future(backend.shutdown())
    await asyncio.sleep(0.05)
    assert not shutting.done()  # it waits for the set-up to undo itself
    slow_clone.release.set()
    await asyncio.wait_for(shutting, 10)

    with pytest.raises(BackendError, match="shut down while it started"):
        await asyncio.wait_for(starting, 5)
    assert backend.state() == "shutdown"
    assert backend._monitor is None
    [clone] = slow_clone.clones
    assert clone.closed
    with pytest.raises(RuntimeError, match="needs a running backend"):
        await backend.start_agents([AgentSpec("a0")])


async def test_a_cancelled_set_up_joins_the_handle_it_was_cloning(owner, hooks, slow_clone):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)

    starting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await starting
    slow_clone.release.set()

    await wait_until(lambda: slow_clone.clones and slow_clone.clones[0].closed)
    assert backend._monitor is None


async def test_a_shutdown_after_a_cancelled_set_up_waits_for_its_clone_to_join(
    owner, hooks, slow_clone
):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)
    starting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await starting

    shutting = asyncio.ensure_future(backend.shutdown())
    await asyncio.sleep(0.05)
    assert not shutting.done()  # the clone is still being made
    slow_clone.release.set()
    await asyncio.wait_for(shutting, 10)

    [clone] = slow_clone.clones
    assert clone.closed
    assert backend.state() == "shutdown"


async def test_a_cancelled_shutdown_still_ends_and_a_later_call_waits_for_it(agents, hooks):
    await start(agents, "a0")
    gate = hooks.gate("slow")
    await agents.submit_tasks([turn("t0", "a0", "slow")])
    await wait_until(lambda: ("a0", "slow") in hooks.started_turns)
    shutting = asyncio.ensure_future(agents.shutdown())
    await asyncio.sleep(0.1)  # stopping a0, whose turn is still running

    shutting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await shutting
    assert agents.state() == "shutting_down"
    gate.set()
    await asyncio.wait_for(agents.shutdown(), 10)

    assert agents.state() == "shutdown"
    assert agents.callbacks.terminal() == {"t0": "DONE"}
    assert agents._batch.closed


async def test_specs_after_a_yield_are_refused_once_a_shutdown_began(make_agents, caplog):
    agents = await make_agents(start_timeout=None)
    agents._START_CHUNK = 2
    for k in range(2, 5):  # had their sessions opened, their primings would never be seen
        agents._batch.runtime.start_gates[f"agent:a{k}"] = threading.Event()
    starting = asyncio.ensure_future(start(agents, *(f"a{k}" for k in range(5))))
    shutting = asyncio.ensure_future(agents.shutdown())  # runs at start_agents' first yield

    with caplog.at_level(logging.WARNING):
        failures = await asyncio.wait_for(starting, 10)
        await asyncio.wait_for(shutting, 10)

    refusals = [r.getMessage() for r in caplog.records if "began to shut down" in r.getMessage()]
    assert refusals == [
        f"3 agent(s) not started: agent backend {agents.name!r} began to shut down before they "
        "were opened"
    ]
    assert sorted(failures) == ["a2", "a3", "a4"]
    for error in failures.values():
        assert isinstance(error, RuntimeError) and "began to shut down" in str(error)
    assert [g.options["name"] for g in agents._batch.generators] == ["agent:a0", "agent:a1"]


async def test_a_set_up_cancelled_after_a_shutdown_began_is_undone_before_the_shutdown_ends(
    owner, hooks, slow_clone
):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)
    shutting = asyncio.ensure_future(backend.shutdown())
    await asyncio.sleep(0.05)

    starting.cancel()  # as wait_for(backend, t) does when t runs out
    with pytest.raises(asyncio.CancelledError):
        await starting
    await asyncio.sleep(0.05)
    assert not shutting.done()  # the clone is still being made
    slow_clone.release.set()
    await asyncio.wait_for(shutting, 10)

    [clone] = slow_clone.clones
    assert clone.closed and backend.state() == "shutdown"


async def test_a_running_backend_s_shutdown_waits_for_the_clone_of_a_cancelled_set_up(
    owner, hooks, slow_clone, monkeypatch
):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)
    starting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await starting
    monkeypatch.setattr(dragon_module, "_clone_batch", slow_clone._clone)  # the next one is quick
    await backend
    assert backend.state() == "running"

    shutting = asyncio.ensure_future(backend.shutdown())
    await wait_until(lambda: backend._batch.closed)  # its own clone is joined
    await asyncio.sleep(0.05)
    assert not shutting.done()  # the first set-up's clone is still being made
    slow_clone.release.set()
    await asyncio.wait_for(shutting, 10)

    [late] = slow_clone.clones
    assert late.closed and backend.state() == "shutdown"


async def test_a_failed_teardown_raises_to_its_callers_and_later_calls_return(
    agents, caplog, monkeypatch
):
    stop = agents._monitor.stop

    async def fails(*args, **kwargs):
        raise RuntimeError("monitor did not stop")

    monkeypatch.setattr(agents._monitor, "stop", fails)
    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError, match="monitor did not stop"):
            await agents.shutdown()
        await asyncio.wait_for(agents.shutdown(), 5)  # it has ended: a no-op, not the error again

    assert agents.state() == "shutdown"
    assert "shutdown failed: RuntimeError: monitor did not stop" in caplog.text
    await stop(time.monotonic(), busy=lambda: False)  # what the failed teardown left running


async def test_an_owner_shut_down_while_the_handle_is_cloned_waits_for_the_clone_to_join(
    owner, hooks, slow_clone
):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)

    owning = asyncio.ensure_future(owner.shutdown())
    await asyncio.sleep(0.05)
    assert not owning.done()  # it waits for the set-up, which waits for the clone
    slow_clone.release.set()
    await asyncio.wait_for(owning, 10)

    with pytest.raises(BackendError, match="shut down while it started"):
        await asyncio.wait_for(starting, 5)
    [clone] = slow_clone.clones
    assert owner.batch.runtime.join_order == [clone.client_id, owner.batch.client_id]
    assert backend._monitor is None and backend.state() == "shutdown"


async def test_an_owner_whose_state_cannot_be_read_after_the_clone_fails_the_set_up(
    owner, hooks, monkeypatch
):
    read, reads = owner.state, []

    async def state():
        reads.append(1)
        if len(reads) > 1:
            raise RuntimeError("no state")
        return await read()

    monkeypatch.setattr(owner, "state", state)

    with pytest.raises(BackendError, match="cannot read the execution backend's state: no state"):
        await DragonBatchAgentBackend(
            execution_backend=owner, inference_backend=FakeInferenceBackend()
        )
    [_, clone] = owner.batch.runtime.batches
    await wait_until(lambda: clone.closed)  # joined in the background: its caller saw the error


async def test_a_second_await_sets_the_backend_up_when_the_first_is_cancelled(
    owner, hooks, slow_clone
):
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    first = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)
    second = asyncio.ensure_future(awaited(backend))
    await asyncio.sleep(0.05)  # it waits for the first

    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    slow_clone.release.set()

    assert await asyncio.wait_for(second, 10) is backend
    assert backend.state() == "running"
    await wait_until(lambda: [c.closed for c in slow_clone.clones].count(True) == 1)
    assert len(slow_clone.clones) == 2 and not backend._batch.closed
    await backend.shutdown()
    assert all(clone.closed for clone in slow_clone.clones)


async def test_a_cancelled_teardown_leaves_the_set_up_to_undo_itself(owner, hooks, slow_clone):
    """As at the end of ``asyncio.run()``, which cancels every task still running."""
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(slow_clone.entered.wait, 5)
    shutting = asyncio.ensure_future(backend.shutdown())
    await asyncio.sleep(0.05)

    backend._teardown.cancel()
    with pytest.raises(asyncio.CancelledError):
        await shutting
    slow_clone.release.set()

    with pytest.raises(BackendError, match="shut down while it started"):
        await asyncio.wait_for(starting, 10)
    [clone] = slow_clone.clones
    assert clone.closed and backend.state() == "shutdown"


async def test_a_handle_that_cannot_tell_its_log_directory_is_still_joined(
    owner, hooks, monkeypatch
):
    clone_batch, made = dragon_module._clone_batch, []

    def clone_without_a_log_directory(batch):
        clone = clone_batch(batch)

        def log_dir():
            raise OSError("no runinfo")

        clone.log_dir = log_dir
        made.append(clone)
        return clone

    monkeypatch.setattr(dragon_module, "_clone_batch", clone_without_a_log_directory)

    with pytest.raises(BackendError, match="no runinfo"):
        await DragonBatchAgentBackend(
            execution_backend=owner, inference_backend=FakeInferenceBackend()
        )
    [clone] = made
    assert clone.closed


async def test_a_set_up_cancelled_while_it_undoes_itself_still_joins_its_handle(
    owner, hooks, monkeypatch
):
    clone_batch, made = dragon_module._clone_batch, []
    joining, release = threading.Event(), threading.Event()

    def clone_without_a_topology(batch):
        clone = clone_batch(batch)
        join = clone.join

        def topology():
            raise RuntimeError("no topology")

        def slow_join(timeout=None):
            joining.set()
            assert release.wait(10), "the test never released the join"
            join(timeout)

        clone.topology, clone.join = topology, slow_join
        made.append(clone)
        return clone

    monkeypatch.setattr(dragon_module, "_clone_batch", clone_without_a_topology)
    backend = DragonBatchAgentBackend(
        execution_backend=owner, inference_backend=FakeInferenceBackend()
    )
    starting = asyncio.ensure_future(awaited(backend))
    assert await asyncio.to_thread(joining.wait, 5)

    starting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await starting
    shutting = asyncio.ensure_future(backend.shutdown())
    await asyncio.sleep(0.05)
    try:
        assert not shutting.done()  # the handle is still being joined
    finally:
        release.set()
    await asyncio.wait_for(shutting, 10)
    [clone] = made
    assert clone.closed


# --------------------------------------------------------------------------- the shared contract


class TestDragonBatchAgentBackendConformance(AgentBackendConformance):
    @pytest.fixture
    async def engine(self, agents, hooks):
        def hold(prompt):
            return hooks.gate(prompt).set

        return SimpleNamespace(
            backend=agents,
            hold=hold,
            running=lambda agent_id, prompt: (agent_id, prompt) in hooks.started_turns,
            max_in_flight=lambda agent_id: generator_of(agents, agent_id).max_outstanding,
            answer=lambda agent_id, prompt: f"{agent_id} re: {prompt}",
            unsupported_spec=lambda agent_id: AgentSpec(
                agent_id, initial_messages=[{"role": "user", "content": "earlier"}]
            ),
            # Until Dragon takes a starting history (U11), returns pending tool calls, and reports
            # token counts in its TurnResult.
            unsupported=frozenset({"initial_messages", "suspend", "usage"}),
        )
