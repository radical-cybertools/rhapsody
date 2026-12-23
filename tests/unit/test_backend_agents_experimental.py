"""The experimental model clients for Dragon batch agents (U1/U2 workarounds).

Dragon (``dragon.ai.agent.batch``) is replaced at its boundary only: the runtime class, its
``agent_session`` and its ``current_agent`` context variable. The code under test (the install
guard, the session driver, the usage recorder and both clients) runs for real.
"""

import asyncio
import contextvars
import threading
from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from rhapsody.backends.agents import _experimental as exp
from rhapsody.backends.agents._experimental import FleetChatClient
from rhapsody.backends.agents._experimental import ModelClientConfig
from rhapsody.backends.agents._experimental import TurnUsage
from rhapsody.backends.agents._experimental import UsageRecorder

# --------------------------------------------------------------------------- fakes at Dragon's boundary


@dataclass
class FakeTurnResult:
    agent_id: str
    turn: int
    answer: str | None
    error: str | None
    new_messages: list
    elapsed: float


class FakeRuntime:
    """Stands in for AgentRuntime: the class-level hook and the process's runtime."""

    _current = None
    installed = []

    @classmethod
    def set_factories(cls, *, llm_factory=None, mcp_factory=None, hostname_fn=None):
        cls.installed.append(llm_factory)

    @classmethod
    def acquire(cls):
        if cls._current is None:
            cls._current = SimpleNamespace(
                _llm_factory=cls.installed[-1] if cls.installed else None, refs=0
            )
        cls._current.refs += 1
        return cls._current

    @classmethod
    def release(cls):
        cls._current.refs -= 1
        if cls._current.refs == 0:
            cls._current = None


def fake_agent_session(calls_per_turn=2, fail_on=None):
    """Dragon's agent_session in miniature: acquire on priming; each turn 'calls the model'."""

    def agent_session(spec):
        FakeRuntime.acquire()
        recorder = UsageRecorder.get()
        turn = 0
        try:
            message = yield None
            while True:
                if fail_on is not None and message == fail_on:
                    raise RuntimeError("runtime is closed")
                for _ in range(calls_per_turn):
                    recorder.record(spec.agent_id, 10, 5, 2)
                result = FakeTurnResult(spec.agent_id, turn, f"re: {message}", None, [], 0.0)
                turn += 1
                message = yield result
        finally:
            FakeRuntime.release()

    return agent_session


CURRENT = contextvars.ContextVar("fake_current_agent", default=None)


@pytest.fixture(autouse=True)
def fake_dragon(monkeypatch):
    FakeRuntime._current = None
    FakeRuntime.installed = []
    exp._factories_by_key.clear()
    UsageRecorder._instance = None
    dragon = SimpleNamespace(
        AgentRuntime=FakeRuntime,
        TurnResult=FakeTurnResult,
        agent_session=fake_agent_session(),
        current_agent=CURRENT,
        hostname=lambda: "node-b",
    )
    monkeypatch.setattr(exp, "_dragon", lambda: dragon)
    return dragon


def spec(agent_id="analyst-0"):
    return SimpleNamespace(agent_id=agent_id)


def started(agent_id="analyst-0", config=None):
    session = exp.client_agent_session(spec(agent_id), config or ModelClientConfig())
    assert session.send(None) is None
    return session


def in_turn(agent_id):
    """Run a coroutine as Dragon runs a turn: with current_agent set."""

    def run(coro):
        async def wrapped():
            CURRENT.set(SimpleNamespace(agent_id=agent_id, tool_context=None))
            return await coro

        return asyncio.run(wrapped())

    return run


# --------------------------------------------------------------------------- install + session


def test_session_installs_the_client_once_for_agents_of_one_configuration():
    first, second = started("a-1"), started("a-2")

    assert len(FakeRuntime.installed) == 1
    assert FakeRuntime._current._llm_factory is FakeRuntime.installed[0]
    first.close()
    second.close()


def test_session_refuses_a_second_client_while_a_runtime_runs():
    held = started("a-1")
    other = ModelClientConfig(factory=exp.FLEET_FACTORY, options={"builder": "x:y", "hosts": []})

    with pytest.raises(RuntimeError, match="another model client"):
        started("a-2", config=other)
    held.close()


def test_a_new_configuration_installs_once_no_runtime_runs():
    started("a-1").close()  # the runtime ends with its last session
    other = ModelClientConfig(options={"chat_kwargs": {"x": 1}})

    started("a-2", config=other).close()

    assert len(FakeRuntime.installed) == 2


def test_each_turn_returns_its_result_with_its_usage():
    session = started()

    record = session.send("hello")

    assert record.result.answer == "re: hello"
    assert record.usage == TurnUsage(
        prompt_tokens=20, output_tokens=10, cached_prompt_tokens=4, model_calls=2
    )
    session.close()


def test_usage_belongs_to_its_own_turn():
    session = started()
    session.send("one")

    second = session.send("two")

    assert second.usage.model_calls == 2  # not 4: the first turn's calls are not carried over
    session.close()


def test_a_turn_after_dragons_session_died_reports_an_error_instead_of_raising(fake_dragon):
    fake_dragon.agent_session = fake_agent_session(fail_on="boom")
    session = started()

    failed = session.send("boom")
    later = session.send("next")

    assert failed.result.answer is None and "runtime is closed" in failed.result.error
    assert later.result.error is not None  # still answered, still not raised
    session.close()


def test_only_turns_after_dragons_session_died_are_marked_session_ended(fake_dragon):
    fake_dragon.agent_session = fake_agent_session(fail_on="boom")
    session = started()

    ok = session.send("fine")
    failed = session.send("boom")
    later = session.send("next")

    assert ok.session_ended is False
    assert failed.session_ended is True and later.session_ended is True
    session.close()


def test_closing_the_session_releases_dragons_runtime():
    session = started()
    session.close()

    assert FakeRuntime._current is None


def test_a_bad_factory_path_fails_at_priming():
    session = exp.client_agent_session(spec(), ModelClientConfig(factory="no-colon"))
    with pytest.raises(ValueError, match="package.module:attribute"):
        session.send(None)


def test_placeholder_queues_cover_every_host_with_a_non_none_value():
    queues = exp.placeholder_queues(["n1", "n2"])
    assert set(queues) == {"n1", "n2"}
    assert all(value is not None for value in queues.values())


# --------------------------------------------------------------------------- usage recorder


def test_recorder_ignores_calls_outside_a_turn():
    recorder = UsageRecorder()
    recorder.record("a-1", 10, 5, 0)
    assert recorder.end_turn("a-1") is None


def test_recorder_marks_a_turn_partial_when_a_count_is_missing():
    recorder = UsageRecorder()
    recorder.start_turn("a-1")
    recorder.record("a-1", None, 5, None)
    assert recorder.end_turn("a-1").partial is True


def test_recorder_keeps_exact_totals_for_1k_agents_across_threads():
    recorder = UsageRecorder()
    agents = [f"a-{i}" for i in range(1000)]
    for agent in agents:
        recorder.start_turn(agent)

    def work(chunk):
        for agent in chunk:
            for _ in range(10):
                recorder.record(agent, 3, 2, 1)

    threads = [threading.Thread(target=work, args=(agents[i::8],)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    usages = [recorder.end_turn(agent) for agent in agents]
    assert all(u == TurnUsage(30, 20, 10, 10, False) for u in usages)
    assert recorder._turns == {}  # nothing left behind


# --------------------------------------------------------------------------- Dragon proxy client


class FakeProxy:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail
        self.closed = False

    async def chat(self, messages, tools, json_schema, continue_final_message, **kwargs):
        self.calls.append(kwargs)
        if self.fail:
            raise RuntimeError("worker died")
        return SimpleNamespace(
            text="answer", prompt_tokens=7, output_tokens=3, cached_prompt_tokens=1
        )

    async def shutdown(self):
        self.closed = True


def test_proxy_client_asks_for_usage_and_returns_the_text():
    recorder = UsageRecorder()
    recorder.start_turn("a-1")
    proxy = FakeProxy()
    client = exp.DragonProxyClient(
        proxy, recorder, chat_kwargs={"chat_template_kwargs": {"enable_thinking": False}}
    )

    text = in_turn("a-1")(client.chat([{"role": "user", "content": "hi"}]))

    assert text == "answer"
    assert proxy.calls[0]["return_usage"] is True
    assert proxy.calls[0]["chat_template_kwargs"] == {"enable_thinking": False}
    assert recorder.end_turn("a-1") == TurnUsage(7, 3, 1, 1, False)


def test_proxy_client_sends_the_agents_template_kwargs_over_the_configurations():
    """Dragon passes an agent's ``chat_template_kwargs`` on each call; its keys win, and the
    configuration's other keys stay."""
    proxy = FakeProxy()
    config = {"chat_template_kwargs": {"enable_thinking": True, "effort": "low"}, "seed": 3}
    client = exp.DragonProxyClient(proxy, UsageRecorder(), chat_kwargs=config)

    in_turn("a-1")(client.chat([], chat_template_kwargs={"enable_thinking": False}))
    in_turn("a-1")(client.chat([]))

    with_agents, without = proxy.calls
    assert with_agents["chat_template_kwargs"] == {"enable_thinking": False, "effort": "low"}
    assert with_agents["seed"] == 3
    assert without["chat_template_kwargs"] == {"enable_thinking": True, "effort": "low"}
    assert config["chat_template_kwargs"] == {"enable_thinking": True, "effort": "low"}


def test_proxy_client_sends_the_agents_template_kwargs_alone():
    proxy = FakeProxy()
    client = exp.DragonProxyClient(proxy, UsageRecorder())

    in_turn("a-1")(client.chat([], chat_template_kwargs={"enable_thinking": False}))

    assert proxy.calls[0]["chat_template_kwargs"] == {"enable_thinking": False}


def test_proxy_client_marks_a_failed_call_partial():
    recorder = UsageRecorder()
    recorder.start_turn("a-1")
    client = exp.DragonProxyClient(FakeProxy(fail=True), recorder)

    with pytest.raises(RuntimeError, match="worker died"):
        in_turn("a-1")(client.chat([]))

    assert recorder.end_turn("a-1").partial is True


# --------------------------------------------------------------------------- fleet client


class FakeFleet:
    def __init__(self, reply=None, fail=False):
        self.calls = []
        self.reply = reply or SimpleNamespace(
            content='{"response": {"type": "final_answer", "content": "ok"}}',
            tool_calls=(),
            usage=SimpleNamespace(prompt_tokens=100, completion_tokens=20, cached_tokens=80),
        )
        self.fail = fail
        self.transports = [SimpleNamespace(closed=False)]
        for transport in self.transports:
            transport.aclose = self._closer(transport)

    @staticmethod
    def _closer(transport):
        async def aclose():
            transport.closed = True

        return aclose

    async def ainvoke(self, agent_id, messages, *, tools=None, **kwargs):
        self.calls.append(
            SimpleNamespace(agent_id=agent_id, messages=messages, tools=tools, kwargs=kwargs)
        )
        if self.fail:
            raise ConnectionError("replica down")
        return self.reply


SCHEMA = {"type": "object", "properties": {"response": {}}}
TOOLS = [{"type": "function", "function": {"name": "lookup", "parameters": {}}}]


def test_fleet_client_routes_by_the_running_agent_and_sends_schema_and_tools():
    recorder = UsageRecorder()
    recorder.start_turn("a-7")
    fleet = FakeFleet()
    client = FleetChatClient(fleet, recorder, request_kwargs={"temperature": 0.5})

    text = in_turn("a-7")(
        client.chat([{"role": "user", "content": "x"}], tools=TOOLS, json_schema=SCHEMA)
    )

    call = fleet.calls[0]
    assert text.startswith('{"response"')
    assert call.agent_id == "a-7"
    assert call.tools == TOOLS
    assert call.kwargs["tool_choice"] == "none"
    assert call.kwargs["response_format"] == {
        "type": "json_schema",
        "json_schema": {"name": exp.RESPONSE_SCHEMA_NAME, "schema": SCHEMA},
    }
    assert call.kwargs["temperature"] == 0.5
    assert recorder.end_turn("a-7") == TurnUsage(100, 20, 80, 1, False)


def test_fleet_client_without_tools_sends_no_tool_choice():
    fleet = FakeFleet()
    client = FleetChatClient(fleet, UsageRecorder())

    in_turn("a-1")(client.chat([{"role": "user", "content": "summarise"}]))

    assert "tool_choice" not in fleet.calls[0].kwargs
    assert "response_format" not in fleet.calls[0].kwargs


@pytest.mark.parametrize("request_kwargs", [None, {"temperature": 0}], ids=["none", "temperature"])
def test_fleet_client_sends_no_extra_body_when_no_field_needs_one(request_kwargs):
    """A call's ``extra_body`` replaces the one a fleet transport holds itself (Flowgentic's do), so
    a call that needs none must not send even an empty one."""
    fleet = FakeFleet()
    client = FleetChatClient(fleet, UsageRecorder(), request_kwargs=request_kwargs)

    in_turn("a-1")(client.chat([{"role": "user", "content": "x"}], tools=TOOLS, json_schema=SCHEMA))

    assert "extra_body" not in fleet.calls[0].kwargs


def test_fleet_client_puts_continue_final_message_in_vllms_extra_body():
    fleet = FakeFleet()
    client = FleetChatClient(fleet, UsageRecorder(), request_kwargs={"extra_body": {"top_k": 50}})

    in_turn("a-1")(client.chat([], continue_final_message=True))

    assert fleet.calls[0].kwargs["extra_body"] == {
        "top_k": 50,
        "continue_final_message": True,
        "add_generation_prompt": False,
    }


def test_fleet_client_puts_the_agents_template_kwargs_in_vllms_extra_body():
    """An OpenAI client takes no ``chat_template_kwargs`` keyword: vLLM reads it from the body.

    The agent's keys win over the configuration's; the configuration's other keys stay.
    """
    fleet = FakeFleet()
    request_kwargs = {
        "temperature": 0,
        "extra_body": {"top_k": 50, "chat_template_kwargs": {"enable_thinking": True, "x": 1}},
    }
    client = FleetChatClient(fleet, UsageRecorder(), request_kwargs=request_kwargs)

    in_turn("a-1")(
        client.chat(
            [], continue_final_message=True, chat_template_kwargs={"enable_thinking": False}
        )
    )
    in_turn("a-1")(client.chat([]))

    with_agents, without = (call.kwargs for call in fleet.calls)
    assert "chat_template_kwargs" not in with_agents
    assert with_agents == {
        "temperature": 0,
        "extra_body": {
            "top_k": 50,
            "chat_template_kwargs": {"enable_thinking": False, "x": 1},
            "continue_final_message": True,
            "add_generation_prompt": False,
        },
    }
    assert without == request_kwargs
    assert request_kwargs["extra_body"]["chat_template_kwargs"] == {"enable_thinking": True, "x": 1}


def test_fleet_client_sends_the_agents_template_kwargs_without_other_extra_body():
    fleet = FakeFleet()
    client = FleetChatClient(fleet, UsageRecorder())

    in_turn("a-1")(client.chat([], chat_template_kwargs={"enable_thinking": False}))

    assert fleet.calls[0].kwargs == {
        "extra_body": {"chat_template_kwargs": {"enable_thinking": False}}
    }


def test_fleet_client_refuses_a_call_outside_an_agent_turn():
    client = FleetChatClient(FakeFleet(), UsageRecorder())
    with pytest.raises(RuntimeError, match="outside an agent turn"):
        asyncio.run(client.chat([]))


def test_fleet_client_fails_loudly_on_native_tool_calls():
    reply = SimpleNamespace(content="", tool_calls=(SimpleNamespace(name="lookup"),), usage=None)
    client = FleetChatClient(FakeFleet(reply=reply), UsageRecorder())

    with pytest.raises(ValueError, match="native tool calls"):
        in_turn("a-1")(client.chat([], tools=TOOLS, json_schema=SCHEMA))


def test_fleet_client_marks_a_failed_call_partial():
    recorder = UsageRecorder()
    recorder.start_turn("a-1")
    client = FleetChatClient(FakeFleet(fail=True), recorder)

    with pytest.raises(ConnectionError):
        in_turn("a-1")(client.chat([]))

    assert recorder.end_turn("a-1").partial is True


def test_fleet_client_shutdown_closes_the_fleets_transports():
    fleet = FakeFleet()
    asyncio.run(FleetChatClient(fleet, UsageRecorder()).shutdown())
    assert all(transport.closed for transport in fleet.transports)


built = []


def record_builder(process, **kwargs):
    built.append((process, kwargs))
    return FakeFleet()


def test_fleet_factory_gives_the_builder_this_hosts_process_index():
    built.clear()
    options = {
        "builder": f"{__name__}:record_builder",
        "builder_kwargs": {"cap": 4},
        "hosts": ["node-a", "node-b", "node-c"],
    }

    exp.fleet_chat_client(options, input_queue=None, max_requests=8)

    assert built == [((1, 3), {"cap": 4})]


def test_fleet_factory_refuses_a_host_outside_its_hosts():
    options = {"builder": f"{__name__}:record_builder", "hosts": ["node-a"]}
    with pytest.raises(LookupError, match="node-b"):
        exp.fleet_chat_client(options, input_queue=None, max_requests=8)
