"""Experimental model clients for Dragon agents: the U1/U2 workarounds (test build only).

Dragon's agent runtime (``dragon.ai.agent.batch``, Dragon's ``lux-integration`` line), whose
agents run as sessions on the Dragon Batch runtime, builds its model client with a factory that
only ``AgentRuntime.set_factories`` can change, and that hook is meant for tests and is global to
the process (U1). It also drops the token counts of its model calls before ``TurnResult`` (U2).
Until Dragon has a client hook per agent and usage in ``TurnResult``, this module provides:

- :func:`client_agent_session`: the generator body each agent's session on the Batch runtime
  runs. It installs the configured client factory once per process, then drives Dragon's own
  ``agent_session`` and returns each turn with its token usage, as a :class:`TurnRecord`;
- :func:`dragon_proxy_client`: Dragon's ``DragonQueueLLMProxy`` (the default client), asked for
  token usage on every call;
- :func:`fleet_chat_client`: a fleet of model servers, such as Flowgentic's ``Fleet``, built in
  each process by a builder the user names, behind Dragon's client contract. RHAPSODY never
  imports Flowgentic;
- :class:`UsageRecorder`: tokens per agent for the turn in progress, in each process.

Conditions, which docs/execution/dragon-agents.md lists:

- one client configuration per run of the Batch runtime;
- no other Dragon agents in that run.

To refuse a second configuration loudly, instead of having it silently ignored, this module
reads the private ``AgentRuntime._current`` and ``AgentRuntime._llm_factory``. Delete the
module once Dragon has U1 and U2.
"""

from __future__ import annotations

import functools
import importlib
import json
import threading
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from types import SimpleNamespace
from typing import Any

DEFAULT_FACTORY = "rhapsody.backends.agents._experimental:dragon_proxy_client"
FLEET_FACTORY = "rhapsody.backends.agents._experimental:fleet_chat_client"

# The name Dragon's structured-output schema is sent under in an OpenAI ``response_format``.
RESPONSE_SCHEMA_NAME = "agent_response"


# --------------------------------------------------------------------------- data


@dataclass(frozen=True)
class ModelClientConfig:
    """Which model client the agents of one Dragon Batch runtime use.

    Picklable; sent with every session.

    Args:
        factory: ``"package.module:attribute"`` of a callable ``(options, input_queue,
            max_requests) -> client``, where ``client`` has Dragon's client contract (``async
            chat(messages, tools=None, json_schema=None, continue_final_message=False,
            **kwargs) -> str`` and ``async shutdown()``). It must be importable on every node.
            Dragon passes an agent's ``chat_template_kwargs``, when its ``AgentSpec`` sets them,
            to ``chat()`` as a keyword on every call, so a client must send that keyword on.
        options: Picklable settings passed to the factory as its first argument.
    """

    factory: str = DEFAULT_FACTORY
    options: Mapping[str, Any] = field(default_factory=dict)

    def key(self) -> str:
        """A stable identity for this configuration, the same in every process."""
        return json.dumps([self.factory, self.options], sort_keys=True, default=repr)


@dataclass(frozen=True)
class TurnUsage:
    """Token usage of one turn, summed over its model calls.

    ``partial`` is True when a call ended without counts (it failed, was cancelled, or the
    server did not report them): the sums then undercount.
    """

    prompt_tokens: int = 0
    output_tokens: int = 0
    cached_prompt_tokens: int = 0
    model_calls: int = 0
    partial: bool = False


@dataclass(frozen=True)
class TurnRecord:
    """What one ``send(message)`` to :func:`client_agent_session` returns.

    ``session_ended`` is True when Dragon's own agent session has ended, on the turn where it
    ended and on every later one: the result then carries the error, and no later turn can run.
    """

    result: Any  # Dragon's TurnResult
    usage: TurnUsage | None
    session_ended: bool = False


# --------------------------------------------------------------------------- usage


class _Counts:
    __slots__ = ("prompt", "output", "cached", "calls", "partial")

    def __init__(self) -> None:
        self.prompt = self.output = self.cached = self.calls = 0
        self.partial = False


class UsageRecorder:
    """Tokens per agent for the turn in progress, in one process.

    Clients call :meth:`record` from the agent runtime's loop thread; the session calls
    :meth:`start_turn` and :meth:`end_turn` from its own thread. One agent's turns run one after
    another, so a turn owns its agent's entry. Memory is one entry per turn in progress.
    """

    _instance: UsageRecorder | None = None
    _instance_lock = threading.Lock()

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._turns: dict[str, _Counts] = {}

    @classmethod
    def get(cls) -> UsageRecorder:
        """This process's recorder."""
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    def start_turn(self, agent_id: str) -> None:
        with self._lock:
            self._turns[agent_id] = _Counts()

    def record(
        self,
        agent_id: str,
        prompt_tokens: int | None,
        output_tokens: int | None,
        cached_prompt_tokens: int | None,
    ) -> None:
        """Add one model call; a count the server did not report marks the turn partial."""
        with self._lock:
            counts = self._turns.get(agent_id)
            if counts is None:  # a call outside a turn: nothing to attach it to
                return
            counts.calls += 1
            if prompt_tokens is None or output_tokens is None:
                counts.partial = True
            counts.prompt += prompt_tokens or 0
            counts.output += output_tokens or 0
            counts.cached += cached_prompt_tokens or 0

    def mark_partial(self, agent_id: str) -> None:
        """Count a call that ended without counts (failed or cancelled)."""
        with self._lock:
            counts = self._turns.get(agent_id)
            if counts is not None:
                counts.calls += 1
                counts.partial = True

    def end_turn(self, agent_id: str) -> TurnUsage | None:
        with self._lock:
            counts = self._turns.pop(agent_id, None)
        if counts is None:
            return None
        return TurnUsage(counts.prompt, counts.output, counts.cached, counts.calls, counts.partial)


# --------------------------------------------------------------------------- Dragon seam


def _dragon() -> SimpleNamespace:
    """The Dragon pieces this module uses, imported on first use (tests replace this)."""
    from dragon.ai.agent.batch import AgentRuntime
    from dragon.ai.agent.batch import TurnResult
    from dragon.ai.agent.batch import agent_session
    from dragon.ai.agent.batch import current_agent
    from dragon.native.machine import current

    return SimpleNamespace(
        AgentRuntime=AgentRuntime,
        TurnResult=TurnResult,
        agent_session=agent_session,
        current_agent=current_agent,
        hostname=lambda: current().hostname,
    )


def _load(path: str) -> Any:
    """Resolve ``"package.module:attribute"``."""
    module_name, _, attr = path.partition(":")
    if not module_name or not attr:
        raise ValueError(f"expected 'package.module:attribute', got {path!r}")
    return getattr(importlib.import_module(module_name), attr)


def _current_agent_id() -> str | None:
    agent = _dragon().current_agent.get()
    return None if agent is None else agent.agent_id


# --------------------------------------------------------------------------- install + session

# Held across installing the client and Dragon's priming of the session (which acquires the
# process's AgentRuntime): the two must be atomic, or another configuration could install its
# factory between the check and the runtime's creation. It is not narrowed further: priming only
# takes a reference under Dragon's own AgentRuntime._class_lock, and the GIL serialises that pure
# Python anyway; the model and MCP clients are created on the first turn, outside this lock. This
# holds only while Dragon's agent_session does nothing slow before its first yield.
_INSTALL_LOCK = threading.Lock()
_factories_by_key: dict[str, Callable[[Any, int], Any]] = {}


def _factory_for(config: ModelClientConfig) -> Callable[[Any, int], Any]:
    """One factory object per configuration per process, so a runtime can be recognised."""
    key = config.key()
    factory = _factories_by_key.get(key)
    if factory is None:
        factory = functools.partial(_load(config.factory), dict(config.options))
        _factories_by_key[key] = factory
    return factory


def _install(config: ModelClientConfig) -> None:
    """Make this process's agent runtime use ``config``'s client, or refuse loudly.

    Dragon reads the factory only when it creates the runtime, and would ignore a later one without
    a message. So a runtime that already runs with another factory is refused.
    """
    runtime_cls = _dragon().AgentRuntime
    factory = _factory_for(config)
    current = getattr(runtime_cls, "_current", None)  # private: Dragon has no public way to ask
    if current is not None:
        if getattr(current, "_llm_factory", None) is not factory:
            raise RuntimeError(
                "this process's Dragon agent runtime already runs with another model client; "
                "one client configuration per Batch run, and no other Dragon agents in it"
            )
        return
    runtime_cls.set_factories(llm_factory=factory)


def client_agent_session(spec: Any, config: ModelClientConfig) -> Generator[Any, Any, None]:
    """Generator body of one agent's Dragon Batch runtime session: ``agent_session``, chosen client.

    Prime it with ``send(None)``; each later ``send(message)`` yields a :class:`TurnRecord`.

    An error while starting (a factory that cannot be loaded, another client already installed)
    raises at priming, so the caller sees the agent fail to start. After priming it never
    raises: a turn that cannot run yields a record whose result carries the error, and the
    session stays alive until it is closed. Once Dragon's own session has ended, every record has
    ``session_ended=True``.
    """
    dragon = _dragon()
    recorder = UsageRecorder.get()
    with _INSTALL_LOCK:
        _install(config)
        inner = dragon.agent_session(spec)
        inner.send(None)  # acquires the process's runtime, with the installed client
    turn = 0
    ended = False
    try:
        message = yield None
        while True:
            recorder.start_turn(spec.agent_id)
            try:
                result = inner.send(message)
            except Exception as exc:  # Dragon's session ended: report it on every later turn
                ended = True
                result = dragon.TurnResult(
                    spec.agent_id,
                    turn,
                    None,
                    f"{type(exc).__name__}: agent session ended: {exc}",
                    [],
                    0.0,
                )
            usage = recorder.end_turn(spec.agent_id)
            turn += 1
            message = yield TurnRecord(result, usage, ended)
    finally:
        inner.close()


def _template_kwargs(configured: Mapping[str, Any] | None, agent: Mapping[str, Any]) -> dict:
    """The chat template arguments of one call: the client configuration's, then the agent's.

    Dragon passes an agent's ``chat_template_kwargs`` (Dragon's ``AgentSpec`` field, set through
    ``DragonAgentOptions``) to the client's ``chat()`` on every call; its keys win.
    """
    return {**dict(configured or {}), **agent}


def placeholder_queues(hostnames: list[str]) -> dict[str, str]:
    """An ``inference_queues`` map for a client that does not read Dragon queues.

    Dragon refuses an empty map and a missing host, and treats ``None`` as missing, so every host of
    the Dragon Batch runtime gets a non-None placeholder.
    """
    return dict.fromkeys(hostnames, "unused-by-this-client")


# --------------------------------------------------------------------------- clients


class DragonProxyClient:
    """Dragon's ``DragonQueueLLMProxy``, asked for token usage on every call (U2 workaround)."""

    def __init__(
        self, proxy: Any, recorder: UsageRecorder, chat_kwargs: Mapping[str, Any] | None = None
    ):
        self._proxy = proxy
        self._recorder = recorder
        self._chat_kwargs = dict(chat_kwargs or {})

    async def chat(
        self, messages, tools=None, json_schema=None, continue_final_message=False, **kwargs
    ) -> str:
        agent_id = _current_agent_id()
        call_kwargs = {**self._chat_kwargs, **kwargs}
        if kwargs.get("chat_template_kwargs"):  # the agent's (Dragon passes them when set)
            call_kwargs["chat_template_kwargs"] = _template_kwargs(
                self._chat_kwargs.get("chat_template_kwargs"), kwargs["chat_template_kwargs"]
            )
        try:
            reply = await self._proxy.chat(
                messages,
                tools,
                json_schema,
                continue_final_message,
                return_usage=True,
                **call_kwargs,
            )
        except BaseException:
            if agent_id is not None:
                self._recorder.mark_partial(agent_id)
            raise
        if agent_id is not None:
            self._recorder.record(
                agent_id, reply.prompt_tokens, reply.output_tokens, reply.cached_prompt_tokens
            )
        return reply.text

    async def shutdown(self) -> None:
        await self._proxy.shutdown()


def dragon_proxy_client(
    options: Mapping[str, Any], input_queue: Any, max_requests: int
) -> DragonProxyClient:
    """Factory of the default client, built as Dragon's own default factory builds its proxy.

    ``options["chat_kwargs"]``, if given, goes to every call, for example
    ``{"chat_template_kwargs": {"enable_thinking": False}}``. An agent's own
    ``chat_template_kwargs`` (``DragonAgentOptions``) are merged into those, its keys winning.
    """
    from dragon.ai.inference.llm_proxy import DragonQueueLLMProxy

    proxy = DragonQueueLLMProxy(
        input_queue, max_concurrent_requests=max_requests, shared_replies=True
    )
    return DragonProxyClient(proxy, UsageRecorder.get(), options.get("chat_kwargs"))


class FleetChatClient:
    """A fleet of model servers behind Dragon's client contract (``chat() -> str``).

    ``fleet`` is anything with ``async ainvoke(agent_id, messages, *, tools=None, **kwargs)``
    that returns a reply with ``content``, ``tool_calls`` and ``usage`` (``prompt_tokens``,
    ``completion_tokens``, ``cached_tokens``), as Flowgentic's ``Fleet`` does.

    Dragon's agent loop asks for structured output: a JSON schema of tool requests and final
    answers, with its tools offered in the prompt. So the schema goes as an OpenAI
    ``response_format``, and the tools with ``tool_choice="none"``. An agent's
    ``chat_template_kwargs`` (``DragonAgentOptions``), which an OpenAI client takes no keyword
    for, go in ``extra_body["chat_template_kwargs"]``, where vLLM reads them, merged over the
    configuration's, the agent's keys winning. A call's ``extra_body`` replaces the one a
    Flowgentic transport holds itself, so vLLM fields every call needs go in
    ``request_kwargs["extra_body"]``; a call that needs none sends none.
    """

    def __init__(
        self, fleet: Any, recorder: UsageRecorder, request_kwargs: Mapping[str, Any] | None = None
    ):
        self._fleet = fleet
        self._recorder = recorder
        self._request_kwargs = dict(request_kwargs or {})

    async def chat(
        self, messages, tools=None, json_schema=None, continue_final_message=False, **kwargs
    ) -> str:
        agent_id = _current_agent_id()
        if agent_id is None:
            raise RuntimeError(
                "FleetChatClient.chat() called outside an agent turn: no agent id to route by"
            )
        # The agent's chat template arguments, which Dragon passes when its AgentSpec sets them.
        agent_template_kwargs = kwargs.pop("chat_template_kwargs", None)
        params = {**self._request_kwargs, **kwargs}
        if tools:
            params["tool_choice"] = "none"
        if json_schema is not None:
            params["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": RESPONSE_SCHEMA_NAME, "schema": json_schema},
            }
        extra_body = dict(params.get("extra_body") or {})  # vLLM's own request fields
        if agent_template_kwargs:
            extra_body["chat_template_kwargs"] = _template_kwargs(
                extra_body.get("chat_template_kwargs"), agent_template_kwargs
            )
        if continue_final_message:
            extra_body.update(continue_final_message=True, add_generation_prompt=False)
        if extra_body:
            params["extra_body"] = extra_body
        try:
            reply = await self._fleet.ainvoke(
                agent_id, list(messages), tools=list(tools) if tools else None, **params
            )
        except BaseException:
            self._recorder.mark_partial(agent_id)
            raise
        usage = getattr(reply, "usage", None)
        if usage is None:
            self._recorder.mark_partial(agent_id)
        else:
            self._recorder.record(
                agent_id,
                getattr(usage, "prompt_tokens", None),
                getattr(usage, "completion_tokens", None),
                getattr(usage, "cached_tokens", None),
            )
        content = getattr(reply, "content", "") or ""
        if not content and getattr(reply, "tool_calls", ()):
            raise ValueError(
                "the model server returned native tool calls instead of text; Dragon's agent loop "
                "needs its JSON schema in the text: start the server without automatic tool choice"
            )
        return content

    async def shutdown(self) -> None:
        for transport in list(getattr(self._fleet, "transports", None) or ()):
            aclose = getattr(transport, "aclose", None)
            if callable(aclose):
                await aclose()


def fleet_chat_client(
    options: Mapping[str, Any], input_queue: Any, max_requests: int
) -> FleetChatClient:
    """Factory of the fleet client: builds this process's fleet with its share of the caps.

    Options:
        builder: ``"package.module:attribute"`` of ``builder(process=(index, count), **kwargs)``
            returning the fleet; importable on every node.
        builder_kwargs: Picklable keyword arguments for the builder.
        hosts: The Dragon Batch runtime's hostnames, in the same order in every process; this
            process's index in it is the fleet's ``process`` index (one agent runtime per node).
        request_kwargs: Keyword arguments for every model call (sampling, ``extra_body``, ...).
    """
    builder = _load(options["builder"])
    hosts = list(options["hosts"])
    host = _dragon().hostname()
    if host not in hosts:
        raise LookupError(f"this node {host!r} is not among the fleet's hosts {hosts}")
    fleet = builder(
        process=(hosts.index(host), len(hosts)), **dict(options.get("builder_kwargs") or {})
    )
    return FleetChatClient(fleet, UsageRecorder.get(), options.get("request_kwargs"))
