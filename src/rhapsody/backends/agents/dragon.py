"""Dragon agent backend: Dragon agents whose turns are RHAPSODY tasks (experimental).

The first engine of the agent contract (:mod:`rhapsody.backends.agents.contract`). Each agent
(``dragon.ai.agent.batch``) is one generator session on the Dragon Batch runtime, opened on a
cloned handle of a :class:`~rhapsody.backends.execution.dragon.DragonExecutionBackend`'s Batch
runtime, so agents share the allocation with that backend's functions and MPI jobs. A turn is an
``AITask`` with ``agent_id`` set; its ``prompt`` is the one message sent to the agent.

The backend takes RHAPSODY's ``AgentSpec`` and returns RHAPSODY's ``TurnResult``. It builds
Dragon's own ``AgentSpec`` in the client when an agent starts, and only that spec goes to the Batch
runtime's workers. Settings only Dragon has go in :class:`DragonAgentOptions`. ``RuntimeOptions``
and ``MemoryConfig``, the types two of those settings take, are re-exported here from Dragon
(``None`` without Dragon's agent package).

See ``docs/execution/dragon-agents.md`` for the user guide.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import inspect
import itertools
import logging
import math
import os
import shutil
import time
from collections import deque
from collections.abc import Iterable
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from rhapsody.api.errors import BackendError
from rhapsody.api.errors import TaskExecutionError

from ..execution._batch_monitor import BatchMonitor
from ._experimental import DEFAULT_FACTORY
from ._experimental import FLEET_FACTORY
from ._experimental import ModelClientConfig
from ._experimental import TurnUsage
from ._experimental import client_agent_session
from ._experimental import placeholder_queues
from .config import AgentSpec
from .config import MCPServer
from .config import TurnResult
from .contract import USAGE_KEYS
from .contract import AgentBackend
from .contract import AgentState

try:
    import dragon.ai.agent.batch as _dragon_agents
    from dragon.ai.agent.batch import RuntimeOptions
    from dragon.ai.agent.config import MemoryConfig
except ImportError:  # pragma: no cover - environment without Dragon's agent package
    _dragon_agents = None
    RuntimeOptions = None
    MemoryConfig = None

__all__ = [
    "AgentState",
    "DragonAgentBackend",
    "DragonAgentOptions",
    "MemoryConfig",
    "RuntimeOptions",
]

logger = logging.getLogger(__name__)

_LIVE = (AgentState.STARTING, AgentState.ALIVE, AgentState.STOPPING)


@dataclasses.dataclass(frozen=True)
class DragonAgentOptions:
    """Settings of one agent that only Dragon has: ``AgentSpec.options`` on this backend.

    Each field maps to the field of the same name of Dragon's ``AgentSpec``. Picklable; specs
    may share one instance.

    Args:
        inference_queues: Hostname -> input queue of the inference pipeline on that node, for
            every host of the Dragon Batch runtime; ``None`` means the backend's
            :meth:`DragonAgentBackend.inference_queues`.
        pipeline: Name of the inference pipeline mapping; agents with one name share one model
            client per process, so a backend refuses an agent whose name is that of earlier agents
            with other inference queues.
        memory: Dragon's ``MemoryConfig``, a memory strategy applied within each turn.
        runtime: Dragon's ``RuntimeOptions`` for the agent runtime of the process; ``None`` means
            Dragon's defaults.
        max_history_messages: Most conversation messages kept between turns, the system prompt
            not counted; ``None`` keeps all.
        tool_context: A picklable value the agent's tools can read during its turns.
        reply_format_prompt: The text that tells the model Dragon's JSON reply format, added
            after the agent's role in its tool loop. ``""`` adds none, so the role must describe
            the format; ``None`` (not passed to Dragon) means Dragon's default.
        chat_template_kwargs: Arguments for the model's chat template, sent with every model call
            the agent makes, for example ``{"enable_thinking": False}``. ``None`` or an empty
            mapping sends none, and is not passed to Dragon.

    Only Dragon builds whose ``AgentSpec`` has ``reply_format_prompt`` and
    ``chat_template_kwargs`` take them; Dragon checks their values when the agent starts. An
    agent that sets one on a Dragon without it does not start: ``NotImplementedError``, contract
    decision D5.
    """

    inference_queues: Mapping[str, Any] | None = None
    pipeline: str = "default"
    memory: Any = None
    runtime: Any = None
    max_history_messages: int | None = None
    tool_context: Any = None
    reply_format_prompt: str | None = None
    chat_template_kwargs: Mapping[str, Any] | None = None


def _dragon_types() -> SimpleNamespace:
    """Dragon's ``AgentSpec`` and ``MCPServerConfig``, imported on use (tests replace this)."""
    from dragon.ai.agent.batch import AgentSpec as DragonAgentSpec
    from dragon.ai.agent.config import MCPServerConfig

    return SimpleNamespace(AgentSpec=DragonAgentSpec, MCPServerConfig=MCPServerConfig)


def _mcp_server_config(
    dragon: SimpleNamespace, server: MCPServer, turn_timeout: float | None
) -> Any:
    """Dragon's ``MCPServerConfig`` for ``server``, an MCP server of an agent with ``turn_timeout``.

    Dragon gives ``timeout`` to ``fastmcp.Client(timeout=...)``, which bounds every request on the
    connection with it: ``initialize``, the tool listing, and every tool call, since Dragon passes
    no timeout of its own to a call. So ``timeout=None`` becomes the agent's ``turn_timeout``: a
    tool call may take as long as its turn. With no ``turn_timeout`` either it stays ``None``,
    which fastmcp reads as no bound per request.
    """
    timeout = server.timeout if server.timeout is not None else turn_timeout
    return dragon.MCPServerConfig(
        url=server.url,
        alias=server.alias,
        token=server.token,
        max_retries=server.max_retries,
        retry_delay=server.retry_delay,
        timeout=timeout,
    )


class _Agent:
    """One agent's record; touched on the event loop only."""

    __slots__ = ("agent_id", "state", "session", "queue", "in_flight", "cause", "started", "stop")

    def __init__(self, agent_id: str) -> None:
        self.agent_id = agent_id
        self.state = AgentState.STARTING
        self.session: Any = None  # the BatchGenerator, until the session is closed
        self.queue: deque[str] = deque()  # uids of turns accepted, not yet sent
        self.in_flight: str | None = None  # monitor key of the priming or the turn in Dragon
        self.cause: str | None = None  # why it is DEAD
        self.started: asyncio.Future | None = None  # resolved with None or the start error
        self.stop: asyncio.Task | None = None  # the stop that closes it, once STOPPING


def _clone_batch(batch: Any) -> Any:
    """A new client handle of the same Dragon Batch runtime, as Dragon's own tests make one."""
    import cloudpickle  # a Dragon dependency; only needed when Dragon is

    return cloudpickle.loads(cloudpickle.dumps(batch))


def _client_dir_of(clone: Any) -> Path | None:
    """The cloned handle's own directory, ``runinfo/<run>/client-<id>``; None if task logs are
    off."""
    try:
        return Path(clone.log_dir()).parent
    except RuntimeError:  # task logs are off: no directory to remove
        return None


def _after_prompt(messages: Any, prompt: str) -> list[dict[str, Any]]:
    """A turn's messages without its prompt: ``TurnResult.new_messages`` start after it."""
    messages = list(messages)
    first = messages[0] if messages else None
    if isinstance(first, dict) and first.get("role") == "user" and first.get("content") == prompt:
        return messages[1:]
    return messages


def _usage(usage: TurnUsage | None) -> dict[str, Any] | None:
    """A turn's usage as the contract's ``usage`` dict (:data:`USAGE_KEYS`)."""
    if usage is None:
        return None
    return {key: getattr(usage, key) for key in USAGE_KEYS}


def _check_timeout(label: str, value: Any, *, allow_zero: bool = False) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{label} must be a finite number of seconds, got {value!r}")
    if value < 0 or (value == 0 and not allow_zero):
        raise ValueError(f"{label} must be {'>= 0' if allow_zero else '> 0'}, got {value!r}")


# DragonAgentOptions fields that only some Dragon builds' AgentSpec has. Each goes to Dragon only
# when set, so builds without it keep running the agents that leave it unset.
_OPTIONAL_DRAGON_FIELDS = ("chat_template_kwargs", "reply_format_prompt")


@functools.cache
def _keywords_of(spec_type: type) -> frozenset[str] | None:
    """The keywords Dragon's ``AgentSpec`` constructor takes, read once per type.

    None when it takes any keyword (``**kwargs``) or its signature cannot be read: then a field goes
    to Dragon, which decides.
    """
    try:
        parameters = inspect.signature(spec_type).parameters.values()
    except (TypeError, ValueError):
        return None
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters):
        return None
    return frozenset(p.name for p in parameters)


class DragonAgentBackend(AgentBackend):
    """Runs the turns of Dragon agents as RHAPSODY tasks (experimental).

    It implements the agent contract (:mod:`rhapsody.backends.agents.contract`): it takes
    RHAPSODY's ``AgentSpec``, with Dragon-only settings in :class:`DragonAgentOptions`, and a turn
    it ran returns RHAPSODY's ``TurnResult`` as ``return_value``. The backend clones the handle of
    the Dragon Batch runtime that ``execution_backend`` holds and registers itself as that
    backend's dependent, so the owner shuts it down before it closes its Batch runtime. Each agent
    is one Batch runtime generator session running :func:`~rhapsody.backends.agents._experimental.
    client_agent_session`, with its output sent to ``os.devnull``. A turn is an ``AITask`` with
    ``agent_id`` set and ``backend`` naming this backend.

    One turn per agent is in Dragon at a time: later turns of the same agent wait here, in submit
    order, and are sent when the previous one ends. Agents run in parallel with each other. So a
    stop runs no queued turn, and a session that dies fails its queued turns with its cause.

    A turn ends DONE when the agent answered, and FAILED (``task["exception"]`` set) when the
    turn reported an error, the agent's session ended, or the agent was stopped. A single turn
    cannot be cancelled: Dragon cancels whole sessions only, so :meth:`cancel_task` returns False
    and :meth:`stop_agents` is the way to end an agent.

    Construct it, then ``await`` it::

        llm = await DragonVllmInferenceBackend(
            model=ModelConfig(model_name=..., use_async_streaming=True),
            batching=BatchingConfig(enabled=False),
        )
        agents = await DragonAgentBackend(execution_backend=hpc, inference_backend=llm)
        failed = await agents.start_agents([AgentSpec(agent_id="analyst-0", role="...")])

    Args:
        name: The backend's name; turns name it in ``backend``.
        execution_backend: The ``DragonExecutionBackend`` whose Batch runtime the agents run on.
        inference_backend: With the default model client, the inference backend whose
            ``input_queue()`` the agents send their model calls to. It must accept single
            requests through ``input_queue()``. Use ``DragonVllmInferenceBackend`` in async
            streaming (``ModelConfig(use_async_streaming=True)`` with
            ``BatchingConfig(enabled=False)``): it runs the calls concurrently and cancels on the
            worker a call that ``turn_timeout`` ends. Dynamic batching
            (``BatchingConfig(batch_type='dynamic')``) also works but cannot cancel a call.
        model_client: Which model client the agents use; ``None`` means the default client,
            Dragon's queue proxy. With the fleet client, ``options["hosts"]`` defaults to the
            Batch runtime's hosts.
        io_bound: Run the sessions as Batch runtime ``io_bound`` generators (a running turn holds
            an I/O slot, not a core).
        start_timeout: Seconds :meth:`start_agents` waits for the agents to start; ``None``
            waits as long as it takes.
        stop_timeout: Default seconds :meth:`stop_agents` and :meth:`shutdown` let running turns
            finish.
        join_timeout: Seconds the cloned handle's ``join()`` may take at shutdown.

    Raises:
        TypeError: If ``execution_backend`` has no ``batch`` or no ``add_dependent()``.
        ValueError: If the default client has no ``inference_backend``, or a timeout is not a
            finite number > 0.
    """

    # Seconds shutdown() waits for the monitor thread to exit once told to stop.
    MONITOR_STOP_TIMEOUT_S = 5.0
    # start_agents() yields to the event loop after this many specs.
    _START_CHUNK = 1000

    @classmethod
    def is_available(cls) -> bool:
        """Return True if Dragon's agent package (``dragon.ai.agent.batch``) is importable."""
        return _dragon_agents is not None

    def __init__(
        self,
        name: str = "agents",
        *,
        execution_backend: Any,
        inference_backend: Any = None,
        model_client: ModelClientConfig | None = None,
        io_bound: bool = True,
        start_timeout: float | None = None,
        stop_timeout: float = 30.0,
        join_timeout: float = 30.0,
    ) -> None:
        super().__init__(name)
        if not hasattr(execution_backend, "batch") or not callable(
            getattr(execution_backend, "add_dependent", None)
        ):
            raise TypeError(
                "execution_backend must be a DragonExecutionBackend: it needs a .batch and "
                "add_dependent()"
            )
        config = model_client if model_client is not None else ModelClientConfig()
        if config.factory == DEFAULT_FACTORY and inference_backend is None:
            raise ValueError(
                "the default model client needs inference_backend: the agents send their model "
                "calls to its input_queue()"
            )
        if start_timeout is not None:
            _check_timeout("start_timeout", start_timeout)
        _check_timeout("stop_timeout", stop_timeout)
        _check_timeout("join_timeout", join_timeout)

        self._execution_backend = execution_backend
        self._inference_backend = inference_backend
        self._model_client = config
        self.io_bound = io_bound
        self.start_timeout = start_timeout
        self.stop_timeout = stop_timeout
        self.join_timeout = join_timeout

        self._state = "initialized"
        self._loop: asyncio.AbstractEventLoop | None = None
        self._batch: Any = None  # the cloned handle; kept even if its join fails
        self._client_dir: Path | None = None
        self._hosts: tuple[str, ...] = ()
        self._input_queue: Any = None
        # The inference_queues() map, made once and shared by every spec that has no map of its
        # own: one map per backend, not one per agent.
        self._default_queues: dict[str, Any] | None = None
        self._monitor: BatchMonitor | None = None
        self._join_failed = False
        # pipeline -> the inference queues of its first agent. Dragon keeps one model client per
        # (pipeline, host) in each process for as long as the process runs any agent, made from
        # the first agent's queue; the backend cannot know when that ends, so it keeps the map.
        self._pipelines: dict[str, dict[str, Any]] = {}
        # Set while _async_init runs, done when it has ended: shutdown() waits for it.
        self._starting: asyncio.Future | None = None
        # Set-ups being undone (a monitor stopped, a clone joined), run to their end even if their
        # caller is cancelled: shutdown() waits for them.
        self._undoing: set[asyncio.Task] = set()
        # shutdown()'s teardown, shielded from its callers: a cancelled call leaves it running,
        # and every later call waits for it.
        self._teardown: asyncio.Task | None = None

        self._agents: dict[str, _Agent] = {}
        # uid -> (task, agent) for every turn accepted and not yet ended (queued or in Dragon).
        self._turns: dict[str, tuple[dict, _Agent]] = {}
        # Monitor key -> (agent, uid); uid None is a priming. Keys are never reused, so a late
        # completion of an abandoned turn cannot be taken for a new turn with the same uid.
        self._in_flight: dict[str, tuple[_Agent, str | None]] = {}
        self._keys = itertools.count()
        # One (agents still in flight, event) per stop waiting for its running turns.
        self._stop_waits: list[tuple[set, asyncio.Event]] = []
        # Background closes of dead agents' sessions; shutdown() awaits them.
        self._closers: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ construction

    def __await__(self):
        return self._async_init().__await__()

    async def _async_init(self) -> DragonAgentBackend:
        """Clone the Dragon Batch runtime's handle, find its hosts, set up the client and monitor.

        A :meth:`shutdown` of this backend or of its execution backend while this runs makes the
        set-up undo itself and raise; this backend's shutdown waits for that. If the caller is
        cancelled while the handle is cloned, the clone, once made, is joined. A second ``await``
        while one runs waits for it, then acts as if it came after it.

        The backend registers with its execution backend before it clones, so that backend's
        shutdown waits for the set-up too. A set-up that fails leaves it registered: the execution
        backend's shutdown then shuts it down, at no cost. A clone made for a set-up whose caller
        was cancelled is joined by :meth:`shutdown`; a program that ends without calling it, as
        ``asyncio.run()`` does when it cancels what is left, leaves that clone for the runtime.

        Raises:
            BackendError: If any step fails, or either backend was shut down meanwhile; the clone
                is then joined.
        """
        while self._starting is not None:  # another await of this backend is setting it up
            await asyncio.shield(self._starting)
        if self._state != "initialized":
            return self
        starting = self._starting = asyncio.get_running_loop().create_future()
        try:
            await self._set_up()
        finally:
            self._starting = None
            if not starting.done():
                starting.set_result(None)
        return self

    async def _owner_state(self) -> str:
        try:
            state = self._execution_backend.state()
            if inspect.isawaitable(state):
                state = await state
        except Exception as exc:
            raise BackendError(
                self.name, f"cannot read the execution backend's state: {exc}"
            ) from exc
        return str(state).lower()

    async def _set_up(self) -> None:
        owner = self._execution_backend
        owner_state = await self._owner_state()
        if owner_state in ("shutdown", "shutting_down"):
            raise BackendError(self.name, f"execution backend is {owner_state}")
        self._check_not_shut_down()
        # Registered before the clone, with no await since the checks: the owner's shutdown then
        # waits for this backend's, which waits for the set-up, so the clone joins before the
        # owner closes its Batch.
        owner.add_dependent(self)

        loop = asyncio.get_running_loop()
        cloning = asyncio.ensure_future(asyncio.to_thread(_clone_batch, owner.batch))
        try:
            clone = await asyncio.shield(cloning)
        except asyncio.CancelledError:
            # The cloning thread cannot be stopped: join the handle it makes, once it has.
            self._undo(self._join_late_clone(cloning))
            raise
        except Exception as exc:
            raise BackendError(self.name, f"cannot clone the Batch handle: {exc}") from exc
        try:
            owner_state = await self._owner_state()
        except BaseException:  # cancelled, or no state: the clone still has to be joined
            self._undo(self._dispose(clone))
            raise
        if self._state != "initialized" or owner_state in ("shutdown", "shutting_down"):
            # This backend or its owner was shut down while the handle was cloned.
            await asyncio.shield(self._undo(self._dispose(clone)))
            self._check_not_shut_down()
            raise BackendError(self.name, f"execution backend is {owner_state}")

        monitor: BatchMonitor | None = None
        try:
            self._client_dir = _client_dir_of(clone)
            topology = clone.topology()
            pool_hosts = (host for pool in topology.pool_hostnames for host in pool)
            hosts = tuple(
                sorted({topology.scheduler_hostname, *topology.manager_hostnames, *pool_hosts})
            )
            config = self._model_client
            if config.factory == DEFAULT_FACTORY:
                self._input_queue = self._inference_backend.input_queue()
            elif config.factory == FLEET_FACTORY and "hosts" not in config.options:
                self._model_client = dataclasses.replace(
                    config, options={**config.options, "hosts": list(hosts)}
                )
            monitor = BatchMonitor(
                clone,
                logger,
                thread_name=f"dragon_agent_monitor_{self.name}",
                report_cancel_errors=True,
            )
            monitor.start(loop, self._deliver, self._deliver_cancelled)
        except Exception as exc:
            await asyncio.shield(self._undo(self._dispose(clone, monitor)))
            raise BackendError(self.name, f"{type(exc).__name__}: {exc}") from exc

        self._loop = loop
        self._batch = clone
        self._hosts = hosts
        self._monitor = monitor
        self._state = "running"
        logger.info(f"Agent backend {self.name!r} running on {len(hosts)} host(s)")

    def _check_not_shut_down(self) -> None:
        """Raise if :meth:`shutdown` ran while :meth:`_async_init` waited."""
        if self._state != "initialized":
            raise BackendError(self.name, "agent backend was shut down while it started")

    def _undo(self, undoing: Any) -> asyncio.Task:
        """Run ``undoing`` to its end even if its caller is cancelled; :meth:`shutdown` waits."""
        task = asyncio.ensure_future(undoing)
        self._undoing.add(task)
        task.add_done_callback(self._undoing.discard)
        return task

    async def _join_late_clone(self, cloning: asyncio.Future) -> None:
        """Join the handle that a cancelled :meth:`_async_init` was cloning, once it is made."""
        try:
            clone = await cloning
        except Exception:  # no handle was made: nothing to join
            return
        await self._dispose(clone)

    async def _dispose(self, clone: Any, monitor: BatchMonitor | None = None) -> None:
        """Undo a set-up that cannot finish: stop its monitor, then join its clone."""
        if monitor is not None:
            await monitor.stop(time.monotonic(), busy=lambda: False)
        await asyncio.to_thread(self._join_after_failed_init, clone)

    async def _settle_set_ups(self) -> None:
        """Wait until no set-up runs and none is being undone."""
        while self._starting is not None or self._undoing:
            waiting = [asyncio.shield(task) for task in self._undoing]
            if self._starting is not None:
                waiting.append(asyncio.shield(self._starting))
            await asyncio.gather(*waiting, return_exceptions=True)

    def _join_after_failed_init(self, clone: Any) -> None:
        try:
            client_dir = _client_dir_of(clone)
        except Exception:  # the join matters more than the directory
            client_dir = None
        try:
            clone.join(timeout=self.join_timeout)
        except Exception as exc:
            logger.warning(f"Agent backend {self.name!r}: cloned Batch handle did not join: {exc}")
        if client_dir is not None:
            shutil.rmtree(client_dir, ignore_errors=True)

    # ------------------------------------------------------------------ public API

    @property
    def hosts(self) -> tuple[str, ...]:
        """The Dragon Batch runtime's hostnames, sorted; agents need an inference queue for each."""
        return self._hosts

    @property
    def model_client(self) -> ModelClientConfig:
        """The model client configuration the agents' sessions use."""
        return self._model_client

    @property
    def agents(self) -> dict[str, AgentState]:
        """A copy of every agent's state; DEAD and STOPPED agents stay until shutdown."""
        return {agent_id: agent.state for agent_id, agent in self._agents.items()}

    def agent_state(self, agent_id: str) -> AgentState | None:
        """The agent's state, or None if no agent has that id."""
        agent = self._agents.get(agent_id)
        return None if agent is None else agent.state

    def inference_queues(self) -> dict[str, Any]:
        """The default ``DragonAgentOptions.inference_queues``: one entry per host.

        With the default client, every host of the Dragon Batch runtime gets the inference backend's
        ``input_queue()``; Dragon's queues can be reached from every node. With any other client,
        every host gets a placeholder the client does not read.
        """
        if self._model_client.factory == DEFAULT_FACTORY:
            return dict.fromkeys(self._hosts, self._input_queue)
        return placeholder_queues(list(self._hosts))

    async def start_agents(self, specs: Iterable[AgentSpec]) -> dict[str, BaseException]:
        """Start one session per spec and wait until each has started or failed.

        Each spec is mapped to Dragon's ``AgentSpec`` here, in the client. An agent fails to
        start when:

        - its id belongs to an agent that is not DEAD or STOPPED (``ValueError``);
        - its ``options`` is neither ``None`` nor a :class:`DragonAgentOptions` (``TypeError``);
        - it has ``initial_messages``, which Dragon cannot take yet (``NotImplementedError``, D5);
        - it sets ``reply_format_prompt`` or ``chat_template_kwargs`` and the installed Dragon's
          ``AgentSpec`` has no such field (``NotImplementedError``, D5);
        - its inference queues miss a host of the Dragon Batch runtime (``LookupError``);
        - its ``DragonAgentOptions.pipeline`` names a pipeline whose first agent on this backend
          had other inference queues, and the model client reads the queues (``ValueError``):
          Dragon would give it that agent's model client;
        - Dragon's ``AgentSpec`` refuses a value (``ValueError`` or ``TypeError``), Dragon
          refuses the session, or the session raises while starting;
        - the backend began to shut down before its session was opened (``RuntimeError``);
        - it has not started within ``start_timeout`` (``TimeoutError``; it is then stopped).

        A DEAD or STOPPED agent's id may start again.

        Args:
            specs: The ``AgentSpec`` of each agent.

        Returns:
            ``{agent_id: exception}`` for each agent that did not start; empty if all started.

        Raises:
            RuntimeError: If the backend is not running.
            TypeError: If a spec is not an ``AgentSpec``; then no agent is started.
            ValueError: If two specs share an ``agent_id``; then no agent is started.
        """
        if self._state != "running":
            raise RuntimeError(
                f"start_agents needs a running backend; {self.name!r} is {self._state}"
            )
        specs = self._check_specs(specs)

        failures: dict[str, BaseException] = {}
        starting: list[_Agent] = []
        refused: list[str] = []  # not opened: a shutdown began while this call yielded
        for count, spec in enumerate(specs, 1):
            if self._state != "running":
                refused = [later.agent_id for later in specs[count - 1 :]]
                break
            try:
                starting.append(self._start_one(spec))
            except Exception as exc:
                failures[spec.agent_id] = exc
            if count % self._START_CHUNK == 0:
                await asyncio.sleep(0)

        if starting:
            await asyncio.wait([agent.started for agent in starting], timeout=self.start_timeout)
            late = []
            for agent in starting:
                if agent.started.done():
                    error = agent.started.result()
                    if error is not None:
                        failures[agent.agent_id] = error
                else:
                    failures[agent.agent_id] = TimeoutError(
                        f"agent {agent.agent_id!r} did not start within {self.start_timeout} s"
                    )
                    late.append(agent)
            if late:
                await self._stop(late, self.stop_timeout)

        for agent_id, error in failures.items():
            logger.error(
                f"Agent {agent_id!r} on backend {self.name!r} did not start: "
                f"{type(error).__name__}: {error}"
            )
        if refused:
            reason = f"agent backend {self.name!r} began to shut down before they were opened"
            logger.warning(f"{len(refused)} agent(s) not started: {reason}")
            failures.update((agent_id, RuntimeError(reason)) for agent_id in refused)
        return failures

    async def stop_agents(
        self, agent_ids: Iterable[str] | None = None, timeout: float | None = None
    ) -> dict[str, BaseException]:
        """Stop agents; every turn they hold ends DONE or FAILED by the deadline.

        Their queued turns end FAILED ("agent stopped") at once. A turn already in Dragon may
        finish until ``timeout``; at the deadline it ends FAILED ("agent stopped") and its late
        result is ignored. Then each session is closed, within what is left of the timeout. A
        session still running a turn stays open in Dragon until that turn ends (bounded by
        ``AgentSpec.turn_timeout``); joining the cloned handle of the Dragon Batch runtime at
        shutdown closes it. A DEAD agent stays DEAD. An agent another stop is closing is waited
        for until ``timeout``, and reported with a ``TimeoutError`` if that stop is still running.
        A caller cancelled while it waits leaves the stop running to the end.

        Args:
            agent_ids: The agents to stop; ``None`` stops all.
            timeout: Seconds running turns may take; ``None`` means ``stop_timeout``.

        Returns:
            ``{agent_id: exception}`` for each agent whose session could not be closed.

        Raises:
            ValueError: If an id names no agent, or ``timeout`` is negative or not finite.
        """
        if timeout is None:
            timeout = self.stop_timeout
        _check_timeout("timeout", timeout, allow_zero=True)
        if agent_ids is None:
            selected = list(self._agents.values())
        else:
            ids = list(dict.fromkeys(agent_ids))
            unknown = [i for i in ids if i not in self._agents]
            if unknown:
                raise ValueError(f"no agents {unknown} on backend {self.name!r}")
            selected = [self._agents[i] for i in ids]
        return await self._stop(selected, timeout)

    # ------------------------------------------------------------------ BaseBackend

    async def submit_tasks(self, tasks: list[dict]) -> None:
        """Accept turns; a refused one is reported FAILED at once, with the reason.

        A turn is refused when the backend is not running, it has no ``agent_id``, its uid is a
        turn still queued or running here, its ``prompt`` is not one string, or its agent is
        unknown, DEAD or stopped. An accepted turn is reported RUNNING and waits for its agent's
        previous turn to end.

        Args:
            tasks: Turns (``AITask`` with ``agent_id``, or task dicts with the same keys).
        """
        for task in tasks:
            try:
                self._accept(task)
            except (BackendError, TaskExecutionError) as exc:
                logger.debug(f"Agent backend {self.name!r} refused task {task.get('uid')}: {exc}")
                task["exception"] = exc
                self._callback_func(task, "FAILED")

    async def cancel_task(self, uid: str) -> bool:
        """Always return False: Dragon cancels a whole agent session, never one turn.

        Args:
            uid: The turn's uid; the turn goes on, and the refusal is logged.
        """
        entry = self._turns.get(uid)
        if entry is None:
            logger.debug(f"cancel_task({uid!r}): no such turn on agent backend {self.name!r}")
            return False
        agent_id = entry[1].agent_id
        logger.warning(
            f"turn {uid} of agent {agent_id!r} cannot be cancelled: Dragon cancels only a whole "
            f"session; use stop_agents([{agent_id!r}]); a running turn is bounded by "
            "AgentSpec.turn_timeout"
        )
        return False

    async def shutdown(self) -> None:
        """Stop every agent, then detach the cloned handle; a call after it ended returns at once.

        Every turn ends DONE or FAILED within ``stop_timeout``. The cloned handle of the Dragon
        Batch runtime is then joined, which only detaches it while the execution backend's handle is
        attached. If the join fails, the handle is kept and the failure logged: the handle is never
        terminated, which would end the Batch runtime for every client.

        The teardown runs on its own: a caller cancelled while it waits leaves it running, and a
        later call waits for it to end; once it has ended, a call returns at once, even if it
        failed (its error is logged, and raised to the callers that waited for it). A shutdown
        while ``await`` sets the backend up waits for the set-up to undo itself.
        """
        if self._teardown is None:
            # The state changes now, before any await, so nothing starts or is accepted after this.
            was_running = self._state != "initialized"
            self._state = "shutting_down"
            self._teardown = asyncio.ensure_future(self._shut_down(was_running))
            self._teardown.add_done_callback(self._teardown_ended)
        elif self._teardown.done():
            return
        await asyncio.shield(self._teardown)

    def _teardown_ended(self, teardown: asyncio.Task) -> None:
        error = None if teardown.cancelled() else teardown.exception()
        if error is not None:
            logger.error(
                f"Agent backend {self.name!r}: shutdown failed: {type(error).__name__}: {error}"
            )

    async def _shut_down(self, was_running: bool) -> None:
        try:
            if was_running:
                await self._tear_down()
        finally:
            try:
                await self._settle_set_ups()  # a set-up may still run, or one be undone
            finally:
                self._state = "shutdown"  # ended even if a step failed; its callers get the error

    async def _tear_down(self) -> None:
        not_closed = await self._stop(list(self._agents.values()), self.stop_timeout)
        if self._closers:
            await asyncio.gather(*list(self._closers), return_exceptions=True)
        for uid in list(self._turns):  # none is expected: every agent is stopped or dead
            self._fail_turn(uid, "agent backend shut down")
        await self._monitor.stop(
            time.monotonic(), busy=lambda: False, join_timeout=self.MONITOR_STOP_TIMEOUT_S
        )
        await asyncio.to_thread(self._close_clone)
        logger.info(
            f"Agent backend {self.name!r} shut down: {len(self._agents)} agent(s), "
            f"{len(not_closed)} session(s) left for the Batch to close"
            + (", clone did not join" if self._join_failed else "")
        )

    def _close_clone(self) -> None:
        """Join the cloned handle and remove its log directory; runs in a worker thread."""
        try:
            try:
                self._batch.join(timeout=self.join_timeout)
            except Exception as exc:
                self._join_failed = True
                logger.warning(
                    f"Agent backend {self.name!r}: cloned Batch handle did not join ({exc}); "
                    "keeping it, never terminating it (that would end the shared runtime)"
                )
        finally:
            if self._client_dir is not None:
                shutil.rmtree(self._client_dir, ignore_errors=True)

    def state(self) -> str:
        """One of ``"initialized"``, ``"running"``, ``"shutting_down"``, ``"shutdown"``."""
        return self._state

    # ------------------------------------------------------------------ start

    def _to_dragon_spec(self, spec: AgentSpec) -> Any:
        """Dragon's ``AgentSpec`` for ``spec``; raise, for this agent, what Dragon cannot take."""
        agent_id = spec.agent_id
        options = spec.options if spec.options is not None else DragonAgentOptions()
        if not isinstance(options, DragonAgentOptions):
            raise TypeError(
                f"agent {agent_id!r}: AgentSpec.options must be DragonAgentOptions or None on a "
                f"DragonAgentBackend, got {type(options).__name__}"
            )
        if spec.initial_messages:
            raise NotImplementedError(
                f"agent {agent_id!r}: DragonAgentBackend cannot start an agent from "
                "initial_messages yet: Dragon's AgentSpec takes no starting history (upstream "
                "request U11). A backend refuses what it cannot honour (contract decision D5)."
            )
        queues = options.inference_queues
        if queues is None:
            if self._default_queues is None:
                self._default_queues = self.inference_queues()
            queues = self._default_queues
        missing = [host for host in self._hosts if queues.get(host) is None]
        if missing:
            raise LookupError(f"agent {agent_id!r} has no inference queue for hosts {missing}")

        dragon = _dragon_types()
        kwargs: dict[str, Any] = {}
        if options.runtime is not None:  # else Dragon's own default RuntimeOptions()
            kwargs["runtime"] = options.runtime
        template_kwargs = options.chat_template_kwargs
        if isinstance(template_kwargs, Mapping):  # a plain dict of its own; {} sends none
            template_kwargs = dict(template_kwargs) or None
        if template_kwargs is not None:  # another type goes on, for Dragon's check to refuse
            kwargs["chat_template_kwargs"] = template_kwargs
        if options.reply_format_prompt is not None:  # "" too: no reply-format prompt at all
            kwargs["reply_format_prompt"] = options.reply_format_prompt
        optional = [name for name in _OPTIONAL_DRAGON_FIELDS if name in kwargs]
        takes = _keywords_of(dragon.AgentSpec) if optional else None  # None: takes any
        unknown = [name for name in optional if takes is not None and name not in takes]
        if unknown:
            one = len(unknown) == 1
            raise NotImplementedError(
                f"agent {agent_id!r}: DragonAgentOptions sets {' and '.join(unknown)}, which the "
                f"installed Dragon's AgentSpec does not take: leave {'it' if one else 'them'} "
                f"None, or install a Dragon whose AgentSpec has {'that field' if one else 'them'}. "
                "A backend refuses what it cannot honour (contract decision D5)."
            )
        return dragon.AgentSpec(
            agent_id=agent_id,
            inference_queues=queues,
            role=spec.role,
            tools=spec.tools,
            mcp_servers=[
                _mcp_server_config(dragon, server, spec.turn_timeout) for server in spec.mcp_servers
            ],
            pipeline=options.pipeline,
            max_tool_call_iterations=spec.max_tool_call_iterations,
            memory=options.memory,
            max_history_messages=options.max_history_messages,
            turn_timeout=spec.turn_timeout,
            tool_context=options.tool_context,
            **kwargs,
        )

    def _check_pipeline(self, agent_id: str, pipeline: str, queues: Mapping[str, Any]) -> None:
        """Refuse a pipeline whose first agent on this backend had other inference queues.

        Only the fleet client is exempt: it reads no queue (it routes each call by agent), so any
        queues will do. Any other client, a custom one included, is checked as the default one.
        """
        theirs = self._pipelines.get(pipeline)
        if theirs is None or self._model_client.factory == FLEET_FACTORY:
            return
        differ = [host for host in self._hosts if queues[host] is not theirs[host]]
        if differ:
            raise ValueError(
                f"agent {agent_id!r}: pipeline {pipeline!r} has other inference queues for hosts "
                f"{differ} on backend {self.name!r}; Dragon keeps one model client per pipeline "
                "and host in each process, made from the first agent's queue, so this agent would "
                "send its calls there: give it a new DragonAgentOptions.pipeline"
            )

    def _start_one(self, spec: AgentSpec) -> _Agent:
        """Open one agent's session and send its priming; raise if it cannot."""
        agent_id = spec.agent_id
        old = self._agents.get(agent_id)
        if old is not None and old.state in _LIVE:
            raise ValueError(f"duplicate agent_id {agent_id!r}: that agent is {old.state.value}")
        dragon_spec = self._to_dragon_spec(spec)
        pipeline, queues = dragon_spec.pipeline, dragon_spec.inference_queues
        self._check_pipeline(agent_id, pipeline, queues)

        agent = _Agent(agent_id)
        self._agents[agent_id] = agent  # replaces a DEAD or STOPPED record
        try:
            session = self._batch.options(
                name=f"agent:{agent_id}",
                io_bound=self.io_bound,
                stdout=os.devnull,
                stderr=os.devnull,
            ).generator(client_agent_session, dragon_spec, self._model_client)
            priming = session.send(None)
        except Exception as exc:
            agent.state = AgentState.DEAD
            agent.cause = f"did not start: {type(exc).__name__}: {exc}"
            raise
        self._pipelines.setdefault(pipeline, dict(queues))
        agent.session = session
        agent.started = self._loop.create_future()
        key = f"{self.name}:prime:{agent_id}:{next(self._keys)}"
        agent.in_flight = key
        self._in_flight[key] = (agent, None)
        self._monitor.register(priming, key, read_logs=False)
        return agent

    def _primed(self, agent: _Agent, error: BaseException | None) -> None:
        if error is None:
            if agent.state is AgentState.STARTING:
                agent.state = AgentState.ALIVE
        elif agent.state in (AgentState.STARTING, AgentState.STOPPING):
            text = f"{type(error).__name__}: {error}"
            self._agent_died(
                agent, f"did not start: {text}", f"agent {agent.agent_id!r} did not start: {text}"
            )
        if agent.started is not None and not agent.started.done():
            agent.started.set_result(error)

    # ------------------------------------------------------------------ turns

    def _accept(self, task: dict) -> None:
        uid = task["uid"]
        if self._state != "running":
            reason = {"initialized": "not started (await it first)"}.get(
                self._state, self._state.replace("_", " ")
            )
            raise BackendError(self.name, f"agent backend is {reason}")
        agent_id = task.get("agent_id")
        if agent_id is None:
            raise TaskExecutionError(
                uid, "DragonAgentBackend runs turns of agents only: set agent_id"
            )
        if uid in self._turns:
            raise TaskExecutionError(uid, "duplicate uid: a turn with this uid is still running")
        if task.get("tool_results") is not None:
            raise TaskExecutionError(
                uid,
                "no agent on the Dragon backend waits for tool results: Dragon runs an agent's "
                "tools inside its turn and never suspends one (contract D3)",
            )
        if not isinstance(task.get("prompt"), str):
            raise TaskExecutionError(uid, "a turn takes one string prompt")
        agent = self._agents.get(agent_id)
        if agent is None:
            raise TaskExecutionError(uid, f"no agent {agent_id!r} on backend {self.name!r}")
        if agent.state is AgentState.DEAD:
            raise TaskExecutionError(uid, f"agent {agent_id!r} is dead: {agent.cause}")
        if agent.state in (AgentState.STOPPING, AgentState.STOPPED):
            raise TaskExecutionError(uid, f"agent {agent_id!r} is stopped")

        self._turns[uid] = (task, agent)
        self._callback_func(task, "RUNNING")
        agent.queue.append(uid)
        self._send_next(agent)

    def _send_next(self, agent: _Agent) -> None:
        """Send the agent's next queued turn, if it is ALIVE and has none in Dragon."""
        if agent.state is not AgentState.ALIVE or agent.in_flight is not None or not agent.queue:
            return
        uid = agent.queue.popleft()
        task = self._turns[uid][0]
        try:
            invocation = agent.session.send(task["prompt"])
        except StopIteration:
            reason = getattr(agent.session, "_terminal_reason", None) or "closed"
            message = f"agent {agent.agent_id!r} session ended: {reason}"
            self._fail_turn(uid, message)
            self._agent_died(agent, f"session ended: {reason}", message)
            return
        except Exception as exc:
            message = f"agent {agent.agent_id!r}: cannot submit turn: {exc}"
            self._fail_turn(uid, message, exc)
            self._agent_died(agent, f"cannot submit turn: {exc}", message, exc)
            return
        key = f"{self.name}:turn:{next(self._keys)}"
        agent.in_flight = key
        self._in_flight[key] = (agent, uid)
        self._monitor.register(invocation, key, read_logs=False)

    def _turn_ended(
        self, agent: _Agent, uid: str, result: Any, traceback: str | None, raised: bool
    ) -> None:
        entry = self._turns.get(uid)
        if entry is None:
            return
        task = entry[0]
        if raised:
            text = (
                "closed"
                if isinstance(result, StopIteration)
                else f"{type(result).__name__}: {result}"
            )
            message = f"agent {agent.agent_id!r} session ended: {text}"
            error = TaskExecutionError(uid, message)
            error.__cause__ = result
            task["exception"] = error
            task["stderr"] = traceback or message
            del self._turns[uid]
            self._callback_func(task, "FAILED")
            if agent.state in (AgentState.ALIVE, AgentState.STOPPING):
                self._agent_died(agent, f"session ended: {text}", message, result)
            return

        # Build the whole result first: a result of another shape raises here, with the turn still
        # tracked, and _deliver then fails it.
        dragon_result = result.result
        turn_result = TurnResult(
            agent_id=agent.agent_id,
            turn=dragon_result.turn,
            answer=dragon_result.answer,
            error=dragon_result.error,
            new_messages=_after_prompt(dragon_result.new_messages, task["prompt"]),
            elapsed=dragon_result.elapsed,
            usage=_usage(result.usage),
            session_ended=result.session_ended,
        )
        turn_error = turn_result.error
        del self._turns[uid]
        task["return_value"] = turn_result
        task["response"] = turn_result.answer
        task["usage"] = turn_result.usage
        if turn_error is None:
            self._callback_func(task, "DONE")
            return
        task["exception"] = TaskExecutionError(uid, turn_error)
        task["stderr"] = turn_error
        self._callback_func(task, "FAILED")
        if turn_result.session_ended and agent.state is AgentState.ALIVE:
            self._agent_died(
                agent,
                f"session ended: {turn_error}",
                f"agent {agent.agent_id!r} session ended: {turn_error}",
            )

    def _fail_turn(self, uid: str, message: str, cause: BaseException | None = None) -> None:
        """End a turn FAILED with ``TaskExecutionError(uid, message)``; no-op if it ended."""
        entry = self._turns.pop(uid, None)
        if entry is None:
            return
        task = entry[0]
        error = TaskExecutionError(uid, message)
        error.__cause__ = cause
        task["exception"] = error
        task["stderr"] = message
        self._callback_func(task, "FAILED")

    def _agent_died(
        self, agent: _Agent, cause: str, message: str, error: BaseException | None = None
    ) -> None:
        """Mark the agent DEAD, fail its queued turns with ``message``, close its session."""
        agent.state = AgentState.DEAD
        agent.cause = cause
        queued = list(agent.queue)
        agent.queue.clear()
        for uid in queued:
            self._fail_turn(uid, message, error)
        logger.error(
            f"Agent {agent.agent_id!r} on backend {self.name!r} is dead ({cause}); "
            f"{len(queued)} queued turn(s) failed"
        )
        session, agent.session = agent.session, None
        if session is not None:
            closer = self._loop.create_task(self._close_dead_session(agent.agent_id, session))
            self._closers.add(closer)
            closer.add_done_callback(self._closers.discard)

    async def _close_dead_session(self, agent_id: str, session: Any) -> None:
        """Close a dead agent's session off the loop (a no-op if Dragon has closed it)."""
        try:
            await asyncio.to_thread(session.cancel, self.stop_timeout)
        except Exception as exc:
            logger.warning(
                f"Session of dead agent {agent_id!r} did not close ({type(exc).__name__}: {exc}); "
                "the Batch handle's join closes it"
            )

    # ------------------------------------------------------------------ monitor deliveries

    def _deliver(self, completions: list) -> None:
        """Completions of primings and turns; runs on the event loop."""
        for key, result, traceback, raised, _stdout, _stderr in completions:
            entry = self._in_flight.pop(key, None)
            if entry is None:
                continue  # abandoned at a stop deadline: already FAILED
            agent, uid = entry
            agent.in_flight = None
            try:
                if uid is None:
                    self._primed(agent, result if raised else None)
                else:
                    self._turn_ended(agent, uid, result, traceback, raised)
            except Exception as exc:
                logger.exception(f"Agent backend {self.name!r}: cannot map the result of {key}")
                if uid is not None:
                    self._fail_turn(uid, f"cannot read the turn's result: {exc}", exc)
            self._in_flight_ended(agent)

    def _deliver_cancelled(self, cancelled: list) -> None:
        """Invocations Dragon cancelled (their session was closed); runs on the event loop."""
        for key, error in cancelled:
            entry = self._in_flight.pop(key, None)
            if entry is None:
                continue
            agent, uid = entry
            agent.in_flight = None
            text = str(error) or "session cancelled"
            if uid is None:
                self._primed(agent, error)
            elif agent.state is AgentState.STOPPING:
                self._fail_turn(uid, "agent stopped", error)
            else:
                message = f"agent {agent.agent_id!r} session ended: {text}"
                self._fail_turn(uid, message, error)
                if agent.state is AgentState.ALIVE:
                    self._agent_died(agent, f"session ended: {text}", message, error)
            self._in_flight_ended(agent)

    def _in_flight_ended(self, agent: _Agent) -> None:
        if agent.state is AgentState.ALIVE:
            self._send_next(agent)
            return
        for waiting, event in self._stop_waits:
            waiting.discard(agent)
            if not waiting:
                event.set()

    # ------------------------------------------------------------------ stop

    async def _stop(self, selected: list[_Agent], timeout: float) -> dict[str, BaseException]:
        """Stop ``selected``; an agent another stop is closing is waited for, until the deadline.

        The agents this call owns are closed by a task of their own: a caller cancelled while it
        waits leaves that task running to the end, so no agent stays STOPPING with its session
        open, and later stops and shutdown wait for it.
        """
        deadline = time.monotonic() + timeout
        under_way = {
            agent.stop
            for agent in selected
            if agent.state is AgentState.STOPPING and agent.stop is not None
        }
        owned = [
            agent for agent in selected if agent.state in (AgentState.STARTING, AgentState.ALIVE)
        ]
        for agent in owned:
            agent.state = AgentState.STOPPING
            queued = list(agent.queue)
            agent.queue.clear()
            for uid in queued:
                self._fail_turn(uid, "agent stopped")
        stop = None
        if owned:
            stop = asyncio.ensure_future(self._close(owned, deadline))
            stop.add_done_callback(self._stop_ended)
            for agent in owned:
                agent.stop = stop

        # asyncio.wait never cancels what it waits on: the stops outlive a cancelled caller.
        errors: dict[str, BaseException] = {}
        if under_way:
            await asyncio.wait(under_way, timeout=max(0.0, deadline - time.monotonic()))
            ids = {agent.agent_id for agent in selected}
            for other in under_way:
                if other.done() and not other.cancelled() and other.exception() is None:
                    errors.update((i, e) for i, e in other.result().items() if i in ids)
            for agent in selected:
                if agent.stop in under_way and not agent.stop.done():
                    errors[agent.agent_id] = TimeoutError(
                        f"agent {agent.agent_id!r} is still being stopped by an earlier stop"
                    )
        if stop is not None:
            await asyncio.wait([stop])
            errors.update(stop.result())
        return errors

    def _stop_ended(self, stop: asyncio.Task) -> None:
        error = None if stop.cancelled() else stop.exception()
        if error is not None:
            logger.error(
                f"Agent backend {self.name!r}: stop failed: {type(error).__name__}: {error}"
            )

    async def _close(self, owned: list[_Agent], deadline: float) -> dict[str, BaseException]:
        """End the turns of ``owned`` agents (STOPPING) by ``deadline``, then close their
        sessions."""
        waiting = {agent for agent in owned if agent.in_flight is not None}
        if waiting:
            event = asyncio.Event()
            entry = (waiting, event)
            self._stop_waits.append(entry)
            try:
                await asyncio.wait_for(event.wait(), max(0.0, deadline - time.monotonic()))
            except asyncio.TimeoutError:
                pass
            finally:
                self._stop_waits.remove(entry)

        abandoned = []
        for agent in owned:
            key = agent.in_flight
            if key is None:
                continue
            agent.in_flight = None
            _, uid = self._in_flight.pop(key)
            self._monitor.discard(key)
            if uid is not None:
                abandoned.append(uid)
                self._fail_turn(uid, "agent stopped")
            elif not agent.started.done():
                agent.started.set_result(
                    RuntimeError(f"agent {agent.agent_id!r} was stopped before it started")
                )
        if abandoned:
            logger.warning(
                f"Agent backend {self.name!r}: {len(abandoned)} turn(s) still running at the stop "
                f"deadline ended FAILED; their late results are ignored (first: {abandoned[:5]})"
            )

        sessions = [(agent.agent_id, agent.session) for agent in owned if agent.session is not None]
        errors: dict[str, BaseException] = {}
        if sessions:
            errors = await asyncio.to_thread(self._cancel_sessions, sessions, deadline)
        for agent in owned:
            agent.session = None
            if agent.state is AgentState.STOPPING:
                agent.state = AgentState.STOPPED
        for agent_id, error in errors.items():
            logger.warning(
                f"Session of agent {agent_id!r} not closed ({type(error).__name__}: {error}); it "
                "closes when its turn ends, at the latest when the Batch handle joins"
            )
        return errors

    @staticmethod
    def _cancel_sessions(
        sessions: list[tuple[str, Any]], deadline: float
    ) -> dict[str, BaseException]:
        """Close sessions one after another within ``deadline``; runs in a worker thread."""
        errors: dict[str, BaseException] = {}
        for agent_id, session in sessions:
            try:
                session.cancel(timeout=max(0.0, deadline - time.monotonic()))
            except Exception as exc:
                errors[agent_id] = exc
        return errors
