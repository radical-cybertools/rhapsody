"""In-process fake of the Dragon Batch pieces the Dragon agent backends use; no Dragon import.

The agent pieces of the batch backend (``dragon.ai.agent.batch``): :func:`fake_start_agents` and
:func:`fake_stop_agents` copy Dragon's ``start_agents`` and ``stop_agents`` (``session.py``).

It copies the behaviours of ``dragon.workflows.batch`` (a Dragon 0.15.0 build with its agent batch
package; the line numbers below are approximate)
that the agent backends depend on; each one names the place in ``batch.py`` it copies:

- ``options(**kw).generator(target, *args)`` makes a :class:`FakeGenerator` and records ``kw``.
- Each generator runs its real target on one worker thread, advancing in send order (4048-4118).
  The first ``send(None)`` primes it; its result is the yielded ``None``, or the exception the
  target raised before its first ``yield``.
- A raised result ends the session: queued invocations complete with ``queued_error`` and the
  handle is marked closed from the worker thread, as Dragon's request thread does (4170-4195,
  8720-8724, 837-838). A ``StopIteration`` result closes it too (1693-1701).
- ``send`` on a closed handle raises ``StopIteration`` before submitting anything (7180-7181).
- ``cancel(timeout)`` returns False on a closed handle (7268), else waits for every submitted
  invocation within ``timeout`` and raises ``TimeoutError``, staying open, on expiry (7282-7290),
  then closes the session.
- ``FakeTask.cancel()`` raises ``RuntimeError`` (1190-1191); ``get()`` raises the stored
  exception (1167-1178).
- ``poll()`` returns the completions of this handle only (8867); a pickled copy is a new client
  with its own completion queue on the same runtime (7786-7850).
- ``join(timeout)`` cancels each open generator with the full timeout, raising on the first
  failure (9251-9264), then detaches; the last client shuts the runtime down (9185-9206).
"""

from __future__ import annotations

import itertools
import os
import queue
import threading
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from rhapsody.backends.agents._experimental import UsageRecorder


class FakeTaskCancelledError(Exception):
    """Stands in for ``dragon.workflows.batch.TaskCancelledError``."""


class FakeReadAfterWriteError(Exception):
    """Stands in for ``ReadAfterWriteDependencyError`` of a send queued behind a failed one."""


_RUNTIMES: dict[int, FakeRuntime] = {}
_RUNTIME_IDS = itertools.count()


class FakeRuntime:
    """The shared Batch runtime: clients attached, and switches tests flip."""

    def __init__(self, hosts: tuple[str, ...], log_root: Path):
        self.key = next(_RUNTIME_IDS)
        _RUNTIMES[self.key] = self
        self.hosts = hosts
        self.log_root = log_root
        self.lock = threading.Lock()
        self.client_ids = itertools.count()
        self.attached = 0
        self.join_order: list[int] = []
        self.last_client_joined: int | None = None
        self.shut_down = False
        self.killed = False
        self.lost = False
        # Messages whose invocation raises this exception, as if the generator thread died.
        self.crash_on: dict[Any, BaseException] = {}
        self.queued_error: type[BaseException] = FakeReadAfterWriteError
        # Session name -> event its first invocation waits for (a slow start on the manager).
        self.start_gates: dict[str, threading.Event] = {}
        self.tuids = itertools.count()
        self.batches: list[FakeBatch] = []

    def lose(self) -> None:
        """The runtime is gone: every unfinished invocation fails as Dragon's get() would."""
        self.lost = True
        for batch in list(self.batches):
            for generator in list(batch.generators):
                generator._lose()


def _attach_client(runtime_key: int) -> FakeBatch:
    """Unpickle target: a new client of the same runtime."""
    return FakeBatch(runtime=_RUNTIMES[runtime_key])


class FakeTask:
    """One generator invocation (``GeneratorInvocationTask``)."""

    def __init__(self, generator: FakeGenerator, value: Any, tuid: str):
        self.uid = tuid
        self.value = value
        self.traceback: str | None = None
        self.stdout_path = os.devnull
        self.stderr_path = os.devnull
        self._generator = generator
        self._done = threading.Event()
        self._result: Any = None
        self._raised = False

    def _complete(self, result: Any, raised: bool) -> None:
        if self._done.is_set():
            return
        self._result, self._raised = result, raised
        if raised:
            self.traceback = f"Traceback: {type(result).__name__}: {result}"
        self._done.set()
        self._generator._batch._completions.put(self.uid)

    @property
    def done(self) -> bool:
        return self._done.is_set()

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        if not self._done.wait(timeout if block else 0):
            raise TimeoutError("timed out waiting for task result")
        if self._raised:
            if isinstance(self._result, StopIteration):
                self._generator._mark_closed("closed")
            raise self._result
        return self._result

    def cancel(self, timeout: float | None = None) -> bool:
        raise RuntimeError(
            "cancel the generator session with BatchGenerator.cancel(), not one invocation"
        )

    def get_stdout(self, block: bool = True) -> str:
        raise AssertionError("an agent turn's logs must never be read")

    get_stderr = get_stdout


_STOP = object()


class FakeGenerator:
    """One Batch generator session, run on its own worker thread."""

    def __init__(self, batch: FakeBatch, target, args: tuple, options: dict):
        self._batch = batch
        self._target = target
        self._args = args
        self.options = options
        self.closed = False
        self._terminal_reason: str | None = None
        self.submitted: list[FakeTask] = []
        self.sent_values: list[Any] = []
        self.cancel_calls = 0
        self.max_outstanding = 0
        self._lock = threading.Lock()
        self._inbox: queue.Queue = queue.Queue()
        self._thread = threading.Thread(target=self._run, daemon=True, name="fake-generator")
        self._thread.start()

    # -- client side

    def send(self, value: Any) -> FakeTask:
        if self.closed:
            raise StopIteration
        task = FakeTask(self, value, f"tuid-{next(self._batch.runtime.tuids)}")
        with self._lock:
            self.submitted.append(task)
            self.sent_values.append(value)
            # Turns only: Dragon's start_agents primes a session without waiting, so a first turn
            # may be submitted while the priming (value None) is still running.
            outstanding = sum(not t.done and t.value is not None for t in self.submitted)
            self.max_outstanding = max(self.max_outstanding, outstanding)
        self._inbox.put(task)
        return task

    def cancel(self, timeout: float | None = None) -> bool:
        self.cancel_calls += 1
        if self.closed:
            return False
        if self._batch.runtime.lost:
            raise RuntimeError("the Batch runtime is unavailable")
        for task in list(self.submitted):
            if not task._done.wait(timeout):
                raise TimeoutError("timed out waiting for task result")
        self._mark_closed("cancelled")
        self._inbox.put(_STOP)
        return True

    def _mark_closed(self, reason: str) -> None:
        if not self.closed:
            self.closed = True
            self._terminal_reason = reason

    # -- manager side

    def _run(self) -> None:
        generator = None
        ended: BaseException | None = None
        while True:
            task = self._inbox.get()
            if task is _STOP:
                if generator is not None:
                    generator.close()
                return
            if ended is not None:
                task._complete(self._batch.runtime.queued_error(f"upstream failed: {ended}"), True)
                continue
            crash = self._batch.runtime.crash_on.get(task.value)
            try:
                if crash is not None:
                    raise crash
                if generator is None:
                    gate = self._batch.runtime.start_gates.get(self.options.get("name"))
                    if gate is not None:
                        gate.wait(30)
                    generator = self._target(*self._args)
                result = generator.send(task.value)
            except BaseException as exc:  # noqa: BLE001 - copy Dragon: any raise ends it
                ended = exc
                task._complete(exc, True)
                # Dragon marks the handle closed later, from its request thread.
                self._mark_closed(f"failed: {type(exc).__name__}")
                continue
            task._complete(result, False)

    def _lose(self) -> None:
        for task in list(self.submitted):
            task._complete(RuntimeError("task result is unavailable: runtime lost"), True)


class _OptionsProxy:
    def __init__(self, batch: FakeBatch, options: dict):
        self._batch = batch
        self._options = options

    def generator(self, target, *args) -> FakeGenerator:
        if self._batch.closed:
            raise RuntimeError("cannot submit work to a joined Batch")
        if self._batch.fail_generator is not None:
            raise self._batch.fail_generator
        generator = FakeGenerator(self._batch, target, args, self._options)
        self._batch.generators.append(generator)
        return generator


class FakeBatch:
    """One Batch client handle."""

    def __init__(
        self,
        hosts: tuple[str, ...] = ("node-a", "node-b"),
        log_root: Path | None = None,
        runtime: FakeRuntime | None = None,
    ):
        self.runtime = runtime or FakeRuntime(hosts, Path(log_root or "."))
        with self.runtime.lock:
            self.client_id = next(self.runtime.client_ids)
            self.runtime.attached += 1
            self.runtime.batches.append(self)
        self._completions: queue.Queue = queue.Queue()
        self.generators: list[FakeGenerator] = []
        self.closed = False
        self.join_error: BaseException | None = None
        self.fail_generator: BaseException | None = None
        self._log_dir = (
            self.runtime.log_root / "runinfo" / "run" / f"client-{self.client_id}" / "task_logs"
        )
        self._log_dir.mkdir(parents=True, exist_ok=True)

    def __reduce__(self):
        return (_attach_client, (self.runtime.key,))

    def options(self, **kwargs) -> _OptionsProxy:
        return _OptionsProxy(self, kwargs)

    def poll(self, timeout: float | None = None) -> str | None:
        try:
            if not timeout:
                return self._completions.get_nowait()
            return self._completions.get(timeout=timeout)
        except queue.Empty:
            return None

    def topology(self) -> SimpleNamespace:
        hosts = list(self.runtime.hosts)
        return SimpleNamespace(
            scheduler_hostname=hosts[0],
            manager_hostnames=hosts,
            pool_hostnames=[[h] for h in hosts],
        )

    def log_dir(self) -> Path:
        return self._log_dir

    def join(self, timeout: float | None = None) -> None:
        if self.closed:
            return
        if self.join_error is not None:
            raise self.join_error
        if not self.runtime.lost:
            for generator in self.generators:
                generator.cancel(timeout)
        self.closed = True
        with self.runtime.lock:
            self.runtime.join_order.append(self.client_id)
            self.runtime.attached -= 1
            if self.runtime.attached == 0:
                self.runtime.last_client_joined = self.client_id
                self.runtime.shut_down = True

    def terminate(self) -> None:
        self.runtime.killed = True


# --------------------------------------------------------------------------- owner backends


class FakeExecutionBackend:
    """``DragonExecutionBackend`` in behaviour only: a Batch, dependents, ordered shutdown."""

    def __init__(self, batch: FakeBatch):
        self.batch = batch
        self.name = "hpc"
        self._dependents: list = []
        self._state = "running"

    def add_dependent(self, backend) -> None:
        if backend not in self._dependents:
            self._dependents.append(backend)

    async def state(self) -> str:
        return self._state

    async def shutdown(self) -> None:
        import asyncio

        if self._state == "shutdown":
            return
        self._state = "shutdown"
        for dependent in reversed(self._dependents):
            await dependent.shutdown()
        await asyncio.to_thread(self.batch.join, 10.0)


class FakeInferenceBackend:
    """An inference backend whose ``input_queue()`` works, or raises as vLLM's pre-batch does."""

    def __init__(self, accepts_single_requests: bool = True):
        self.accepts_single_requests = accepts_single_requests
        self.queue = object()

    def input_queue(self) -> Any:
        if not self.accepts_single_requests:
            raise RuntimeError(
                "input_queue() needs a per-request mode: async streaming "
                "(ModelConfig(use_async_streaming=True) with BatchingConfig(enabled=False)) or "
                "BatchingConfig(batch_type='dynamic')"
            )
        return self.queue


# --------------------------------------------------------------------------- Dragon agent seam


@dataclass(frozen=True)
class FakeRuntimeOptions:
    """Stands in for Dragon's ``RuntimeOptions``; the default marks "Dragon's own default"."""

    max_concurrent_llm_requests: int = 512


@dataclass
class FakeMCPServerConfig:
    """Dragon's ``MCPServerConfig`` (``dragon.ai.agent.config``), field for field."""

    url: str
    alias: str
    token: str | None = None
    max_retries: int = 3
    retry_delay: float = 0.5
    timeout: float = 5.0


@dataclass
class FakeDragonSpec:
    """Dragon's ``AgentSpec`` (``dragon/ai/agent/batch/spec.py``), field for field and default for
    default; the backend builds it from RHAPSODY's spec through ``_dragon_types()``."""

    agent_id: str
    inference_queues: dict
    role: str = ""
    tools: str | None = None
    mcp_servers: list = field(default_factory=list)
    pipeline: str = "default"
    max_tool_call_iterations: int = 20
    memory: Any = None
    max_history_messages: int | None = None
    turn_timeout: float | None = 600.0
    runtime: Any = field(default_factory=FakeRuntimeOptions)
    tool_context: Any = None

    def __post_init__(self) -> None:  # two of Dragon's checks (spec.py), as Dragon words them
        if not self.inference_queues:
            raise ValueError(f"AgentSpec {self.agent_id!r} needs a non-empty inference_queues")
        if self.max_history_messages is not None and self.max_history_messages < 1:
            raise ValueError(f"AgentSpec {self.agent_id!r}: max_history_messages must be >= 1")


# dragon.ai.inference.protocol.RESERVED_CHAT_TEMPLATE_KWARGS: keys Dragon sets from other request
# fields, which an AgentSpec's chat_template_kwargs must not set.
DRAGON_RESERVED_TEMPLATE_KEYS = frozenset(
    {
        "conversation",
        "messages",
        "tools",
        "add_generation_prompt",
        "continue_final_message",
        "tokenize",
        "return_dict",
    }
)


@dataclass
class FakeDragonSpecWithTemplate(FakeDragonSpec):
    """Dragon's ``AgentSpec`` in builds that take a reply-format prompt and per-agent chat
    template arguments: :class:`FakeDragonSpec` plus the two fields, last and optional, in
    Dragon's order, with Dragon's checks of them (``spec.py`` and ``check_chat_template_kwargs``)
    as Dragon words them. Earlier builds, without them, are
    :class:`FakeDragonSpec`."""

    reply_format_prompt: str | None = None
    chat_template_kwargs: dict | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        prompt = self.reply_format_prompt
        if prompt is not None and not isinstance(prompt, str):
            raise TypeError(
                f"AgentSpec {self.agent_id!r}: reply_format_prompt must be a str or None"
            )
        try:
            self.chat_template_kwargs = _check_template_kwargs(self.chat_template_kwargs)
        except (TypeError, ValueError) as exc:
            raise type(exc)(f"AgentSpec {self.agent_id!r}: {exc}") from None


def _check_template_kwargs(value: Any) -> dict | None:
    """Dragon's ``check_chat_template_kwargs``: a copy, None for None or ``{}``, or raise."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise TypeError(f"chat_template_kwargs must be a dict or None, got {type(value).__name__}")
    for key in value:
        if not isinstance(key, str):
            raise TypeError(f"chat_template_kwargs keys must be strings, got {key!r}")
    reserved = sorted(DRAGON_RESERVED_TEMPLATE_KEYS.intersection(value))
    if reserved:
        raise ValueError(
            f"chat_template_kwargs must not set {', '.join(reserved)}; use the request fields "
            "instead"
        )
    return dict(value) or None


@dataclass
class FakeTurnResult:
    agent_id: str
    turn: int
    answer: str | None
    error: str | None
    new_messages: list = field(default_factory=list)
    elapsed: float = 0.0


class FakeAgentRuntime:
    """Stands in for ``AgentRuntime``: the class-level factory hook and the process's runtime."""

    _current = None
    installed: list = []
    lock = threading.Lock()

    @classmethod
    def reset(cls) -> None:
        cls._current = None
        cls.installed = []

    @classmethod
    def set_factories(cls, *, llm_factory=None, mcp_factory=None, hostname_fn=None):
        cls.installed.append(llm_factory)

    @classmethod
    def acquire(cls):
        with cls.lock:
            if cls._current is None:
                factory = cls.installed[-1] if cls.installed else None  # batch backend: none
                cls._current = SimpleNamespace(_llm_factory=factory, refs=0)
            cls._current.refs += 1
            return cls._current

    @classmethod
    def release(cls):
        with cls.lock:
            cls._current.refs -= 1
            if cls._current.refs == 0:
                cls._current = None


class TurnHooks:
    """What the fake agent session does on a message: block, report an error, or die."""

    def __init__(self):
        self.gates: dict[str, threading.Event] = {}
        self.fail_start: set[str] = set()  # agent ids whose session raises while starting
        self.errors: dict[str, str] = {}
        self.new_messages: dict[str, list] = {}  # what Dragon's TurnResult holds for a message
        self.inner_death: set[str] = set()
        self.started_turns: list[tuple[str, str]] = []
        self.lock = threading.Lock()

    def gate(self, message: str) -> threading.Event:
        event = threading.Event()
        self.gates[message] = event
        return event


def fake_agent_session(hooks: TurnHooks):
    """Dragon's ``agent_session`` in miniature: one turn per message, numbered from 0."""

    def agent_session(spec):
        if spec.agent_id in hooks.fail_start:
            raise RuntimeError(f"agent {spec.agent_id} cannot start")
        FakeAgentRuntime.acquire()
        recorder = UsageRecorder.get()
        turn = 0
        dead = False
        try:
            message = yield None
            while True:
                if dead:
                    raise RuntimeError("agent runtime is closed")
                with hooks.lock:
                    hooks.started_turns.append((spec.agent_id, message))
                gate = hooks.gates.get(message)
                if gate is not None:
                    gate.wait(30)
                if message in hooks.inner_death:
                    dead = True
                    raise RuntimeError("agent runtime is closed")
                recorder.record(spec.agent_id, 10, 5, 2)
                error = hooks.errors.get(message)
                answer = None if error else f"{spec.agent_id} re: {message}"
                new = list(hooks.new_messages.get(message, ()))
                result = FakeTurnResult(spec.agent_id, turn, answer, error, new)
                turn += 1
                message = yield result
        finally:
            FakeAgentRuntime.release()

    return agent_session


def fake_start_agents(agent_session):
    """Dragon's ``start_agents`` (``session.py``), running ``agent_session`` as the body: one Batch
    generator session per spec, named ``agent:<id>``, primed with ``send(None)`` without waiting."""

    def start_agents(batch, specs, *, io_bound: bool = True) -> dict:
        sessions: dict = {}
        for spec in specs:
            if spec.agent_id in sessions:
                raise ValueError(f"duplicate agent_id {spec.agent_id!r}")
            options = batch.options(name=f"agent:{spec.agent_id}", io_bound=io_bound)
            session = options.generator(agent_session, spec)
            session.send(None)
            sessions[spec.agent_id] = session
        return sessions

    return start_agents


def fake_stop_agents(sessions, timeout: float | None = None) -> dict:
    """Dragon's ``stop_agents`` (``session.py``): cancel each session, collect the errors."""
    errors: dict = {}
    for agent_id, session in sessions.items():
        try:
            if timeout is None:
                session.cancel()
            else:
                session.cancel(timeout=timeout)
        except Exception as exc:
            errors[agent_id] = exc
    return errors
