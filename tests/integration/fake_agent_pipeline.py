"""Fakes for the Dragon-runtime tests of DragonAgentBackend (test_dragon_agents_runtime.py).

Dragon processes import these by name: the fake pipeline runs as a Dragon process, and the Batch
managers load the model client factories and the agents' functions from this module. So this
directory must be on ``PYTHONPATH`` when the Dragon launcher starts. Importing the module needs no
Dragon.

- :func:`serve`: a fake inference pipeline. It reads the queue that
  ``DragonVllmInferenceBackend.input_queue()`` returns, checks that every request has the shape
  Dragon's ``DragonQueueLLMProxy`` sends with shared replies and no tools, and answers like
  Dragon's dynamic-batching worker: a reply dict with the text and token counts. A request of
  another shape gets a ``ValueError`` reply and is counted as rejected.
- :func:`fake_fleet`: a fleet builder for the fleet client (``FLEET_FACTORY``). Each agent runtime
  process builds its own :class:`FakeFleet`, which answers as :func:`serve` does, counts calls and
  tokens, and reports them on a Dragon queue when the runtime closes it.
- :func:`fatal_on_mark_client`: a model client factory whose client raises a ``BaseException`` on
  a marked prompt, which ends the agent's generator in the middle of a turn.
- :class:`UnusableRuntimeOptions`: ``DragonAgentOptions.runtime`` that makes the agent fail while it
  starts.
- :func:`our_processes`, :func:`our_shm`, :func:`node_snapshot`: what a test may leave behind on a
  node; :func:`node_snapshot` runs as a Dragon process on another node.
"""

from __future__ import annotations

import base64
import os
import pickle
import socket
import threading
import time
from dataclasses import dataclass
from typing import Any

STOP = "fake-pipeline-stop"

# Prompt marks the fake pipeline and the fake client act on.
FAIL_MARK = "[fail-model-call]"  # the pipeline replies with an exception
SLOW_MARK = "[slow]"  # the pipeline replies after SLOW_SECONDS
FATAL_MARK = "[fatal]"  # fatal_on_mark_client raises FatalClientError
SLOW_SECONDS = 3.0

# Token counts of every successful reply: prompt tokens per message of the conversation sent.
PROMPT_TOKENS_PER_MESSAGE = 10
OUTPUT_TOKENS = 5
CACHED_PROMPT_TOKENS = 2

# dragon.ai.inference.protocol.make_request: a plain 12-tuple in wire slot order.
WIRE_SLOTS = 12
ROLES = {"system", "user", "assistant", "tool"}


def answer_for(messages: list[dict]) -> str:
    """The fake model's answer: the last user message and how many user messages it saw."""
    users = [m["content"] for m in messages if m.get("role") == "user"]
    return f"answer:{users[-1]}|users={len(users)}"


def messages_problem(messages: Any, where: str) -> str | None:
    """Why ``messages`` is not a conversation ending with the user's message, or None if it is."""
    if not isinstance(messages, list) or not messages:
        return f"{where} is not a non-empty list of messages"
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in ROLES:
            return f"{where} holds {message!r}, not a chat message"
        if not isinstance(message.get("content"), str):
            return f"{where} message {message!r} has no string content"
    if messages[-1]["role"] != "user":
        return f"{where} ends with a {messages[-1]['role']!r} message, not the user's"
    return None


def check_request(request: Any) -> str | None:
    """Why ``request`` is not what the agents' proxy sends, or None if it is.

    The agents run without tools, so Dragon's tool dispatcher makes one plain chat call per turn,
    and ``DragonQueueLLMProxy.chat`` (``shared_replies=True``) builds the request with
    ``make_request("", messages, ReplyHandle, ...)``: no tools, no JSON schema, no streaming.
    """
    if type(request) is not tuple:
        return f"request is a {type(request).__name__}, not a plain tuple"
    if len(request) != WIRE_SLOTS:
        return f"request has {len(request)} slots, not {WIRE_SLOTS}"
    (
        user_prompt,
        messages,
        reply_to,
        timestamp,
        tools,
        json_schema,
        continue_final_message,
        stream,
        sampling_override,
        request_id,
        accept_deadline,
        chat_template_kwargs,
    ) = request
    if user_prompt != "":
        return f"slot 0 is {user_prompt!r}: the proxy leaves it empty"
    reason = messages_problem(messages, "slot 1")
    if reason is not None:
        return reason
    if type(reply_to).__name__ != "ReplyHandle" or not callable(getattr(reply_to, "put", None)):
        return f"slot 2 is a {type(reply_to).__name__}, not the proxy's ReplyHandle"
    if not isinstance(timestamp, float) or abs(time.time() - timestamp) > 600:
        return f"slot 3 is {timestamp!r}, not a time.time() of the last 10 minutes"
    if tools is not None or json_schema is not None:
        return "slots 4-5 carry tools or a JSON schema, but the agents have no tools"
    if continue_final_message is not False or stream is not False:
        return "slots 6-7 ask to continue a message or to stream"
    if sampling_override is not None and not isinstance(sampling_override, dict):
        return f"slot 8 is a {type(sampling_override).__name__}, not None or a dict"
    if not isinstance(request_id, str) or not request_id:
        return f"slot 9 is {request_id!r}, not a request id"
    if accept_deadline is not None:
        return f"slot 10 is {accept_deadline!r}: the proxy sets no accept deadline"
    if chat_template_kwargs is not None and not isinstance(chat_template_kwargs, dict):
        return f"slot 11 is a {type(chat_template_kwargs).__name__}, not None or a dict"
    return None


def reply_for(messages: list[dict]) -> Any:
    """The reply Dragon's dynamic worker would put for ``messages`` (or an exception)."""
    prompt = messages[-1]["content"]
    if FAIL_MARK in prompt:
        return RuntimeError(f"fake pipeline: model call failed for {prompt!r}")
    prompt_tokens = PROMPT_TOKENS_PER_MESSAGE * len(messages)
    return {
        "user": "",
        "assistant": answer_for(messages),
        "total_prompt_tokens": prompt_tokens,
        "total_output_tokens": OUTPUT_TOKENS,
        "total_tokens": prompt_tokens + OUTPUT_TOKENS,
        "cached_prompt_tokens": CACHED_PROMPT_TOKENS,
        "finish_reason": "stop",
    }


def reply_node(reply_to: Any, cache: dict) -> int | None:
    """Dragon node index of the queue ``reply_to`` writes to, or None if it cannot be read.

    The proxy's shared reply queue is created on the node of the process that sent the request, so
    this is where the agent's session runs. ``Queue.node`` asks Global Services once per queue
    object, and every request brings a new copy of the queue, so answers are cached by channel id.
    """
    queue = getattr(reply_to, "queue", None)
    key = getattr(getattr(queue, "_main_channel", None), "cuid", None)
    if key is not None and key in cache:
        return cache[key]
    try:
        node = queue.node  # a property on dragon.native.queue.Queue
    except Exception:
        node = None
    if key is not None:
        cache[key] = node
    return node


def serve(input_queue: Any, done_queue: Any) -> None:
    """Fake inference pipeline: answer requests until :data:`STOP`, then report on ``done_queue``.

    The report is a dict:

    - ``handled``: requests of the expected shape;
    - ``rejected``: the reason of each request of another shape;
    - ``usage``: the tokens of every successful reply, summed under ``prompt_tokens``,
      ``output_tokens`` and ``cached_prompt_tokens``, as the proxy reports them for a turn;
    - ``first_prompt_nodes``: for each request with one user message (an agent's first turn), that
      message -> the node index of its sender (:func:`reply_node`; None if unknown).

    A rejected request gets a ``ValueError`` reply when it has somewhere to reply to, so its turn
    fails with the reason.
    """
    handled = 0
    rejected: list[str] = []
    usage = {"prompt_tokens": 0, "output_tokens": 0, "cached_prompt_tokens": 0}
    first_prompt_nodes: dict[str, int | None] = {}
    node_cache: dict = {}
    timers: list[threading.Timer] = []
    while True:
        request = input_queue.get()
        if isinstance(request, str) and request == STOP:
            break
        reason = check_request(request)
        if reason is not None:
            rejected.append(reason)
            reply_to = request[2] if isinstance(request, tuple) and len(request) > 2 else None
            if callable(getattr(reply_to, "put", None)):
                reply_to.put(ValueError(f"fake pipeline rejected the request: {reason}"))
            continue
        handled += 1
        messages, reply_to = request[1], request[2]
        reply = reply_for(messages)
        if isinstance(reply, dict):
            usage["prompt_tokens"] += reply["total_prompt_tokens"]
            usage["output_tokens"] += reply["total_output_tokens"]
            usage["cached_prompt_tokens"] += reply["cached_prompt_tokens"]
        if sum(m["role"] == "user" for m in messages) == 1:
            first_prompt_nodes[messages[-1]["content"]] = reply_node(reply_to, node_cache)
        if SLOW_MARK in messages[-1]["content"]:
            timer = threading.Timer(SLOW_SECONDS, reply_to.put, args=(reply,))
            timer.daemon = True
            timer.start()
            timers.append(timer)
        else:
            reply_to.put(reply)
    for timer in timers:
        timer.join(SLOW_SECONDS + 5)
    done_queue.put(
        {
            "handled": handled,
            "rejected": rejected,
            "usage": usage,
            "first_prompt_nodes": first_prompt_nodes,
        }
    )


# --------------------------------------------------------------------------- fake fleet


@dataclass(frozen=True)
class FleetUsage:
    """Token counts of one fleet reply, under the names ``FleetChatClient`` reads."""

    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int


@dataclass(frozen=True)
class FleetReply:
    """What ``Fleet.ainvoke`` returns: the text, native tool calls, and usage."""

    content: str
    tool_calls: tuple = ()
    usage: FleetUsage | None = None


def encode_handle(handle: Any) -> str:
    """``handle`` (a Dragon queue) as a string, for ``ModelClientConfig.options``.

    The options must give the same ``ModelClientConfig.key()`` in every session, and that key holds
    the ``repr`` of what JSON cannot hold: a queue's ``repr`` names its address in each process, so
    every session would install a client of its own and be refused. A string is the same everywhere.
    """
    return base64.b64encode(pickle.dumps(handle)).decode("ascii")


def decode_handle(text: str) -> Any:
    """The object :func:`encode_handle` encoded (attached again, for a Dragon queue)."""
    return pickle.loads(base64.b64decode(text))  # noqa: S301 - our own test data


def fleet_call_problem(agent_id: Any, messages: Any, tools: Any, params: dict) -> str | None:
    """Why a call is not what ``FleetChatClient`` sends for an agent without tools, or None."""
    if not isinstance(agent_id, str) or not agent_id:
        return f"agent_id is {agent_id!r}, not an agent's id"
    reason = messages_problem(messages, "messages")
    if reason is not None:
        return reason
    if tools is not None or "tool_choice" in params or "response_format" in params:
        return "the call carries tools or a response format, but the agents have no tools"
    return None


class FakeFleet:
    """One process's fleet: answers as :func:`serve` does and counts what it answered.

    ``transports`` is the fleet itself, so ``FleetChatClient.shutdown()``, which Dragon's agent
    runtime calls when its last session in the process ends, calls :meth:`aclose`. The fleet puts a
    ``start`` record on ``report`` when built and a ``close`` record with its counts when closed
    (see :meth:`counts`); a test sums the ``close`` records of every fleet it saw start.

    Args:
        process: ``(index, count)`` of this process among the fleet's hosts.
        host: The node this fleet runs on.
        report: Anything with ``put(dict)``, such as a Dragon queue; None reports nothing.
    """

    def __init__(self, process: tuple[int, int], host: str, report: Any = None) -> None:
        self.process = tuple(process)
        self.host = host
        self.pid = os.getpid()
        self.fleet_id = f"{host}:{self.pid}:{id(self):x}"
        self.transports = (self,)
        self._report = report
        self._lock = threading.Lock()
        self._closed = False
        self._calls = 0
        self._usage = {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0}
        self._agents: dict[str, int] = {}  # agent id -> calls
        self._rejected: list[str] = []
        self._put({"event": "start", **self._identity()})

    def _identity(self) -> dict:
        return {
            "fleet": self.fleet_id,
            "host": self.host,
            "pid": self.pid,
            "process": list(self.process),
        }

    def _put(self, record: dict) -> None:
        if self._report is not None:
            self._report.put(record)

    async def ainvoke(self, agent_id: str, messages: list[dict], *, tools=None, **kwargs) -> Any:
        """Answer ``messages`` for ``agent_id``; a call of another shape raises ``ValueError``."""
        reason = fleet_call_problem(agent_id, messages, tools, kwargs)
        if reason is not None:
            with self._lock:
                self._rejected.append(reason)
            raise ValueError(f"fake fleet rejected the call: {reason}")
        usage = FleetUsage(
            PROMPT_TOKENS_PER_MESSAGE * len(messages), OUTPUT_TOKENS, CACHED_PROMPT_TOKENS
        )
        with self._lock:
            self._calls += 1
            self._usage["prompt_tokens"] += usage.prompt_tokens
            self._usage["completion_tokens"] += usage.completion_tokens
            self._usage["cached_tokens"] += usage.cached_tokens
            self._agents[agent_id] = self._agents.get(agent_id, 0) + 1
        return FleetReply(answer_for(messages), (), usage)

    def counts(self) -> dict:
        """The ``close`` record: identity, ``calls``, ``usage``, ``agents`` (id -> calls), and
        ``rejected``."""
        with self._lock:
            return {
                **self._identity(),
                "calls": self._calls,
                "usage": dict(self._usage),
                "agents": dict(self._agents),
                "rejected": list(self._rejected),
            }

    async def aclose(self) -> None:
        """Report the counts once; later calls do nothing."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._put({"event": "close", **self.counts()})


def fake_fleet(process: tuple[int, int], report: str | None = None) -> FakeFleet:
    """Fleet builder (``ModelClientConfig.options["builder"]``) of :class:`FakeFleet`.

    Args:
        process: ``(index, count)``, from ``fleet_chat_client``.
        report: A queue encoded with :func:`encode_handle`, or None.
    """
    queue = decode_handle(report) if report is not None else None
    return FakeFleet(process, socket.gethostname(), queue)


def square(x: int) -> int:
    """A function task for the execution backend."""
    return x * x


def mpi_allreduce_size(value: int) -> dict | None:
    """Each rank adds ``value``; rank 0 returns the world size and the sum."""
    from mpi4py import MPI

    comm = MPI.COMM_WORLD
    total = comm.allreduce(value, op=MPI.SUM)
    if comm.Get_rank() == 0:
        return {"size": comm.Get_size(), "total": total}
    return None


class FatalClientError(BaseException):
    """Not an ``Exception``: Dragon's agent session does not catch it, so the generator ends."""


class FatalOnMarkClient:
    """The default client, except that a prompt with :data:`FATAL_MARK` raises FatalClientError."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    async def chat(
        self, messages, tools=None, json_schema=None, continue_final_message=False, **kwargs
    ) -> str:
        if FATAL_MARK in messages[-1]["content"]:
            raise FatalClientError(f"fake client: fatal error on {messages[-1]['content']!r}")
        return await self._inner.chat(
            messages, tools, json_schema, continue_final_message, **kwargs
        )

    async def shutdown(self) -> None:
        await self._inner.shutdown()


def fatal_on_mark_client(options: Any, input_queue: Any, max_requests: int) -> FatalOnMarkClient:
    """Model client factory (``ModelClientConfig.factory``) of :class:`FatalOnMarkClient`."""
    from rhapsody.backends.agents._experimental import dragon_proxy_client

    return FatalOnMarkClient(dragon_proxy_client(options, input_queue, max_requests))


class UnusableRuntimeOptions:
    """``DragonAgentOptions.runtime`` that ``AgentRuntime.acquire`` cannot use, so the agent cannot
    start.

    Acquiring a new runtime reads its limits (there are none), and acquiring the process's existing
    runtime checks ``options != runtime.options`` (refused here): either way the priming of the
    session raises. Equality and hashing stay the defaults, so pickling and Batch see a plain
    object.
    """

    def __ne__(self, other: object) -> bool:
        raise TypeError("unusable runtime options (start-failure injection)")


# --------------------------------------------------------------------------- leftovers on a node


def _cgroup(pid) -> str | None:
    try:
        with open(f"/proc/{pid}/cgroup") as f:
            return f.read()
    except OSError:
        return None


def our_processes() -> dict[int, str]:
    """Live (not zombie) processes of this user in this process's cgroup: pid -> command line."""
    uid, mine = str(os.getuid()), _cgroup("self")
    found = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/status") as f:
                fields = dict(line.split(":", 1) for line in f if ":" in line)
            if fields["Uid"].split()[0] != uid or fields["State"].strip().startswith("Z"):
                continue
            if mine is not None and _cgroup(entry) != mine:
                continue
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                found[int(entry)] = f.read().replace(b"\0", b" ").decode(errors="replace").strip()
        except (OSError, KeyError, IndexError):
            continue
    return found


def our_shm() -> set[str]:
    """Names of this user's entries in /dev/shm."""
    names = set()
    for name in os.listdir("/dev/shm"):
        try:
            if os.stat(os.path.join("/dev/shm", name)).st_uid == os.getuid():
                names.add(name)
        except OSError:
            continue
    return names


def node_snapshot(out_queue: Any) -> None:
    """Put ``{"host", "procs", "shm"}`` of this node on ``out_queue``; run as a Dragon process.

    ``procs`` (:func:`our_processes`, as a list of ``[pid, command line]``) leaves this process out,
    which is new at every snapshot.
    """
    me = os.getpid()
    procs = [[pid, cmd] for pid, cmd in our_processes().items() if pid != me]
    out_queue.put({"host": socket.gethostname(), "procs": procs, "shm": sorted(our_shm())})
