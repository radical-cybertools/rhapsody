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
- :func:`fatal_on_mark_client`: a model client factory whose client raises a ``BaseException`` on
  a marked prompt, which ends the agent's generator in the middle of a turn.
- :class:`UnusableRuntimeOptions`: ``DragonAgentOptions.runtime`` that makes the agent fail while it
  starts.
"""

from __future__ import annotations

import threading
import time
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
    if not isinstance(messages, list) or not messages:
        return "slot 1 is not a non-empty list of messages"
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in ROLES:
            return f"slot 1 holds {message!r}, not a chat message"
        if not isinstance(message.get("content"), str):
            return f"slot 1 message {message!r} has no string content"
    if messages[-1]["role"] != "user":
        return f"slot 1 ends with a {messages[-1]['role']!r} message, not the user's"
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


def serve(input_queue: Any, done_queue: Any) -> None:
    """Fake inference pipeline: answer requests until :data:`STOP`, then report on ``done_queue``.

    The report is ``{"handled": int, "rejected": [reason, ...]}``. A rejected request gets a
    ``ValueError`` reply when it has somewhere to reply to, so its turn fails with the reason.
    """
    handled = 0
    rejected: list[str] = []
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
        if SLOW_MARK in messages[-1]["content"]:
            timer = threading.Timer(SLOW_SECONDS, reply_to.put, args=(reply,))
            timer.daemon = True
            timer.start()
            timers.append(timer)
        else:
            reply_to.put(reply)
    for timer in timers:
        timer.join(SLOW_SECONDS + 5)
    done_queue.put({"handled": handled, "rejected": rejected})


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
