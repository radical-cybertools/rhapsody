"""Fake Dragon pieces shared by the vLLM backend tests and the inference telemetry tests.

``FakeQueue`` and ``FakePipeline`` stand in for Dragon's response queue and ``Inference.query()``;
``running_backend`` gives a ``DragonVllmInferenceBackend`` with its batch processor running over
them. Nothing here imports Dragon at module level: the test files that use it skip on their own.

Like Dragon, a queue can have a capacity: a ``put`` on a full queue waits until someone reads, and
``FakePipeline.destroy()`` waits for such workers, so a test can reproduce the shutdown hang. Workers
that wait or sleep run in real threads, never on the event loop (a parked ``put`` on the loop would
freeze everything, including the drain task under test).
"""

import asyncio
import collections
import contextlib
import queue as stdlib_queue
import threading
import time


def model_config(**overrides):
    from rhapsody.backends.ai.config import ModelConfig

    kwargs = {"model_name": "test-model", "hf_token": "hf-test-token", "tp_size": 1}
    kwargs.update(overrides)
    return ModelConfig(**kwargs)


class FakeQueue:
    """Stand-in for the Dragon response queue (empty / get_nowait / put / close).

    ``capacity`` (None = unlimited) makes ``put`` wait while the queue is full, as Dragon's does;
    ``parked`` counts the puts waiting right now and ``max_backlog`` the most items it ever held.
    """

    def __init__(self, capacity=None):
        self.capacity = capacity
        self._items = collections.deque()
        self._cond = threading.Condition()
        self.parked = 0
        self.max_backlog = 0
        self.closed = False

    def empty(self):
        with self._cond:
            return not self._items

    def get_nowait(self):
        with self._cond:
            if not self._items:
                raise stdlib_queue.Empty
            item = self._items.popleft()
            self._cond.notify_all()
            return item

    def put(self, item):
        with self._cond:
            if self.capacity is not None and len(self._items) >= self.capacity:
                self.parked += 1
                try:
                    self._cond.wait_for(
                        lambda: len(self._items) < self.capacity or self.closed, timeout=30
                    )
                finally:
                    self.parked -= 1
            self._items.append(item)
            self.max_backlog = max(self.max_backlog, len(self._items))

    def __len__(self):
        with self._cond:
            return len(self._items)

    def close(self):
        with self._cond:
            self.closed = True
            self._cond.notify_all()


def engine_prompts(item):
    """The prompts vLLM gets for an input-queue item, as Dragon's LLM worker reads the item without
    guardrails (both builds): with tools, or a list of dicts in slot 1, one conversation that Dragon
    renders with the chat template (``("conversation", slot 1)``); lists in slots 0 and 1, a pre-
    batch of prompts; otherwise one prompt.

    A text or token-id prompt reaches vLLM as it is.
    """
    tools = item[4] if len(item) > 4 else None
    if tools is not None or (
        isinstance(item[1], list) and item[1] and isinstance(item[1][0], dict)
    ):
        return [("conversation", item[1])]
    if isinstance(item[0], list):
        return list(item[1])
    return [item[1]]


def prompt_tokens(prompt):
    """What the fake engine counts as a prompt's tokens (one per word of a text prompt)."""
    if isinstance(prompt, dict):
        return len(prompt["prompt_token_ids"])
    if isinstance(prompt, str):
        return len(prompt.split())
    return 0


class FakeInputQueue:
    """The pipeline's input queue, for the chat route's items.

    Each prompt vLLM would get (``engine_prompts``) gets one reply on the item's queue:
    ``pipeline.chat_respond(prompt, item)``, or by default a reply with Dragon's per-request
    counts. ``items`` keeps every item put, ``pipeline.engine_prompts`` every prompt.
    """

    def __init__(self, pipeline):
        self.pipeline = pipeline
        self.items = []

    def _answer(self, item):
        for prompt in engine_prompts(item):
            self.pipeline.engine_prompts.append(prompt)
            wait = (
                self.pipeline.delay(prompt)
                if callable(self.pipeline.delay)
                else self.pipeline.delay
            )
            if wait:
                time.sleep(wait)
            if self.pipeline.chat_respond is not None:
                reply = self.pipeline.chat_respond(prompt, item)
            else:
                reply = {
                    "assistant": "ok",
                    "finish_reason": "stop",
                    "total_prompt_tokens": prompt_tokens(prompt),
                    "total_output_tokens": 2,
                    "model_inference_latency": 0.1,
                    "hostname": "node7",
                }
            item[2].put(reply)

    def put(self, item):
        self.items.append(item)
        if self.pipeline.fail:
            raise RuntimeError("pipeline down")
        if self.pipeline.delay:
            worker = threading.Thread(target=self._answer, args=(item,), daemon=True)
            self.pipeline.threads.append(worker)
            worker.start()
        else:
            self._answer(item)


class FakePipeline:
    """Answers the first ``answer`` prompts of every query, in order, like Inference.query().

    ``delay`` (seconds, or a function of the prompt) makes each answer arrive that long after the
    query, from a worker thread, so batches take time and answers can arrive late. A queue with a
    capacity also needs a worker thread, because its puts may wait. ``hold`` (a ``threading.Event``,
    or a dict prompt -> Event) keeps the answer back until the event is set, for tests that release
    a late answer by hand.
    """

    def __init__(
        self, answer=None, respond=None, fail=False, delay=None, hold=None, chat_respond=None
    ):
        self.answer = answer  # None = answer everything
        self.respond = respond  # prompt -> response, to shape what Dragon sends back
        self.fail = fail
        self.delay = delay  # None, a number, or prompt -> seconds
        self.hold = hold
        self.threads = []
        self.hung = False  # destroy() found a worker still blocked
        self.chat_respond = chat_respond  # (engine prompt, item) -> reply, for chat items
        self.input_queue = FakeInputQueue(self)
        self.queries = []  # the prompts of every query()
        self.engine_prompts = []  # what vLLM got for every input-queue item (engine_prompts)

    def _item(self, prompt, count):
        if self.respond is not None:
            return self.respond(prompt)
        return {
            "assistant": f"re: {prompt}",
            "model_inference_latency": 0.1,
            "hostname": "node7",
            "batch_size": count,
        }

    def _work(self, prompts, response_queue):
        for prompt in prompts:
            wait = self.delay(prompt) if callable(self.delay) else self.delay
            if wait:
                time.sleep(wait)
            held = self.hold.get(prompt) if isinstance(self.hold, dict) else self.hold
            if held is not None:
                held.wait(timeout=30)
            response_queue.put(self._item(prompt, len(prompts)))

    def query(self, args):
        if self.fail:
            raise RuntimeError("pipeline down")
        prompts, response_queue = args
        self.queries.append(list(prompts))
        count = len(prompts) if self.answer is None else min(self.answer, len(prompts))
        prompts = prompts[:count]
        needs_thread = bool(self.delay) or self.hold is not None
        needs_thread = needs_thread or getattr(response_queue, "capacity", None) is not None
        if not needs_thread:
            for prompt in prompts:
                response_queue.put(self._item(prompt, count))
            return
        worker = threading.Thread(target=self._work, args=(prompts, response_queue), daemon=True)
        self.threads.append(worker)
        worker.start()

    def destroy(self, timeout_s=2.0):
        """Wait for the workers like Dragon's ``destroy()``; a blocked one is a hang."""
        deadline = time.monotonic() + timeout_s
        for worker in self.threads:
            worker.join(max(deadline - time.monotonic(), 0))
        if any(worker.is_alive() for worker in self.threads):
            self.hung = True
            raise RuntimeError("destroy() hung: a worker is blocked on a response queue")


class FakeInference:
    """Stand-in for Dragon's ``Inference`` class, for tests of the backend's start and shutdown.

    Call it like the class (``Inference(config, input_queue)``); it counts the calls and returns
    itself. ``initialize()`` waits for ``release`` (a ``threading.Event``), as the real one waits for
    vLLM to load, then raises ``init_error`` if there is one. ``destroy()`` records whether
    ``initialize()`` was still running, which must never happen. ``query()`` answers every prompt.
    """

    def __init__(self, release=None, init_error=None):
        self.release = release
        self.init_error = init_error
        self.made = 0  # constructor calls
        self.entered = threading.Event()  # initialize() is running
        self.init_ended = threading.Event()
        self.destroy_calls = 0
        self.destroyed_while_starting = False

    def __call__(self, config, input_queue):
        self.made += 1
        self.input_queue = input_queue
        return self

    def initialize(self):
        self.entered.set()
        try:
            if self.release is not None:
                self.release.wait(timeout=10)
            if self.init_error is not None:
                raise self.init_error
        finally:
            self.init_ended.set()

    def query(self, args):
        prompts, response_queue = args
        for prompt in prompts:
            response_queue.put({"assistant": f"re: {prompt}"})

    def destroy(self):
        self.destroy_calls += 1
        self.destroyed_while_starting = (
            self.destroyed_while_starting or not self.init_ended.is_set()
        )


@contextlib.asynccontextmanager
async def running_backend(
    monkeypatch,
    answer=None,
    timeout_s=0.05,
    pipeline=None,
    queue_capacity=None,
    queue_class=None,
    **backend_kwargs,
):
    """A backend with its batch processor running; the processor is stopped on exit.

    The backend's response queues make ``FakeQueue(queue_capacity)`` (or ``queue_class(capacity)``
    to misbehave on purpose); the queues it made are in ``backend.fake_queues``.
    """
    from rhapsody.backends.ai import vllm as vllm_mod
    from rhapsody.backends.ai.vllm import DragonVllmInferenceBackend
    from rhapsody.backends.ai.vllm import ResponseQueues

    monkeypatch.setattr(vllm_mod, "_BATCH_RESPONSE_TIMEOUT_S", timeout_s)
    backend_kwargs.setdefault("max_batch_wait_ms", 10)
    backend = DragonVllmInferenceBackend(model=model_config(), use_service=False, **backend_kwargs)
    backend.fake_queues = []

    def make_queue():
        queue = (queue_class or FakeQueue)(queue_capacity)
        backend.fake_queues.append(queue)
        return queue

    backend._response_queues = ResponseQueues(make_queue)
    backend.inference_pipeline = pipeline or FakePipeline(answer)
    backend.is_initialized = True
    states = []
    backend.register_callback(lambda task, state: states.append((task["uid"], state)))
    processor = asyncio.create_task(backend._batch_processor())
    backend.processor = processor  # for tests that cancel it mid-batch
    try:
        yield backend, states
    finally:
        processor.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await processor
        await backend._response_queues.close(workers_gone=True)
