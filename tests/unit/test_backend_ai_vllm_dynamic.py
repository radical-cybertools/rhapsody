"""DragonVllmInferenceBackend in its per-request modes: dynamic batching and async streaming.

In both modes the backend sends every prompt as one request through Dragon's own
``DragonQueueLLMProxy`` on the pipeline's input queue, the way agents' model clients do: with
dynamic batching Dragon batches the requests, with async streaming its ``AsyncLLM`` loop runs them
concurrently. Each reply goes back to the call that asked, so answers keep the order of their
prompts. The proxy is replaced here at Dragon's boundary by a fake that can answer late, fail or
never answer; the task tests run in both modes.
"""

import asyncio
import contextlib
import pickle
import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip(
    "dragon.ai.inference",
    reason="dragon.ai.inference (dragonhpc[ai]) is required for DragonVllmInferenceBackend tests",
)

from fake_dragon import FakeInference
from fake_dragon import FakePipeline
from fake_dragon import FakeQueue
from fake_dragon import model_config

from rhapsody.backends.ai import vllm as vllm_mod
from rhapsody.backends.ai.config import BatchingConfig
from rhapsody.backends.ai.config import GuardrailsConfig
from rhapsody.backends.ai.vllm import DragonVllmInferenceBackend

DYNAMIC = BatchingConfig(enabled=True, batch_type="dynamic")
BATCHING_OFF = BatchingConfig(enabled=False)

# The per-request modes: the batching config and the ModelConfig options of each.
MODES = {
    "dynamic": (DYNAMIC, {}),
    "streaming": (BATCHING_OFF, {"use_async_streaming": True}),
}


@pytest.fixture(params=sorted(MODES))
def mode(request):
    return request.param


def mode_backend(mode, **kwargs):
    batching, model_options = MODES[mode]
    return DragonVllmInferenceBackend(
        model=model_config(**model_options), batching=batching, use_service=False, **kwargs
    )


class FakeProxy:
    """Stands in for DragonQueueLLMProxy: one reply per chat(), with token counts."""

    def __init__(self, delay=None, fail_on=(), hang_on=(), no_counts_on=()):
        self.delay = delay  # None, seconds, or prompt -> seconds
        self.fail_on = set(fail_on)
        self.hang_on = set(hang_on)
        self.no_counts_on = set(no_counts_on)  # replies without token counts
        self.seen = []
        self.streamed = []
        self.closed = False
        self.closes = 0

    async def chat(
        self, messages, tools=None, json_schema=None, continue_final_message=False, **kwargs
    ):
        prompt = messages[-1]["content"]
        self.seen.append((messages, kwargs))
        if prompt in self.hang_on:
            await asyncio.Event().wait()
        wait = self.delay(prompt) if callable(self.delay) else self.delay
        if wait:
            await asyncio.sleep(wait)
        if prompt in self.fail_on:
            raise RuntimeError(f"worker failed on {prompt}")
        if prompt in self.no_counts_on:
            return SimpleNamespace(
                text=f"re: {prompt}",
                prompt_tokens=None,
                output_tokens=None,
                cached_prompt_tokens=None,
            )
        return SimpleNamespace(
            text=f"re: {prompt}", prompt_tokens=5, output_tokens=3, cached_prompt_tokens=1
        )

    async def chat_stream(self, messages, **kwargs):
        self.streamed.append((messages, kwargs))
        raise AssertionError("the backend must not stream")

    async def shutdown(self):
        self.closed = True
        self.closes += 1


@contextlib.asynccontextmanager
async def dynamic_backend(proxy=None, mode="dynamic", batching=None, **kwargs):
    """A per-request backend on a fake proxy, as initialize() leaves it.

    ``mode`` names one of ``MODES``; ``batching`` replaces that mode's batching config.
    """
    if batching is None:
        backend = mode_backend(mode, **kwargs)
    else:
        backend = DragonVllmInferenceBackend(
            model=model_config(), batching=batching, use_service=False, **kwargs
        )
    backend._proxy = proxy or FakeProxy()
    backend.inference_pipeline = FakePipeline()
    backend.is_initialized = True
    states = []
    backend.register_callback(lambda task, state: states.append((task["uid"], state)))
    try:
        yield backend, states
    finally:
        if backend.is_initialized:
            await backend.shutdown()


async def wait_terminal(states, count, limit=10.0):
    async with asyncio.timeout(limit):
        while len([s for s in states if s[1] in ("DONE", "FAILED", "CANCELED")]) < count:
            await asyncio.sleep(0.005)


def final_states(states):
    return {uid: state for uid, state in states if state in ("DONE", "FAILED", "CANCELED")}


# --------------------------------------------------------------------------- configuration


def test_dynamic_batching_is_accepted():
    backend = DragonVllmInferenceBackend(model=model_config(), batching=DYNAMIC, use_service=False)
    assert backend.batching.batch_type == "dynamic"


def test_max_inflight_requests_must_be_positive():
    with pytest.raises(ValueError, match="max_inflight_requests"):
        DragonVllmInferenceBackend(
            model=model_config(), batching=DYNAMIC, use_service=False, max_inflight_requests=0
        )


@pytest.mark.parametrize("batch_type", ["dynamic", "pre-batch"])
def test_async_streaming_with_batching_off_is_accepted(batch_type):
    backend = DragonVllmInferenceBackend(
        model=model_config(use_async_streaming=True),
        batching=BatchingConfig(enabled=False, batch_type=batch_type),
        use_service=False,
    )
    assert backend.model.use_async_streaming is True


@pytest.mark.parametrize(
    "batching",
    [
        None,
        BatchingConfig(enabled=True, batch_type="pre-batch"),
        BatchingConfig(enabled=True, batch_type="dynamic"),
    ],
    ids=["unset", "pre-batch", "dynamic"],
)
def test_async_streaming_refuses_batching(batching):
    # Dragon refuses the pair only when the pipeline starts; the backend refuses it at once.
    with pytest.raises(ValueError, match=r"use_async_streaming.*BatchingConfig\(enabled=False\)"):
        DragonVllmInferenceBackend(
            model=model_config(use_async_streaming=True), batching=batching, use_service=False
        )


def test_async_streaming_refuses_guardrails():
    with pytest.raises(ValueError, match=r"use_async_streaming.*guardrails"):
        DragonVllmInferenceBackend(
            model=model_config(use_async_streaming=True),
            batching=BATCHING_OFF,
            guardrails=GuardrailsConfig(enabled=True),
            use_service=False,
        )


def test_input_queue_needs_dynamic_batching(monkeypatch):
    monkeypatch.setattr(vllm_mod, "DragonQueue", lambda: "the-input-queue")
    pre_batch = DragonVllmInferenceBackend(model=model_config(), use_service=False)

    with pytest.raises(RuntimeError, match="dynamic"):
        pre_batch.input_queue()


def test_input_queue_refusal_names_async_streaming(monkeypatch):
    monkeypatch.setattr(vllm_mod, "DragonQueue", lambda: "the-input-queue")
    pre_batch = DragonVllmInferenceBackend(model=model_config(), use_service=False)

    with pytest.raises(RuntimeError, match=r"ModelConfig\(use_async_streaming=True\)"):
        pre_batch.input_queue()


def test_input_queue_is_the_pipelines_queue_in_per_request_modes(monkeypatch, mode):
    monkeypatch.setattr(vllm_mod, "DragonQueue", lambda: "the-input-queue")
    backend = mode_backend(mode)

    assert backend.input_queue() == "the-input-queue"
    assert backend.input_queue() is backend._get_input_queue()
    vllm_mod._QUEUE_REGISTRY.pop(backend._instance_id, None)


class StartablePipeline(FakePipeline):
    """``Inference(config, input_queue)`` as initialize() builds and starts it."""

    def __init__(self, config, input_queue):
        super().__init__()
        self.input_queue = input_queue
        self.started = False

    def initialize(self):
        self.started = True


@pytest.mark.asyncio
async def test_initialize_opens_the_proxy_and_starts_no_batch_processor(monkeypatch, mode):
    proxy = FakeProxy()
    opened = []

    def make_proxy(queue, limit):
        opened.append((queue, limit))
        return proxy

    monkeypatch.setattr(vllm_mod, "DragonQueue", lambda: "the-input-queue")
    monkeypatch.setattr(vllm_mod, "Inference", StartablePipeline)
    monkeypatch.setattr(vllm_mod, "_make_dynamic_proxy", make_proxy)
    backend = mode_backend(mode, max_inflight_requests=7)

    await backend.initialize()
    try:
        assert backend.inference_pipeline.started is True
        assert opened == [("the-input-queue", 7)]
        assert backend._proxy is proxy
        assert backend._batch_processor_task is None
    finally:
        await backend.shutdown()
    assert proxy.closed is True


# --------------------------------------------------------------------------- tasks


@pytest.mark.asyncio
async def test_disabled_pre_batch_sends_each_prompt_as_one_request():
    # With batching off Dragon reads one prompt per request, whatever batch_type says; the
    # pre-batch path would send the whole prompt list as one message.
    proxy = FakeProxy()
    off = BatchingConfig(enabled=False, batch_type="pre-batch")
    async with dynamic_backend(proxy, batching=off) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b"]}
        await backend.submit_tasks([task])
        await wait_terminal(states, 1, limit=2.0)

        assert [messages[-1]["content"] for messages, _ in proxy.seen] == ["a", "b"]
        assert final_states(states) == {"t1": "DONE"}
        assert task["response"] == ["re: a", "re: b"]


@pytest.mark.asyncio
async def test_task_is_done_with_answers_in_prompt_order_and_its_usage(mode):
    # The first prompt is answered last: its answer must still come first.
    proxy = FakeProxy(delay=lambda prompt: {"a": 0.06, "b": 0.03, "c": 0.0}[prompt])
    async with dynamic_backend(proxy, mode) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b", "c"]}
        await backend.submit_tasks([task])
        await wait_terminal(states, 1)

        assert final_states(states) == {"t1": "DONE"}
        assert task["response"] == ["re: a", "re: b", "re: c"]
        assert task["usage"] == {
            "prompt_tokens": 15,
            "output_tokens": 9,
            "cached_prompt_tokens": 3,
            "partial": False,
        }
        assert "exception" not in task


@pytest.mark.asyncio
async def test_each_prompt_goes_with_the_models_system_prompt_and_asks_for_usage(mode):
    proxy = FakeProxy()
    async with dynamic_backend(proxy, mode) as (backend, states):
        await backend.submit_tasks([{"uid": "t1", "prompt": "hello"}])
        await wait_terminal(states, 1)

        [(messages, kwargs)] = proxy.seen
        assert messages == [
            {"role": "system", "content": "You are a helpful chatbot"},
            {"role": "user", "content": "hello"},
        ]
        assert kwargs["return_usage"] is True


@pytest.mark.asyncio
async def test_a_task_sends_one_chat_per_prompt_and_never_streams(mode):
    proxy = FakeProxy()
    async with dynamic_backend(proxy, mode) as (backend, states):
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b", "c"]}])
        await wait_terminal(states, 1)

        assert sorted(messages[-1]["content"] for messages, _ in proxy.seen) == ["a", "b", "c"]
        assert all(
            [m["role"] for m in messages] == ["system", "user"] for messages, _ in proxy.seen
        )
        assert all(kwargs.get("return_usage") is True for _, kwargs in proxy.seen)
        assert proxy.streamed == []


@pytest.mark.asyncio
async def test_usage_is_partial_when_a_reply_has_no_token_counts(mode):
    async with dynamic_backend(FakeProxy(no_counts_on={"b"}), mode) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b"]}
        await backend.submit_tasks([task])
        await wait_terminal(states, 1)

        assert final_states(states) == {"t1": "DONE"}
        assert task["response"] == ["re: a", "re: b"]
        assert task["usage"] == {
            "prompt_tokens": 5,
            "output_tokens": 3,
            "cached_prompt_tokens": 1,
            "partial": True,
        }


@pytest.mark.asyncio
async def test_a_failed_prompt_fails_only_its_task(mode):
    async with dynamic_backend(FakeProxy(fail_on={"bad"}), mode) as (backend, states):
        failing = {"uid": "t1", "prompt": ["ok", "bad"]}
        fine = {"uid": "t2", "prompt": "fine"}
        await backend.submit_tasks([failing, fine])
        await wait_terminal(states, 2)

        assert final_states(states) == {"t1": "FAILED", "t2": "DONE"}
        assert isinstance(failing["exception"], RuntimeError)
        assert failing["response"][0] == "re: ok"
        assert failing["response"][1].startswith("ERROR: RuntimeError")


@pytest.mark.asyncio
async def test_an_unanswered_prompt_times_out(monkeypatch, mode):
    monkeypatch.setattr(vllm_mod, "_BATCH_RESPONSE_TIMEOUT_S", 0.05)
    async with dynamic_backend(FakeProxy(hang_on={"b"}), mode) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b"]}
        await backend.submit_tasks([task])
        await wait_terminal(states, 1)

        assert final_states(states) == {"t1": "FAILED"}
        assert isinstance(task["exception"], TimeoutError)
        assert "1 of 2" in str(task["exception"])
        assert task["response"][0] == "re: a"
        assert task["usage"]["partial"] is True


@pytest.mark.asyncio
async def test_tasks_run_at_the_same_time(mode):
    async with dynamic_backend(FakeProxy(delay=0.1), mode) as (backend, states):
        start = time.monotonic()
        await backend.submit_tasks([{"uid": f"t{i}", "prompt": "x"} for i in range(50)])
        await wait_terminal(states, 50)

        assert time.monotonic() - start < 1.5  # one after another would take 5 s


@pytest.mark.asyncio
async def test_a_turn_of_an_agent_is_refused(mode):
    proxy = FakeProxy()
    async with dynamic_backend(proxy, mode) as (backend, states):
        turn = {"uid": "t1", "prompt": "hi", "agent_id": "analyst-0"}
        await backend.submit_tasks([turn])
        await wait_terminal(states, 1)

        assert final_states(states) == {"t1": "FAILED"}
        assert "analyst-0" in str(turn["exception"])
        assert proxy.seen == []


@pytest.mark.asyncio
async def test_generate_takes_the_per_request_path(mode):
    async with dynamic_backend(mode=mode) as (backend, _):
        assert await backend.generate(["x", "y"]) == ["re: x", "re: y"]


@pytest.mark.asyncio
async def test_shutdown_ends_every_task_in_flight_and_closes_the_proxy(mode):
    proxy = FakeProxy(hang_on={"x"})
    async with dynamic_backend(proxy, mode) as (backend, states):
        await backend.submit_tasks([{"uid": f"t{i}", "prompt": "x"} for i in range(20)])
        await asyncio.sleep(0.05)

        await asyncio.wait_for(backend.shutdown(), 10)

        assert final_states(states) == {f"t{i}": "CANCELED" for i in range(20)}
        assert proxy.closed is True


@pytest.mark.asyncio
async def test_every_task_ends_once_past_1k(mode):
    async with dynamic_backend(FakeProxy(delay=0.001), mode) as (backend, states):
        tasks = [{"uid": f"t{i}", "prompt": f"p{i}"} for i in range(1200)]
        await backend.submit_tasks(tasks)
        await wait_terminal(states, 1200, limit=30.0)

        ended = [uid for uid, state in states if state in ("DONE", "FAILED", "CANCELED")]
        assert len(ended) == len(set(ended)) == 1200
        assert all(state == "DONE" for _, state in states if state != "RUNNING")
        assert all(task["response"] == [f"re: {task['prompt']}"] for task in tasks)
        assert backend._tasks_in_flight == {}


# --------------------------------------------------------------------------- start, stop, restart


def starting_backend(monkeypatch, mode, pipeline, proxies):
    """A per-request backend whose initialize() builds ``pipeline`` (a FakeInference) over fake
    queues and opens a new FakeProxy, appended to ``proxies``, once the pipeline has started."""

    def make_proxy(queue, limit):
        proxies.append(FakeProxy())
        return proxies[-1]

    monkeypatch.setattr(vllm_mod, "DragonQueue", FakeQueue)
    monkeypatch.setattr(vllm_mod, "Inference", pipeline)
    monkeypatch.setattr(vllm_mod, "_make_dynamic_proxy", make_proxy)
    return mode_backend(mode)


@pytest.mark.asyncio
async def test_each_proxy_is_closed_once_across_a_stop_and_restarts(monkeypatch, mode):
    """A start, a stop, a restart that fails and one that works: the failed restart's cleanup does
    not close the stopped start's proxy again."""
    pipeline = FakeInference()
    proxies = []
    backend = starting_backend(monkeypatch, mode, pipeline, proxies)
    await asyncio.wait_for(backend.initialize(), 5)
    await asyncio.wait_for(backend.shutdown(), 5)
    assert [p.closes for p in proxies] == [1]
    assert backend._proxy is None

    pipeline.init_error = RuntimeError("vLLM failed")
    with pytest.raises(RuntimeError, match="vLLM failed"):
        await asyncio.wait_for(backend.initialize(), 5)
    assert [p.closes for p in proxies] == [1]

    pipeline.init_error = None
    await asyncio.wait_for(backend.initialize(), 5)
    try:
        assert len(proxies) == 2 and backend._proxy is proxies[1]
        assert await backend.generate(["x"]) == ["re: x"]
    finally:
        await asyncio.wait_for(backend.shutdown(), 5)
    assert [p.closes for p in proxies] == [1, 1]


@pytest.mark.asyncio
async def test_a_stop_while_the_pipeline_starts_opens_no_proxy(monkeypatch, mode):
    release = threading.Event()
    pipeline = FakeInference(release=release)
    proxies = []
    backend = starting_backend(monkeypatch, mode, pipeline, proxies)
    start = asyncio.create_task(backend.initialize())
    try:
        async with asyncio.timeout(5):
            while not pipeline.entered.is_set():
                await asyncio.sleep(0.005)
        stop = asyncio.create_task(backend.shutdown())
        await asyncio.sleep(0.05)
    finally:
        release.set()
    await asyncio.wait_for(stop, 5)
    with pytest.raises(RuntimeError):
        await asyncio.wait_for(start, 5)
    assert proxies == []
    assert pipeline.destroy_calls == 1
    assert not backend.is_initialized and backend._proxy is None


@pytest.mark.asyncio
async def test_a_prompt_after_the_proxy_closed_fails_with_the_reason(mode):
    async with dynamic_backend(FakeProxy(), mode) as (backend, _):
        await backend.shutdown()
        with pytest.raises(RuntimeError, match="proxy is closed"):
            await backend._ask("x")


class LockedProxy(FakeProxy):
    """A proxy that does not pickle, as Dragon's does not: its reader thread holds a lock."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.lock = threading.Lock()


@pytest.mark.asyncio
async def test_a_started_backend_pickles_with_a_task_in_flight(mode):
    backend = mode_backend(mode)
    backend._proxy = LockedProxy(hang_on={"x"})
    backend.inference_pipeline = FakePipeline()
    backend.is_initialized = True
    try:
        await backend.submit_tasks([{"uid": "t1", "prompt": "x"}])
        await asyncio.sleep(0.05)
        assert backend._dynamic_runs
        restored = pickle.loads(pickle.dumps(backend))
    finally:
        await asyncio.wait_for(backend.shutdown(), 5)
    assert restored._proxy is None
    assert restored._dynamic_runs == set()
