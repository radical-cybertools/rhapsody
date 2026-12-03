"""DragonVllmInferenceBackend with Dragon's dynamic batching.

In dynamic mode Dragon batches requests itself, so the backend sends every prompt as one
request through Dragon's own ``DragonQueueLLMProxy`` on the pipeline's input queue, the way
agents' model clients do. Each reply goes back to the call that asked, so answers keep the order
of their prompts. The proxy is replaced here at Dragon's boundary by a fake that can answer
late, fail or never answer.
"""

import asyncio
import contextlib
import time
from types import SimpleNamespace

import pytest

pytest.importorskip(
    "dragon.ai.inference",
    reason="dragon.ai.inference (dragonhpc[ai]) is required for DragonVllmInferenceBackend tests",
)

from fake_dragon import FakePipeline
from fake_dragon import model_config

from rhapsody.backends.ai import vllm as vllm_mod
from rhapsody.backends.ai.config import BatchingConfig
from rhapsody.backends.ai.vllm import DragonVllmInferenceBackend

DYNAMIC = BatchingConfig(enabled=True, batch_type="dynamic")


class FakeProxy:
    """Stands in for DragonQueueLLMProxy: one reply per chat(), with token counts."""

    def __init__(self, delay=None, fail_on=(), hang_on=()):
        self.delay = delay  # None, seconds, or prompt -> seconds
        self.fail_on = set(fail_on)
        self.hang_on = set(hang_on)
        self.seen = []
        self.closed = False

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
        return SimpleNamespace(
            text=f"re: {prompt}", prompt_tokens=5, output_tokens=3, cached_prompt_tokens=1
        )

    async def shutdown(self):
        self.closed = True


@contextlib.asynccontextmanager
async def dynamic_backend(proxy=None, batching=DYNAMIC, **kwargs):
    """A per-request backend (dynamic by default) on a fake proxy, as initialize() leaves it."""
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


def test_input_queue_needs_dynamic_batching(monkeypatch):
    monkeypatch.setattr(vllm_mod, "DragonQueue", lambda: "the-input-queue")
    pre_batch = DragonVllmInferenceBackend(model=model_config(), use_service=False)

    with pytest.raises(RuntimeError, match="dynamic"):
        pre_batch.input_queue()


def test_input_queue_is_the_pipelines_queue_in_dynamic_mode(monkeypatch):
    monkeypatch.setattr(vllm_mod, "DragonQueue", lambda: "the-input-queue")
    backend = DragonVllmInferenceBackend(model=model_config(), batching=DYNAMIC, use_service=False)

    assert backend.input_queue() == "the-input-queue"
    assert backend.input_queue() is backend._get_input_queue()
    vllm_mod._QUEUE_REGISTRY.pop(backend._instance_id, None)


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
async def test_task_is_done_with_answers_in_prompt_order_and_its_usage():
    # The first prompt is answered last: its answer must still come first.
    proxy = FakeProxy(delay=lambda prompt: {"a": 0.06, "b": 0.03, "c": 0.0}[prompt])
    async with dynamic_backend(proxy) as (backend, states):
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
async def test_each_prompt_goes_with_the_models_system_prompt_and_asks_for_usage():
    proxy = FakeProxy()
    async with dynamic_backend(proxy) as (backend, states):
        await backend.submit_tasks([{"uid": "t1", "prompt": "hello"}])
        await wait_terminal(states, 1)

        [(messages, kwargs)] = proxy.seen
        assert messages == [
            {"role": "system", "content": "You are a helpful chatbot"},
            {"role": "user", "content": "hello"},
        ]
        assert kwargs["return_usage"] is True


@pytest.mark.asyncio
async def test_a_failed_prompt_fails_only_its_task():
    async with dynamic_backend(FakeProxy(fail_on={"bad"})) as (backend, states):
        failing = {"uid": "t1", "prompt": ["ok", "bad"]}
        fine = {"uid": "t2", "prompt": "fine"}
        await backend.submit_tasks([failing, fine])
        await wait_terminal(states, 2)

        assert final_states(states) == {"t1": "FAILED", "t2": "DONE"}
        assert isinstance(failing["exception"], RuntimeError)
        assert failing["response"][0] == "re: ok"
        assert failing["response"][1].startswith("ERROR: RuntimeError")


@pytest.mark.asyncio
async def test_an_unanswered_prompt_times_out(monkeypatch):
    monkeypatch.setattr(vllm_mod, "_BATCH_RESPONSE_TIMEOUT_S", 0.05)
    async with dynamic_backend(FakeProxy(hang_on={"b"})) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b"]}
        await backend.submit_tasks([task])
        await wait_terminal(states, 1)

        assert final_states(states) == {"t1": "FAILED"}
        assert isinstance(task["exception"], TimeoutError)
        assert "1 of 2" in str(task["exception"])
        assert task["response"][0] == "re: a"
        assert task["usage"]["partial"] is True


@pytest.mark.asyncio
async def test_tasks_run_at_the_same_time():
    async with dynamic_backend(FakeProxy(delay=0.1)) as (backend, states):
        start = time.monotonic()
        await backend.submit_tasks([{"uid": f"t{i}", "prompt": "x"} for i in range(50)])
        await wait_terminal(states, 50)

        assert time.monotonic() - start < 1.5  # one after another would take 5 s


@pytest.mark.asyncio
async def test_a_turn_of_an_agent_is_refused():
    proxy = FakeProxy()
    async with dynamic_backend(proxy) as (backend, states):
        turn = {"uid": "t1", "prompt": "hi", "agent_id": "analyst-0"}
        await backend.submit_tasks([turn])
        await wait_terminal(states, 1)

        assert final_states(states) == {"t1": "FAILED"}
        assert "analyst-0" in str(turn["exception"])
        assert proxy.seen == []


@pytest.mark.asyncio
async def test_generate_takes_the_dynamic_path():
    async with dynamic_backend() as (backend, _):
        assert await backend.generate(["x", "y"]) == ["re: x", "re: y"]


@pytest.mark.asyncio
async def test_shutdown_ends_every_task_in_flight_and_closes_the_proxy():
    proxy = FakeProxy(hang_on={"x"})
    async with dynamic_backend(proxy) as (backend, states):
        await backend.submit_tasks([{"uid": f"t{i}", "prompt": "x"} for i in range(20)])
        await asyncio.sleep(0.05)

        await asyncio.wait_for(backend.shutdown(), 10)

        assert final_states(states) == {f"t{i}": "CANCELED" for i in range(20)}
        assert proxy.closed is True


@pytest.mark.asyncio
async def test_every_task_ends_once_past_1k():
    async with dynamic_backend(FakeProxy(delay=0.001)) as (backend, states):
        tasks = [{"uid": f"t{i}", "prompt": f"p{i}"} for i in range(1200)]
        await backend.submit_tasks(tasks)
        await wait_terminal(states, 1200, limit=30.0)

        ended = [uid for uid, state in states if state in ("DONE", "FAILED", "CANCELED")]
        assert len(ended) == len(set(ended)) == 1200
        assert all(state == "DONE" for _, state in states if state != "RUNNING")
        assert all(task["response"] == [f"re: {task['prompt']}"] for task in tasks)
        assert backend._tasks_in_flight == {}
