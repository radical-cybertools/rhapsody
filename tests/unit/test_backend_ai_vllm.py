"""Unit tests for DragonVllmInferenceBackend (rhapsody.backends.ai.vllm).

These tests cover the config-building/translation layer and the response
unwrapping logic added by the migration to dragon.ai.inference. They do not
require a running Dragon allocation or GPU — Inference/DragonQueue internals
are never invoked; only the constructor and a couple of pure helper functions
are exercised.

Run with:
    dragon python -m pytest tests/unit/test_backend_ai_vllm.py -v
"""

import asyncio
import contextlib
import gc
import queue as stdlib_queue
import socket
import sys
import threading
import time
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

# Skip the entire module when dragon.ai.inference (dragonhpc[ai]) is not installed.
# Bare `dragon` can import fine while `dragon.ai.inference` still fails — its
# dependency closure (vllm, torch, etc.) is only pulled in by the [ai] extra,
# which isn't available on every Python version (e.g. 3.9/3.10 in some envs).
pytest.importorskip(
    "dragon.ai.inference",
    reason="dragon.ai.inference (dragonhpc[ai]) is required for DragonVllmInferenceBackend tests",
)

from fake_dragon import FakeInference
from fake_dragon import FakePipeline as _FakePipeline
from fake_dragon import FakeQueue
from fake_dragon import model_config as _model_config
from fake_dragon import running_backend as _running_backend

from rhapsody.backends.ai import vllm as vllm_mod
from rhapsody.backends.ai.config import BatchingConfig
from rhapsody.backends.ai.config import DynamicWorkerConfig
from rhapsody.backends.ai.config import GuardrailsConfig
from rhapsody.backends.ai.config import HardwareConfig
from rhapsody.backends.ai.vllm import DragonVllmInferenceBackend
from rhapsody.backends.ai.vllm import PendingRequest
from rhapsody.backends.ai.vllm import ResponseQueues
from rhapsody.backends.ai.vllm import _unwrap_assistant_response

# ============================================================================
# Config translation
# ============================================================================


def test_build_inference_config_passes_objects_through_verbatim():
    """_build_inference_config() forwards the stored config objects unchanged."""
    model = _model_config()
    hardware = HardwareConfig(num_nodes=2, num_gpus=4)
    batching = BatchingConfig(enabled=True, batch_type="pre-batch")
    guardrails = GuardrailsConfig(enabled=True)
    dynamic_worker = DynamicWorkerConfig(enabled=True)

    backend = DragonVllmInferenceBackend(
        model=model,
        hardware=hardware,
        batching=batching,
        guardrails=guardrails,
        dynamic_worker=dynamic_worker,
        use_service=False,
    )

    config = backend._build_inference_config()

    assert config.model is model
    assert config.hardware is hardware
    assert config.batching is batching
    assert config.guardrails is guardrails
    assert config.dynamic_worker is dynamic_worker


def test_defaults_match_current_rhapsody_behavior():
    """Omitting hardware/batching/guardrails/dynamic_worker preserves today's forced defaults:

    pre-batch batching enabled, guardrails off, dynamic workers off.
    """
    backend = DragonVllmInferenceBackend(model=_model_config(), use_service=False)

    assert backend.batching.enabled is True
    assert backend.batching.batch_type == "pre-batch"
    assert backend.guardrails.enabled is False
    assert backend.dynamic_worker.enabled is False
    assert isinstance(backend.hardware, HardwareConfig)


def test_model_name_convenience_field():
    """self.model_name mirrors model.model_name for the HTTP handlers."""
    backend = DragonVllmInferenceBackend(
        model=_model_config(model_name="my-model"), use_service=False
    )

    assert backend.model_name == "my-model"


def test_unsupported_batch_type_rejected():
    """A batch_type other than 'pre-batch' or 'dynamic' must fail fast.

    'dynamic' used to be rejected here too; the backend supports it now (see
    test_backend_ai_vllm_dynamic.py).
    """
    with pytest.raises(NotImplementedError, match="bogus"):
        DragonVllmInferenceBackend(
            model=_model_config(),
            batching=BatchingConfig(enabled=True, batch_type="bogus"),
            use_service=False,
        )


@pytest.mark.asyncio
async def test_await_backend_delegates_to_initialize():
    """Await backend (and thus await DragonVllmInferenceBackend(...)) delegates to initialize() and
    returns the backend itself, matching the other execution backends' __await__ contract."""
    backend = DragonVllmInferenceBackend(model=_model_config(), use_service=False)
    backend.initialize = AsyncMock(return_value=backend)

    result = await backend

    backend.initialize.assert_called_once()
    assert result is backend


# ============================================================================
# Response unwrapping
# ============================================================================


def test_unwrap_assistant_response_extracts_assistant_key():
    """Inference.query() dict responses are unwrapped to their 'assistant' text."""
    response = {
        "assistant": "hello world",
        "model_inference_latency": 0.42,
        "requests_per_second": 3.1,
    }

    assert _unwrap_assistant_response(response) == "hello world"


def test_unwrap_assistant_response_dict_without_assistant_key_passes_through():
    """A dict missing the 'assistant' key is returned as-is (defensive fallback)."""
    response = {"unexpected": "shape"}

    assert _unwrap_assistant_response(response) == response


def test_unwrap_assistant_response_string_passthrough():
    """Plain strings (e.g. the batch processor's own timeout/error sentinels) pass through."""
    assert _unwrap_assistant_response("ERROR: timeout") == "ERROR: timeout"
    assert _unwrap_assistant_response("plain text") == "plain text"


# ============================================================================
# Batch processor: response timeout (B1)
# ============================================================================


async def _wait_terminal(states, count, limit=5.0):
    async with asyncio.timeout(limit):
        while len([s for s in states if s[1] in ("DONE", "FAILED")]) < count:
            await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_answered_task_is_done(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b"]}
        await backend.submit_tasks([task])
        await _wait_terminal(states, 1)
        assert states[-1] == ("t1", "DONE")
        assert task["response"] == ["re: a", "re: b"]
        assert "exception" not in task


@pytest.mark.asyncio
async def test_task_with_timed_out_prompts_is_failed_with_partial_response(monkeypatch):
    async with _running_backend(monkeypatch, answer=1) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b", "c"]}
        await backend.submit_tasks([task])
        await _wait_terminal(states, 1)
        assert states[-1] == ("t1", "FAILED")
        assert isinstance(task["exception"], TimeoutError)
        assert "2 of 3" in str(task["exception"])
        assert task["response"][0] == "re: a"
        assert all(r.startswith("ERROR:") for r in task["response"][1:])


@pytest.mark.asyncio
async def test_only_the_task_with_unanswered_prompts_fails(monkeypatch):
    async with _running_backend(monkeypatch, answer=1) as (backend, states):
        answered = {"uid": "t1", "prompt": "a"}
        starved = {"uid": "t2", "prompt": ["b", "c"]}
        await backend.submit_tasks([answered, starved])
        await _wait_terminal(states, 2)
        final = {uid: state for uid, state in states if state in ("DONE", "FAILED")}
        assert final == {"t1": "DONE", "t2": "FAILED"}
        assert "exception" not in answered
        assert isinstance(starved["exception"], TimeoutError)


@pytest.mark.asyncio
async def test_a_turn_of_an_agent_is_refused_without_reaching_the_model(monkeypatch):
    """An AITask with agent_id belongs to the agent backend: it fails here, with the reason."""
    seen = []

    def respond(prompt):
        seen.append(prompt)
        return {"assistant": f"re: {prompt}"}

    pipeline = _FakePipeline(respond=respond)
    async with _running_backend(monkeypatch, pipeline=pipeline) as (backend, states):
        turn = {"uid": "t1", "prompt": "is run 42 plausible?", "agent_id": "analyst-0"}
        plain = {"uid": "t2", "prompt": "a"}
        await backend.submit_tasks([turn, plain])
        await _wait_terminal(states, 2)
        final = {uid: state for uid, state in states if state in ("DONE", "FAILED")}
        assert final == {"t1": "FAILED", "t2": "DONE"}
        assert isinstance(turn["exception"], ValueError)
        assert "analyst-0" in str(turn["exception"])
        assert seen == ["a"]


@pytest.mark.asyncio
async def test_generate_keeps_error_strings_on_timeout(monkeypatch):
    async with _running_backend(monkeypatch, answer=0) as (backend, _states):
        results = await backend.generate(["a", "b"], timeout=5)
        assert len(results) == 2
        assert all(r.startswith("ERROR:") for r in results)


# ============================================================================
# Telemetry: plain data through the emitter
# ============================================================================


class _RecordingEmitter:
    """An emitter that records every call in a list it shares with the task callbacks."""

    enabled = True

    def __init__(self, log, raises=False):
        self.log = log
        self.raises = raises

    def emit(self, name, attributes=None, *, event_time=None, task_id=None):
        if self.raises:
            raise RuntimeError("emitter broke")
        self.log.append(("emit", name, attributes, event_time))


def _record(backend, raises=False):
    """Make the backend emit into a shared log together with its task callbacks."""
    log = []
    backend.telemetry = _RecordingEmitter(log, raises=raises)
    backend.register_callback(lambda task, state: log.append(("cb", task["uid"], state)))
    return log


async def _wait_callbacks(log, count, limit=5.0):
    async with asyncio.timeout(limit):
        while len([e for e in log if e[0] == "cb" and e[2] in ("DONE", "FAILED")]) < count:
            await asyncio.sleep(0.005)


def _events(log, name=None):
    return [e for e in log if e[0] == "emit" and (name is None or e[1].endswith(name))]


STARTED = "BatchStarted"
DONE_EVENT = "BatchDone"
FAILED_EVENT = "BatchFailed"
ENDED = (DONE_EVENT, FAILED_EVENT)  # how a batch ends: either


@pytest.mark.parametrize(
    ("first_timeout", "size", "start", "total", "expected"),
    [
        (None, 3, 0, 5, 0),  # no timeout at all
        (0, 3, 0, 5, 3),  # everything unanswered
        (2, 3, 0, 5, 1),  # the timeout falls inside the request
        (2, 2, 3, 5, 2),  # the request lies after it
        (4, 2, 0, 5, 0),  # the request lies before it
        (1, 9, 3, 5, 2),  # the request runs past the total
    ],
)
def test_timed_out_in_range(first_timeout, size, start, total, expected):
    from rhapsody.backends.ai.vllm import _timed_out_in_range

    assert _timed_out_in_range(start, size, first_timeout, total) == expected


def test_dragon_fields_take_only_the_finite_numbers_and_strings():
    from rhapsody.backends.ai.vllm import _dragon_fields

    ok = {"model_inference_latency": 0.5, "hostname": "n1", "assistant": "secret text"}
    assert _dragon_fields(ok) == {"dragon_model_duration_s": 0.5, "dragon_worker_host": "n1"}
    assert _dragon_fields({"model_inference_latency": True, "hostname": ""}) == {}
    assert _dragon_fields({"model_inference_latency": float("nan")}) == {}
    assert _dragon_fields({"model_inference_latency": float("inf")}) == {}
    assert _dragon_fields("ERROR: text") == {}
    assert _dragon_fields(None) == {}


@pytest.mark.asyncio
async def test_one_pair_of_events_per_batch_whatever_its_size(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        log = _record(backend)
        tasks = [{"uid": f"t{i}", "prompt": [f"p{i}a", f"p{i}b"]} for i in range(3)]
        await backend.submit_tasks(tasks)
        await _wait_callbacks(log, 3)

    names = [e[1] for e in _events(log)]
    assert names == ["rhapsody.inference.BatchStarted", "rhapsody.inference.BatchDone"]
    started, ended = _events(log, STARTED)[0][2], _events(log, ENDED)[0][2]
    assert started["batch_id"] == ended["batch_id"] == 1
    assert started["task_ids"] == ["t0", "t1", "t2"]
    assert (started["batch_prompts"], started["batch_requests"]) == (6, 3)
    assert started["batch_trigger"] == ended["batch_trigger"] == "deadline"
    assert started["model"] == ended["model"] == "test-model"
    assert ended["batch_duration_s"] >= 0
    assert (ended["batch_prompts"], ended["batch_requests"]) == (6, 3)
    assert ended["timed_out_prompts"] == 0
    assert ended["dragon_model_duration_s"] == 0.1
    assert ended["dragon_worker_host"] == "node7"
    assert [r["task_id"] for r in ended["requests"]] == ["t0", "t1", "t2"]
    assert [r["prompt_count"] for r in ended["requests"]] == [2, 2, 2]


@pytest.mark.asyncio
async def test_the_batch_ids_count_up_and_the_trigger_is_judged_from_the_batch(monkeypatch):
    async with _running_backend(monkeypatch, max_batch_size=2) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": f"t{i}", "prompt": "p"} for i in range(3)])
        await _wait_callbacks(log, 3)

    starts = [e[2] for e in _events(log, STARTED)]
    assert [s["batch_id"] for s in starts] == [1, 2]
    assert [s["batch_trigger"] for s in starts] == ["size", "deadline"]  # 2 = max, then 1 left
    assert [len(s["task_ids"]) for s in starts] == [2, 1]


@pytest.mark.asyncio
async def test_the_end_event_is_emitted_before_any_task_is_reported(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}, {"uid": "t2", "prompt": "b"}])
        await _wait_callbacks(log, 2)

    order = [e[1].split(".")[-1] if e[0] == "emit" else e[2] for e in log]
    # RUNNING callbacks come first (submit), then the two events, then DONE for every task.
    assert order == ["RUNNING", "RUNNING", STARTED, DONE_EVENT, "DONE", "DONE"]


@pytest.mark.asyncio
async def test_the_queue_wait_is_measured_from_the_request_being_created(monkeypatch):
    async with _running_backend(monkeypatch, max_batch_wait_ms=150) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_callbacks(log, 1)

    (row,) = _events(log, ENDED)[0][2]["requests"]
    assert 0.1 <= row["queue_duration_s"] < 5.0  # waited out most of the accumulation window


@pytest.mark.asyncio
async def test_timed_out_prompts_are_counted_per_request_and_sum_to_the_batch(monkeypatch):
    # A (task, 1 prompt), B (task, 2 prompts), api (generate, 2 prompts): 5 prompts, 2 answered.
    async with _running_backend(monkeypatch, answer=2) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "A", "prompt": "a"}])
        await backend.submit_tasks([{"uid": "B", "prompt": ["b1", "b2"]}])
        generate = asyncio.create_task(backend.generate(["g1", "g2"], timeout=5))
        await asyncio.sleep(0)
        await _wait_callbacks(log, 2)
        await generate

    ended = _events(log, ENDED)[0][2]
    rows = {r["task_id"]: r for r in ended["requests"]}
    assert [r["task_id"] for r in ended["requests"]] == ["A", "B", None]
    assert rows["A"]["timed_out_prompts"] == 0
    assert rows["B"]["timed_out_prompts"] == 1
    assert rows[None]["timed_out_prompts"] == 2
    assert ended["timed_out_prompts"] == 3 == sum(r["timed_out_prompts"] for r in ended["requests"])
    # B1 unchanged: only B is reported FAILED.
    final = {e[1]: e[2] for e in log if e[0] == "cb" and e[2] in ("DONE", "FAILED")}
    assert final == {"A": "DONE", "B": "FAILED"}


@pytest.mark.asyncio
async def test_generate_only_batches_emit_rows_without_a_task_id(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        log = _record(backend)
        await backend.generate(["a", "b"], timeout=5)

    started, ended = _events(log, STARTED)[0][2], _events(log, ENDED)[0][2]
    assert started["task_ids"] == []
    assert [r["task_id"] for r in ended["requests"]] == [None]
    assert ended["requests"][0]["prompt_count"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("respond", "expected"),
    [
        (lambda p: {"assistant": p, "hostname": "n9"}, {"dragon_worker_host": "n9"}),  # no latency
        (
            lambda p: {"assistant": p, "model_inference_latency": 0.7},
            {"dragon_model_duration_s": 0.7},
        ),
        (lambda p: f"plain {p}", {}),  # not a dict at all
    ],
)
async def test_dragon_fields_are_optional(monkeypatch, respond, expected):
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(respond=respond)) as (b, _s):
        log = _record(b)
        await b.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_callbacks(log, 1)

    ended = _events(log, ENDED)[0][2]
    got = {k: v for k, v in ended.items() if k.startswith("dragon_")}
    assert got == expected


@pytest.mark.asyncio
async def test_no_prompt_or_response_text_in_any_payload(monkeypatch):
    marker_prompt, marker_answer = "PROMPT-MARKER-123", "ANSWER-MARKER-456"
    pipeline = _FakePipeline(
        respond=lambda p: {"assistant": marker_answer, "user": p, "hostname": "n1"}
    )
    async with _running_backend(monkeypatch, pipeline=pipeline) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": marker_prompt}])
        await _wait_callbacks(log, 1)

    import json

    dumped = json.dumps([e[2] for e in _events(log)], default=str)
    assert marker_prompt not in dumped
    assert marker_answer not in dumped


async def _queue_request_without_prompts(backend):
    """The entry points refuse such a request (B13); the processor still has to survive one."""
    request = PendingRequest(prompts=[], future=asyncio.get_running_loop().create_future())
    async with backend._batch_lock:
        backend._pending_requests.append(request)
    backend._new_request_event.set()


@pytest.mark.asyncio
async def test_an_empty_batch_emits_nothing(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        log = _record(backend)
        await _queue_request_without_prompts(backend)
        await asyncio.sleep(0.15)  # several accumulation windows
    assert _events(log) == []


@pytest.mark.asyncio
async def test_a_backend_without_telemetry_never_builds_or_emits_anything(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, states):

        def boom(*args, **kwargs):
            raise AssertionError("telemetry was not disabled")

        backend._emit_telemetry = boom  # the default emitter is the no-op one: enabled is False
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_terminal(states, 1)
    assert states[-1] == ("t1", "DONE")


@pytest.mark.asyncio
async def test_an_emitter_that_raises_does_not_break_the_batch(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        log = _record(backend, raises=True)
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_callbacks(log, 1)
    assert [e for e in log if e[0] == "cb"][-1] == ("cb", "t1", "DONE")


@pytest.mark.asyncio
@pytest.mark.parametrize("attach_after", [False, True])
async def test_a_session_records_the_batch_of_the_real_backend(monkeypatch, tmp_path, attach_after):
    pytest.importorskip("opentelemetry", reason="opentelemetry-sdk not installed")
    from rhapsody.api import AITask
    from rhapsody.api import Session

    async with _running_backend(monkeypatch) as (backend, _states):
        session = Session(work_dir=str(tmp_path))
        if attach_after:
            telemetry = await session.start_telemetry(resource_poll_interval=3600)
            session.add_backend(backend)  # the backend is attached after telemetry started
        else:
            session.add_backend(backend)
            telemetry = await session.start_telemetry(resource_poll_interval=3600)
        task = AITask(prompt="hello", model="test-model")
        await session.submit_tasks([task])
        await session.wait_tasks([task], timeout=10)
        await telemetry.stop()

    spans = list(telemetry.read_traces())
    (task_span,) = [s for s in spans if s.name == "task"]
    (batch,) = [s for s in spans if s.name == "chat test-model"]
    assert [link.context.span_id for link in batch.links] == [task_span.context.span_id]
    attrs = dict(task_span.attributes)
    assert attrs["gen_ai.request.model"] == "test-model"
    assert attrs["rhapsody.inference.prompt_count"] == 1
    scope = "rhapsody.instrumentation.inference"
    metrics = {
        m.name: m
        for rm in telemetry.read_metrics().resource_metrics
        for sm in rm.scope_metrics
        if sm.scope.name == scope
        for m in sm.metrics
    }
    assert sum(dp.value for dp in metrics["rhapsody.inference.batches"].data.data_points) == 1
    assert sum(dp.value for dp in metrics["rhapsody.inference.requests"].data.data_points) == 1


@pytest.mark.asyncio
async def test_a_failed_batch_ends_its_span_with_the_failure(monkeypatch, tmp_path):
    pytest.importorskip("opentelemetry", reason="opentelemetry-sdk not installed")
    from rhapsody.api import AITask
    from rhapsody.api import Session

    async with _running_backend(monkeypatch, pipeline=_FakePipeline(fail=True)) as (backend, _s):
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: None)
        session = Session(work_dir=str(tmp_path))
        session.add_backend(backend)
        telemetry = await session.start_telemetry(resource_poll_interval=3600)
        task = AITask(prompt="hello", model="test-model")
        await session.submit_tasks([task])
        await session.wait_tasks([task], timeout=10)
        await telemetry.stop()

    (batch,) = [s for s in telemetry.read_traces() if s.name == "chat test-model"]
    assert batch.status.status_code.name == "ERROR"
    assert batch.status.description == "batch failed"
    assert dict(batch.attributes)["error.type"] == "RuntimeError"


@pytest.mark.asyncio
async def test_the_batch_duration_is_the_time_the_model_took(monkeypatch):
    pipeline = _FakePipeline(delay=0.12)  # every answer arrives 120 ms after the query
    async with _running_backend(monkeypatch, pipeline=pipeline, timeout_s=5) as (backend, _s):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_callbacks(log, 1)

    ended = _events(log, ENDED)[0][2]
    assert 0.12 <= ended["batch_duration_s"] < 1.0  # not 0, not scaled to milliseconds


@pytest.mark.asyncio
async def test_the_trigger_counts_requests_not_prompts(monkeypatch):
    # One request holding two prompts in a batch limited to two requests: not a full batch.
    async with _running_backend(monkeypatch, max_batch_size=2) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": ["p1", "p2"]}])
        await _wait_callbacks(log, 1)

    started = _events(log, STARTED)[0][2]
    assert (started["batch_requests"], started["batch_prompts"]) == (1, 2)
    assert started["batch_trigger"] == "deadline"


@pytest.mark.asyncio
async def test_a_timeout_at_the_first_prompt_reports_every_prompt_as_timed_out(monkeypatch):
    async with _running_backend(monkeypatch, answer=0) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b", "c"]}])
        await _wait_callbacks(log, 1)

    ended = _events(log, ENDED)[0][2]
    assert ended["timed_out_prompts"] == 3
    assert [r["timed_out_prompts"] for r in ended["requests"]] == [3]


@pytest.mark.asyncio
async def test_a_late_response_is_not_taken_for_the_next_batchs_answer(monkeypatch):
    """B2: after a timeout the late answer must not reach the next batch.

    Fails with a single shared response queue (B would get A's answer). Passes because the
    timed-out batch's queue is a late queue the next batch never reads.
    """
    late = threading.Event()
    pipeline = _FakePipeline(hold={"a": late})  # a's answer is held back until released by hand
    async with _running_backend(monkeypatch, pipeline=pipeline, timeout_s=0.3) as (backend, states):
        first = {"uid": "A", "prompt": "a"}
        await backend.submit_tasks([first])
        await _wait_terminal(states, 1)  # A timed out: FAILED

        second = {"uid": "B", "prompt": "b"}
        await backend.submit_tasks([second])
        await _wait_terminal(states, 2)
        assert backend._response_queues.late_queue_count == 1
        late.set()  # now A's answer arrives, after B was answered
        async with asyncio.timeout(3):
            while backend._response_queues.late_queue_count:
                await asyncio.sleep(0.01)

    assert ("A", "FAILED") in states
    assert second["response"] == ["re: b"]  # B got its own answer, not A's
    assert len(backend.fake_queues) == 2
    assert backend.fake_queues[0].closed  # all answers of the late queue arrived: it is closed


@pytest.mark.asyncio
async def test_late_answers_beyond_the_queue_capacity_do_not_hang_the_shutdown(monkeypatch):
    """The cluster hang: unread late answers filled the 100-slot queue, a worker blocked in put(),
    and destroy() waited for it. Here a queue holds 5 and 8 late answers arrive.

    Fails (``hung``) with the old single queue that nobody reads after the timeout.
    """
    late = threading.Event()
    pipeline = _FakePipeline(hold=late)
    async with _running_backend(
        monkeypatch, pipeline=pipeline, timeout_s=0.1, queue_capacity=5
    ) as (backend, states):
        task = {"uid": "t1", "prompt": [f"p{i}" for i in range(8)]}
        await backend.submit_tasks([task])
        await _wait_terminal(states, 1)  # timed out with nothing read: 8 answers are missing
        late.set()
        await asyncio.wait_for(backend.shutdown(), timeout=10)

    assert pipeline.hung is False  # destroy() returned: no worker stayed blocked
    assert backend.fake_queues[0].max_backlog <= 5


@pytest.mark.asyncio
async def test_without_draining_the_same_shutdown_hangs(monkeypatch):
    """Proof that the test above reproduces the hang: take away the draining and it hangs."""
    monkeypatch.setattr(ResponseQueues, "give_up", lambda self, queue, missing: None)
    late = threading.Event()
    pipeline = _FakePipeline(hold=late)
    async with _running_backend(
        monkeypatch, pipeline=pipeline, timeout_s=0.1, queue_capacity=5
    ) as (backend, states):
        await backend.submit_tasks([{"uid": "t1", "prompt": [f"p{i}" for i in range(8)]}])
        await _wait_terminal(states, 1)
        late.set()
        with pytest.raises(RuntimeError, match="destroy"):
            await asyncio.wait_for(backend.shutdown(), timeout=10)
    assert pipeline.hung is True


@pytest.mark.asyncio
async def test_many_answered_batches_use_a_single_response_queue(monkeypatch):
    """Normal operation allocates nothing per batch.

    (Does not catch the shared-queue mutation: the B2 test does.)
    """
    async with _running_backend(monkeypatch, max_batch_size=2) as (backend, states):
        await backend.submit_tasks([{"uid": f"t{i}", "prompt": "p"} for i in range(9)])
        await _wait_terminal(states, 9)
    assert len(backend.fake_queues) == 1
    assert backend._response_queues.late_queue_count == 0


@pytest.mark.asyncio
async def test_a_failing_query_keeps_the_queue_current(monkeypatch):
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(fail=True)) as (backend, _s):
        with pytest.raises(Exception):
            await backend.generate(["a"], timeout=2)
        assert backend._response_queues.late_queue_count == 0  # nothing was sent: none missing
        assert len(backend.fake_queues) == 1


@pytest.mark.asyncio
async def test_a_partly_answered_batch_leaves_exactly_the_missing_answers(monkeypatch):
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(answer=1), timeout_s=0.1) as (
        backend,
        states,
    ):
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b", "c"]}])
        await _wait_terminal(states, 1)  # 1 of 3 answered, then the deadline
        assert list(backend._response_queues.late_queues.values()) == [2]


@pytest.mark.asyncio
async def test_a_batch_without_prompts_takes_no_response_queue(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        await _queue_request_without_prompts(backend)
        await asyncio.sleep(0.15)
    assert backend.fake_queues == []  # nothing was sent, so no queue was made


def test_a_destroy_that_ends_after_the_loop_closed_does_not_fail(monkeypatch):
    release = threading.Event()
    errors = []
    monkeypatch.setattr(threading, "excepthook", lambda args: errors.append(args))
    monkeypatch.setattr(vllm_mod, "_DESTROY_TIMEOUT_S", 0.05)

    class Pipeline(_FakePipeline):
        def destroy(self):
            release.wait(10)

    async def scenario():
        async with _running_backend(monkeypatch, pipeline=Pipeline()) as (backend, _states):
            await backend.shutdown()  # gives up after 0.05 s, the thread keeps running
            return backend

    backend = asyncio.run(scenario())  # the loop is closed when this returns
    release.set()
    for thread in threading.enumerate():
        if thread.name == "rhapsody-destroy":
            thread.join(5)
    assert errors == []
    assert not backend.is_initialized


@pytest.mark.asyncio
async def test_cancelling_the_processor_mid_batch_keeps_the_unread_answers_missing(monkeypatch):
    held = threading.Event()
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(hold=held), timeout_s=30) as (
        backend,
        _states,
    ):
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b"]}])
        async with asyncio.timeout(3):
            while not backend.inference_pipeline.threads:  # the batch was sent
                await asyncio.sleep(0.005)
        backend.processor.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await backend.processor
        assert backend._response_queues.late_queues == {backend.fake_queues[0]: 2}
        held.set()
        async with asyncio.timeout(3):
            while backend._response_queues.late_queue_count:
                await asyncio.sleep(0.01)
        assert backend.fake_queues[0].closed


@pytest.mark.asyncio
async def test_shutdown_closes_a_queue_that_never_got_its_answers(monkeypatch):
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(answer=0), timeout_s=0.05) as (
        backend,
        states,
    ):
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b"]}])
        await _wait_terminal(states, 1)
        assert backend._response_queues.late_queue_count == 1  # 2 answers that never come
        await backend.shutdown()
    assert all(queue.closed for queue in backend.fake_queues)
    assert backend._response_queues.late_queue_count == 0
    assert backend._instance_id not in vllm_mod._QUEUE_REGISTRY
    assert not backend.is_initialized


@pytest.mark.asyncio
async def test_shutdown_runs_destroy_off_the_event_loop(monkeypatch):
    seen = {}

    class Pipeline(_FakePipeline):
        def destroy(self):
            seen["thread"] = threading.current_thread()

    async with _running_backend(monkeypatch, pipeline=Pipeline()) as (backend, _states):
        await backend.shutdown()
    assert seen["thread"] is not threading.main_thread()
    assert seen["thread"].daemon


@pytest.mark.asyncio
async def test_shutdown_raises_what_destroy_raised_and_still_closes_the_queues(monkeypatch):
    class Pipeline(_FakePipeline):
        def destroy(self):
            raise ValueError("destroy failed")

    async with _running_backend(monkeypatch, pipeline=Pipeline(answer=0), timeout_s=0.05) as (
        backend,
        states,
    ):
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_terminal(states, 1)
        with pytest.raises(ValueError, match="destroy failed"):
            await backend.shutdown()
    assert all(queue.closed for queue in backend.fake_queues)
    assert backend._instance_id not in vllm_mod._QUEUE_REGISTRY


@pytest.mark.asyncio
async def test_shutdown_goes_on_when_destroy_does_not_return_and_leaves_queues_open(monkeypatch):
    monkeypatch.setattr(vllm_mod, "_DESTROY_TIMEOUT_S", 0.1)
    release = threading.Event()

    class Pipeline(_FakePipeline):
        def destroy(self):
            release.wait(10)  # a worker that never ends

    async with _running_backend(monkeypatch, pipeline=Pipeline(answer=0), timeout_s=0.05) as (
        backend,
        states,
    ):
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_terminal(states, 1)
        await asyncio.wait_for(backend.shutdown(), timeout=5)  # returned although destroy() did not
        assert not any(queue.closed for queue in backend.fake_queues)  # a worker may still use them
        assert not backend.is_initialized
    release.set()  # the daemon thread finishes later and must not fail the process


@pytest.mark.asyncio
async def test_a_cancelled_shutdown_still_clears_the_state(monkeypatch):
    release = threading.Event()

    class Pipeline(_FakePipeline):
        def destroy(self):
            release.wait(10)

    async with _running_backend(monkeypatch, pipeline=Pipeline()) as (backend, _states):
        shutdown = asyncio.create_task(backend.shutdown())
        await asyncio.sleep(0.05)
        shutdown.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await shutdown
        assert not backend.is_initialized
        assert backend._instance_id not in vllm_mod._QUEUE_REGISTRY
    release.set()


def test_a_pickled_backend_gets_fresh_response_queues():
    import pickle

    backend = DragonVllmInferenceBackend(model=_model_config(), use_service=False)
    restored = pickle.loads(pickle.dumps(backend))
    assert restored._response_queues is not backend._response_queues
    assert restored._response_queues.created_queue_count == 0


# ============================================================================
# Phase 8: the failure path of the batch processor
# ============================================================================


def _quiet_unawaited_futures():
    """The backend fails request futures nobody awaits; keep asyncio from logging that."""
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: None)


class _EmptyOnceQueue(FakeQueue):
    """``empty()`` says there is an answer, then ``get_nowait()`` raises ``Empty`` once.

    Dragon documents ``empty()`` as unreliable, so this happens.
    """

    def __init__(self, capacity=None):
        super().__init__(capacity)
        self.raised = False

    def empty(self):
        return False

    def get_nowait(self):
        if not self.raised:
            self.raised = True
            raise stdlib_queue.Empty
        return super().get_nowait()


@pytest.mark.asyncio
async def test_a_queue_that_raises_empty_does_not_fail_the_batch(monkeypatch):
    """R13a: ``Empty`` from get_nowait() means "no answer yet", never a failed batch."""
    async with _running_backend(monkeypatch, queue_class=_EmptyOnceQueue) as (backend, states):
        task = {"uid": "t1", "prompt": ["a", "b"]}
        await backend.submit_tasks([task])
        await _wait_terminal(states, 1)
    assert states[-1] == ("t1", "DONE")
    assert task["response"] == ["re: a", "re: b"]
    assert backend.fake_queues[0].raised  # the Empty really happened
    assert backend._response_queues.late_queue_count == 0  # every answer was read


@pytest.mark.asyncio
async def test_an_exception_object_answer_fails_that_prompts_task(monkeypatch):
    """R13b: Dragon puts ``RuntimeError(...)`` objects in the queue when a worker fails."""
    boom = RuntimeError("Generation failed: out of memory")
    pipeline = _FakePipeline(respond=lambda p: boom if p == "b" else {"assistant": f"re: {p}"})
    async with _running_backend(monkeypatch, pipeline=pipeline) as (backend, states):
        log = _record(backend)
        good, bad = {"uid": "t1", "prompt": "a"}, {"uid": "t2", "prompt": ["b", "c"]}
        await backend.submit_tasks([good, bad])
        await _wait_callbacks(log, 2)

    final = {e[1]: e[2] for e in log if e[0] == "cb" and e[2] in ("DONE", "FAILED")}
    assert final == {"t1": "DONE", "t2": "FAILED"}
    assert bad["exception"] is boom
    assert bad["response"] == ["ERROR: RuntimeError: Generation failed: out of memory", "re: c"]
    assert "exception" not in good
    (failed,) = _events(log, FAILED_EVENT)
    assert failed[2]["error_type"] == "RuntimeError"
    assert failed[2]["timed_out_prompts"] == 0
    assert _events(log, DONE_EVENT) == []


@pytest.mark.asyncio
async def test_an_exception_object_does_not_take_the_place_of_dragons_numbers(monkeypatch):
    boom = RuntimeError("x")
    pipeline = _FakePipeline(
        respond=lambda p: boom if p == "a" else {"assistant": p, "hostname": "n3"}
    )
    async with _running_backend(monkeypatch, pipeline=pipeline) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b"]}])
        await _wait_callbacks(log, 1)
    (failed,) = _events(log, FAILED_EVENT)
    assert failed[2]["dragon_worker_host"] == "n3"  # from the first answer that is a response


@pytest.mark.asyncio
async def test_a_failing_pipeline_ends_the_batch_with_a_failed_event(monkeypatch):
    """B11: the batch that fails on the exception path still gets its end event."""
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(fail=True)) as (b, _s):
        _quiet_unawaited_futures()
        log = _record(b)
        await b.submit_tasks([{"uid": "t1", "prompt": "a"}, {"uid": "t2", "prompt": ["b", "c"]}])
        await _wait_callbacks(log, 2)

    order = [e[1].split(".")[-1] if e[0] == "emit" else e[2] for e in log]
    # The end event comes before the tasks are reported FAILED (their spans are still open).
    assert order == ["RUNNING", "RUNNING", STARTED, FAILED_EVENT, "FAILED", "FAILED"]
    started, failed = _events(log, STARTED)[0][2], _events(log, FAILED_EVENT)[0][2]
    assert failed["batch_id"] == started["batch_id"] == 1
    assert failed["error_type"] == "RuntimeError"
    assert "pipeline down" not in str(failed)  # the class only, never the message
    assert (failed["batch_prompts"], failed["batch_requests"]) == (3, 2)
    assert failed["timed_out_prompts"] == 0
    assert failed["batch_duration_s"] >= 0
    assert [r["task_id"] for r in failed["requests"]] == ["t1", "t2"]
    assert [r["prompt_count"] for r in failed["requests"]] == [1, 2]
    assert all(r["queue_duration_s"] >= 0 for r in failed["requests"])
    assert not any(k.startswith("dragon_") for k in failed)


@pytest.mark.asyncio
async def test_a_failure_before_the_batch_started_emits_no_end_event(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        _quiet_unawaited_futures()

        async def no_queue():
            raise OSError("no shared memory left")

        backend._response_queues.queue_for_batch = no_queue
        log = _record(backend)
        task = {"uid": "t1", "prompt": "a"}
        await backend.submit_tasks([task])
        await _wait_callbacks(log, 1)
    assert _events(log) == []  # no BatchStarted, so no end either
    assert isinstance(task["exception"], OSError)


@pytest.mark.asyncio
async def test_a_failure_after_the_end_event_does_not_emit_a_second_one(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        _quiet_unawaited_futures()
        log = _record(backend)
        seen = []

        def callback(task, state):
            log.append(("cb", task["uid"], state))
            seen.append(state)
            if state == "DONE":
                raise ValueError("a callback broke while results were handed out")

        backend.register_callback(callback)
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}, {"uid": "t2", "prompt": "b"}])
        await _wait_callbacks(log, 2)

    names = [e[1].split(".")[-1] for e in _events(log)]
    assert names == [STARTED, DONE_EVENT]  # BatchDone once, no BatchFailed after it


@pytest.mark.asyncio
async def test_a_timed_out_batch_ends_with_a_failed_event(monkeypatch):
    async with _running_backend(monkeypatch, answer=1) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b", "c"]}])
        await _wait_callbacks(log, 1)
    assert _events(log, DONE_EVENT) == []
    (failed,) = _events(log, FAILED_EVENT)
    assert failed[2]["error_type"] == "TimeoutError"
    assert failed[2]["timed_out_prompts"] == 2
    assert failed[2]["dragon_worker_host"] == "node7"  # the first answer arrived


@pytest.mark.asyncio
async def test_a_batch_with_an_exception_answer_and_a_timeout_names_the_first_failure(monkeypatch):
    boom = ValueError("bad prompt")
    pipeline = _FakePipeline(answer=1, respond=lambda p: boom)
    async with _running_backend(monkeypatch, pipeline=pipeline) as (backend, _states):
        log = _record(backend)
        task = {"uid": "t1", "prompt": ["a", "b", "c"]}
        await backend.submit_tasks([task])
        await _wait_callbacks(log, 1)
    (failed,) = _events(log, FAILED_EVENT)
    assert failed[2]["error_type"] == "ValueError"  # first in prompt order
    assert failed[2]["timed_out_prompts"] == 2  # the timeouts are still counted
    assert task["exception"] is boom


@pytest.mark.asyncio
async def test_a_good_batch_ends_with_a_done_event_only(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_callbacks(log, 1)
    assert len(_events(log, DONE_EVENT)) == 1
    assert _events(log, FAILED_EVENT) == []
    assert "error_type" not in _events(log, DONE_EVENT)[0][2]


@pytest.mark.asyncio
async def test_a_failed_task_keeps_the_exception_object(monkeypatch):
    """B4: the task carries the exception, not its text."""
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(fail=True)) as (b, states):
        _quiet_unawaited_futures()
        task = {"uid": "t1", "prompt": "a"}
        await b.submit_tasks([task])
        await _wait_terminal(states, 1)
    assert isinstance(task["exception"], RuntimeError)
    assert str(task["exception"]) == "pipeline down"


@pytest.mark.asyncio
async def test_a_failed_batch_leaves_the_queued_requests_alone(monkeypatch):
    """B5: only the batch that failed fails; requests that were never sent stay queued."""
    pipeline = _FakePipeline()
    calls = []
    real_query = pipeline.query

    def query(args):
        calls.append(list(args[0]))
        if len(calls) == 1:
            raise RuntimeError("first batch only")
        real_query(args)

    pipeline.query = query
    async with _running_backend(monkeypatch, pipeline=pipeline, max_batch_size=1) as (b, states):
        _quiet_unawaited_futures()
        tasks = [{"uid": f"t{i}", "prompt": f"p{i}"} for i in range(3)]
        await b.submit_tasks(tasks)
        await _wait_terminal(states, 3)
    final = {uid: state for uid, state in states if state in ("DONE", "FAILED")}
    assert final == {"t0": "FAILED", "t1": "DONE", "t2": "DONE"}
    assert tasks[1]["response"] == ["re: p1"]
    assert calls == [["p0"], ["p1"], ["p2"]]


# -- the response-queue bookkeeping on the new paths ------------------------


@pytest.fixture
def give_ups(monkeypatch):
    """Every ``give_up(queue, missing)`` call the backend makes."""
    calls = []
    real = ResponseQueues.give_up

    def spy(self, queue, missing):
        calls.append((queue, missing))
        return real(self, queue, missing)

    monkeypatch.setattr(ResponseQueues, "give_up", spy)
    return calls


@pytest.mark.asyncio
async def test_a_batch_that_fails_while_results_are_handed_out_gives_its_queue_back_once(
    monkeypatch, give_ups
):
    async with _running_backend(monkeypatch) as (backend, states):
        _quiet_unawaited_futures()
        backend.register_callback(lambda task, state: 1 / 0 if state == "DONE" else None)
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b"]}])
        async with asyncio.timeout(5):
            while not give_ups or "t1" in backend._tasks_in_flight:
                await asyncio.sleep(0.005)
        await asyncio.sleep(0.05)  # a second give_up would come in the next iterations
    assert len(give_ups) == 1
    assert give_ups[0][1] == 0  # everything was read: nothing is missing, the queue stays current
    assert backend._response_queues.late_queue_count == 0
    assert len(backend.fake_queues) == 1


@pytest.mark.asyncio
async def test_a_raising_query_gives_back_a_queue_with_nothing_missing(monkeypatch, give_ups):
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(fail=True)) as (b, states):
        _quiet_unawaited_futures()
        await b.submit_tasks([{"uid": "t1", "prompt": ["a", "b"]}])
        await _wait_terminal(states, 1)
    assert [missing for _queue, missing in give_ups] == [0]  # sent was still 0
    assert b._response_queues.late_queue_count == 0


@pytest.mark.asyncio
async def test_a_batch_that_cannot_get_a_queue_gives_nothing_back(monkeypatch, give_ups):
    async with _running_backend(monkeypatch) as (backend, states):
        _quiet_unawaited_futures()

        async def no_queue():
            raise OSError("no shared memory left")

        backend._response_queues.queue_for_batch = no_queue
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        await _wait_terminal(states, 1)
    assert give_ups == []


@pytest.mark.asyncio
async def test_exception_answers_count_as_read_answers(monkeypatch, give_ups):
    pipeline = _FakePipeline(respond=lambda p: RuntimeError(p))
    async with _running_backend(monkeypatch, pipeline=pipeline) as (backend, states):
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b", "c"]}])
        await _wait_terminal(states, 1)
    assert [missing for _queue, missing in give_ups] == [0]  # all three were taken off the queue
    assert backend._response_queues.late_queue_count == 0


@pytest.mark.asyncio
async def test_a_cancelled_batch_gives_its_queue_back_once_and_emits_no_end_event(
    monkeypatch, give_ups
):
    held = threading.Event()
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(hold=held), timeout_s=30) as (
        backend,
        _states,
    ):
        log = _record(backend)
        await backend.submit_tasks([{"uid": "t1", "prompt": ["a", "b"]}])
        async with asyncio.timeout(3):
            while not backend.inference_pipeline.threads:
                await asyncio.sleep(0.005)
        backend.processor.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await backend.processor
        held.set()
    assert [missing for _queue, missing in give_ups] == [2]
    assert [e[1].split(".")[-1] for e in _events(log)] == [STARTED]  # cancelled: no end event


# -- B13: a request without prompts -----------------------------------------


@pytest.mark.asyncio
async def test_generate_without_prompts_is_refused(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, _states):
        with pytest.raises(ValueError, match="at least one prompt"):
            await backend.generate([], timeout=1)
        assert backend._pending_requests == []


@pytest.mark.xfail(
    reason="B13, plain dict tasks: a dict task without prompts is not validated and never "
    "finishes (AITask refuses an empty prompt in its constructor; dict tasks are not a "
    "documented way to submit AI tasks: reported, not fixed)",
    strict=False,
)
@pytest.mark.asyncio
async def test_a_dict_task_without_prompts_finishes(monkeypatch):
    async with _running_backend(monkeypatch) as (backend, states):
        await backend.submit_tasks([{"uid": "t1", "prompt": []}])
        await asyncio.sleep(0.15)
    assert [s for s in states if s[1] in ("DONE", "FAILED")], "the task was never reported"


@pytest.mark.asyncio
async def test_telemetry_switched_on_during_a_batch_gives_that_batch_no_end_event(monkeypatch):
    """The end event pairs with a BatchStarted that was emitted: none was, so no end event."""
    held = threading.Event()
    async with _running_backend(monkeypatch, pipeline=_FakePipeline(hold=held), timeout_s=30) as (
        backend,
        _states,
    ):
        await backend.submit_tasks([{"uid": "t1", "prompt": "a"}])
        async with asyncio.timeout(3):
            while not backend.inference_pipeline.threads:  # sent, with telemetry still off
                await asyncio.sleep(0.005)
        log = _record(backend)  # now telemetry is on (and the callback is the recording one)
        held.set()
        await _wait_callbacks(log, 1)
    assert _events(log) == []


@pytest.mark.asyncio
async def test_a_session_sees_the_exception_of_a_failed_batch(monkeypatch, tmp_path):
    """B4 end to end: the waiter gets the exception object and telemetry names its class."""
    pytest.importorskip("opentelemetry", reason="opentelemetry-sdk not installed")
    from rhapsody.api import AITask
    from rhapsody.api import Session

    async with _running_backend(monkeypatch, pipeline=_FakePipeline(fail=True)) as (backend, _s):
        _quiet_unawaited_futures()
        session = Session(work_dir=str(tmp_path))
        session.add_backend(backend)
        telemetry = await session.start_telemetry(resource_poll_interval=3600)
        events = []
        telemetry.subscribe(events.append)
        task = AITask(prompt="hello", model="test-model")
        await session.submit_tasks([task])
        with pytest.raises(RuntimeError, match="pipeline down"):
            await asyncio.wait_for(task, timeout=10)
        await session.wait_tasks([task], timeout=10)  # wait_tasks does not raise
        await telemetry.stop()

    assert isinstance(task["exception"], RuntimeError)
    (failed,) = [e for e in events if e.event_type == "TaskFailed"]
    assert failed.attributes["error_type"] == "RuntimeError"


def test_state_map_belongs_to_the_backends_own_name(tmp_path):
    """A backend not named "vllm" maps its states under its own name and joins a Session.

    The states are registered under ``self.name``; the map must be looked up under the same name,
    or a Session refuses the backend whenever no backend named "vllm" was registered before.
    """
    from rhapsody.api import Session

    backend = DragonVllmInferenceBackend(
        model=_model_config(), use_service=False, name="llm-own-states"
    )
    assert backend.get_task_states_map().backend_name == "llm-own-states"
    session = Session(work_dir=str(tmp_path))
    session.add_backend(backend)


# ============================================================================
# A start that does not finish: initialize() and shutdown() clean up after it
# ============================================================================


def _starting_backend(monkeypatch, pipeline, **kwargs):
    """A backend whose initialize() builds ``pipeline`` (a FakeInference) over fake queues."""
    monkeypatch.setattr(vllm_mod, "DragonQueue", FakeQueue)
    monkeypatch.setattr(vllm_mod, "Inference", pipeline)
    kwargs.setdefault("use_service", False)
    return DragonVllmInferenceBackend(model=_model_config(), **kwargs)


async def _until(condition, limit=5.0):
    async with asyncio.timeout(limit):
        while not condition():
            await asyncio.sleep(0.005)


def _nothing_left(backend):
    """Nothing of a start is left: not running, no batch processor, no HTTP server, no loader of
    the chat route, no proxy, no queue."""
    processor = backend._batch_processor_task
    return (
        not backend.is_initialized
        and (processor is None or processor.done())
        and backend.runner is None
        and backend.site is None
        and backend._chat_executor is None
        and backend._chat_support is None
        and backend._proxy is None
        and backend._instance_id not in vllm_mod._QUEUE_REGISTRY
    )


def _hang_after_http_start(backend):
    """Make the HTTP server start for real, then hang; returns the event set once it listens."""
    real_start = backend._start_http_server
    listening = asyncio.Event()

    async def start_and_hang():
        await real_start()
        listening.set()
        await asyncio.Event().wait()

    backend._start_http_server = start_and_hang
    return listening


def _port_is_free(port):
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


@pytest.mark.asyncio
async def test_shutdown_after_a_start_cancelled_in_the_pipeline_init_destroys_the_pipeline(
    monkeypatch,
):
    """A cancel cannot stop the thread that builds the pipeline: shutdown() waits for it to end,
    then destroys what it built."""
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)  # vLLM is loading in the init thread
        start.cancel()
        shutdown = asyncio.create_task(backend.shutdown())
        await asyncio.sleep(0.1)
        assert not shutdown.done()  # waiting for the init thread
        assert pipeline.destroy_calls == 0
    finally:
        release.set()
    await asyncio.wait_for(shutdown, 5)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(start, 5)
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_start_cancelled_in_the_pipeline_init_destroys_the_pipeline_by_itself(monkeypatch):
    """``backend = await DragonVllmInferenceBackend(...)`` cancelled leaves the caller no backend to
    shut down: the cancelled start waits for the init thread and destroys the pipeline itself."""
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.ensure_future(backend)
    try:
        await _until(pipeline.entered.is_set)
        start.cancel()
        await asyncio.sleep(0.1)
        assert not start.done()  # still cleaning up
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(5):
            await start
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_second_cancel_ends_the_start_but_not_its_cleanup(monkeypatch):
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        start.cancel()
        await asyncio.sleep(0.05)
        start.cancel()  # the caller does not want to wait for the cleanup
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(1):
                await start
        shutdown = asyncio.create_task(backend.shutdown())
        await asyncio.sleep(0.05)
        assert not shutdown.done()  # it waits for the cleanup, which waits for the init thread
        assert pipeline.destroy_calls == 0
    finally:
        release.set()
    await asyncio.wait_for(shutdown, 5)
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_cancelled_shutdown_does_not_stop_the_cleanup_of_a_cancelled_start(monkeypatch):
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        start.cancel()
        shutdown = asyncio.create_task(backend.shutdown())
        await asyncio.sleep(0.05)
        shutdown.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(shutdown, 5)
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(5):
            await start
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_start_whose_http_server_fails_destroys_the_pipeline(monkeypatch):
    """The pipeline is up and the batch processor runs when the HTTP server fails to start."""
    pipeline = FakeInference()
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        backend = _starting_backend(monkeypatch, pipeline, use_service=True, port=port)
        backend.hostname = "127.0.0.1"
        with pytest.raises(OSError):
            await asyncio.wait_for(backend.initialize(), 5)
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)
    await asyncio.wait_for(backend.shutdown(), 5)  # a later shutdown() finds nothing left to do
    assert pipeline.destroy_calls == 1


@pytest.mark.asyncio
async def test_a_start_cancelled_in_the_http_server_start_stops_everything(monkeypatch):
    pipeline = FakeInference()
    backend = _starting_backend(monkeypatch, pipeline, use_service=True, port=0)
    backend.hostname = "127.0.0.1"
    listening = _hang_after_http_start(backend)
    start = asyncio.create_task(backend.initialize())
    await asyncio.wait_for(listening.wait(), 5)
    port = backend.runner.addresses[0][1]
    assert not _port_is_free(port)
    start.cancel()
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(5):
            await start
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)
    assert _port_is_free(port)


@pytest.mark.asyncio
async def test_a_start_cancelled_while_the_chat_route_loads_drops_its_loader(monkeypatch):
    """With a parser set, the chat route's tokenizer and parsers load as the HTTP server starts; a
    start cancelled then shuts their executor down, with the rest of the start."""
    loading = threading.Event()
    release = threading.Event()

    def load(model, tool_call_parser, reasoning_parser):
        loading.set()
        release.wait(timeout=10)
        raise RuntimeError("no tokenizer here")

    monkeypatch.setattr(vllm_mod, "_load_chat_support", load)
    pipeline = FakeInference()
    backend = _starting_backend(
        monkeypatch, pipeline, use_service=True, port=0, tool_call_parser="hermes"
    )
    backend.hostname = "127.0.0.1"
    listening = _hang_after_http_start(backend)
    start = asyncio.create_task(backend.initialize())
    try:
        await asyncio.wait_for(listening.wait(), 5)
        assert backend._chat_executor is not None
        await _until(loading.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(5):
                await start
        assert pipeline.destroy_calls == 1
        assert _nothing_left(backend)
    finally:
        release.set()


@pytest.mark.asyncio
async def test_a_failed_pipeline_init_raises_its_error_and_destroys_what_it_built(monkeypatch):
    pipeline = FakeInference(init_error=RuntimeError("no GPU left"))
    backend = _starting_backend(monkeypatch, pipeline)
    with pytest.raises(RuntimeError, match="no GPU left"):
        await asyncio.wait_for(backend.initialize(), 5)
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_failing_cleanup_does_not_hide_the_error_of_the_start(monkeypatch, caplog):
    class Pipeline(FakeInference):
        def destroy(self):
            super().destroy()
            raise ValueError("destroy failed")

    pipeline = Pipeline(init_error=RuntimeError("no GPU left"))
    backend = _starting_backend(monkeypatch, pipeline)
    vllm_mod.logger.addHandler(caplog.handler)  # the rhapsody logger may not propagate to root
    try:
        with pytest.raises(RuntimeError, match="no GPU left"):
            await asyncio.wait_for(backend.initialize(), 5)
    finally:
        vllm_mod.logger.removeHandler(caplog.handler)
    assert pipeline.destroy_calls == 1
    assert "destroy failed" in caplog.text  # logged, not lost
    assert _nothing_left(backend)
    assert pipeline.input_queue.closed  # destroy() failed before it closed it


@pytest.mark.asyncio
async def test_shutdown_during_the_pipeline_init_stops_the_start_and_destroys_the_pipeline(
    monkeypatch,
):
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        shutdown = asyncio.create_task(backend.shutdown())
        await asyncio.sleep(0.1)
        assert not shutdown.done()
        assert not start.done()
        assert pipeline.destroy_calls == 0
    finally:
        release.set()
    await asyncio.wait_for(shutdown, 5)
    with pytest.raises(RuntimeError, match="shutdown"):
        await asyncio.wait_for(start, 5)
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting
    assert backend._batch_processor_task is None  # the start stopped before its next step
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_shutdown_during_the_http_server_start_stops_the_start(monkeypatch):
    pipeline = FakeInference()
    backend = _starting_backend(monkeypatch, pipeline, use_service=True, port=0)
    backend.hostname = "127.0.0.1"
    listening = _hang_after_http_start(backend)
    start = asyncio.create_task(backend.initialize())
    await asyncio.wait_for(listening.wait(), 5)
    port = backend.runner.addresses[0][1]
    await asyncio.wait_for(backend.shutdown(), 5)
    with pytest.raises(RuntimeError, match="shutdown"):
        await asyncio.wait_for(start, 5)
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)
    assert _port_is_free(port)


@pytest.mark.asyncio
async def test_two_concurrent_starts_build_one_pipeline(monkeypatch):
    """``submit_tasks()`` starts the backend when it is not running, maybe while a start runs."""
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    first = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        second = asyncio.create_task(backend.initialize())
        await asyncio.sleep(0.05)
    finally:
        release.set()
    assert await asyncio.wait_for(first, 5) is backend
    assert await asyncio.wait_for(second, 5) is backend
    assert pipeline.made == 1
    await asyncio.wait_for(backend.shutdown(), 5)
    assert pipeline.destroy_calls == 1


@pytest.mark.asyncio
async def test_the_backend_starts_again_after_a_failed_start(monkeypatch):
    first = FakeInference(init_error=RuntimeError("no GPU left"))
    backend = _starting_backend(monkeypatch, first)
    with pytest.raises(RuntimeError):
        await asyncio.wait_for(backend.initialize(), 5)
    second = FakeInference()
    monkeypatch.setattr(vllm_mod, "Inference", second)
    assert await asyncio.wait_for(backend.initialize(), 5) is backend
    assert backend.is_initialized
    assert backend.inference_pipeline is second
    assert await asyncio.wait_for(backend.generate(["a"]), 5) == ["re: a"]  # batches work
    await asyncio.wait_for(backend.shutdown(), 5)
    await asyncio.wait_for(backend.shutdown(), 5)  # a second shutdown() does nothing
    assert (first.destroy_calls, second.destroy_calls) == (1, 1)
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_start_that_builds_no_pipeline_does_not_destroy_the_previous_one(monkeypatch):
    old = FakeInference()
    backend = _starting_backend(monkeypatch, old)
    await asyncio.wait_for(backend.initialize(), 5)
    await asyncio.wait_for(backend.shutdown(), 5)

    queues = []

    def broken(config, input_queue):
        queues.append(input_queue)
        raise RuntimeError("bad config")

    monkeypatch.setattr(vllm_mod, "Inference", broken)
    with pytest.raises(RuntimeError, match="bad config"):
        await asyncio.wait_for(backend.initialize(), 5)
    assert old.destroy_calls == 1
    assert _nothing_left(backend)
    assert queues[0].closed  # no destroy() closed it, so the cleanup did


@pytest.mark.asyncio
async def test_a_backend_pickles_while_it_starts(monkeypatch):
    import pickle

    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        restored = pickle.loads(pickle.dumps(backend))
    finally:
        release.set()
    await asyncio.wait_for(start, 5)
    await asyncio.wait_for(backend.shutdown(), 5)
    assert not restored.is_initialized
    assert restored.inference_pipeline is None


class _SlowDestroy(FakeInference):
    """``destroy()`` blocks until ``destroy_release`` is set, like one that joins slow workers."""

    def __init__(self, destroy_release, **kwargs):
        super().__init__(**kwargs)
        self.destroy_release = destroy_release
        self.destroy_entered = threading.Event()
        self.destroy_ended = threading.Event()

    def destroy(self):
        super().destroy()
        self.destroy_entered.set()
        self.destroy_release.wait(timeout=10)
        self.destroy_ended.set()


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["shutdown", "cancel"])
async def test_a_stop_during_the_cleanup_of_a_failed_start_waits_for_that_cleanup(
    monkeypatch, stop
):
    """The start failed on its own and its cleanup is destroying the pipeline: neither shutdown()
    nor a cancel of initialize() may cut that cleanup short."""
    released = threading.Event()
    pipeline = _SlowDestroy(released)
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        backend = _starting_backend(monkeypatch, pipeline, use_service=True, port=port)
        backend.hostname = "127.0.0.1"
        start = asyncio.create_task(backend.initialize())
        try:
            await _until(pipeline.destroy_entered.is_set)  # the HTTP server failed: cleaning up
            if stop == "shutdown":
                stopping = asyncio.create_task(backend.shutdown())
            else:
                start.cancel()
                stopping = start
            await asyncio.sleep(0.1)
            assert not stopping.done()  # it waits for the cleanup
        finally:
            released.set()
    if stop == "shutdown":
        await asyncio.wait_for(stopping, 5)
        with pytest.raises(OSError):  # the start's own error, not a cancel
            await asyncio.wait_for(start, 5)
    else:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)
    assert pipeline.destroy_ended.is_set()
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_shutdown_right_after_initialize_was_called_stops_the_start(monkeypatch):
    pipeline = FakeInference()
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    await asyncio.sleep(0)
    assert backend._start_task is not None  # made, maybe not run yet
    await asyncio.wait_for(backend.shutdown(), 5)
    with pytest.raises(RuntimeError, match="shutdown"):
        await asyncio.wait_for(start, 5)
    assert pipeline.destroy_calls == pipeline.made
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_two_shutdowns_at_once_destroy_the_pipeline_once(monkeypatch):
    released = threading.Event()
    pipeline = _SlowDestroy(released)
    backend = _starting_backend(monkeypatch, pipeline)
    await asyncio.wait_for(backend.initialize(), 5)
    first = asyncio.create_task(backend.shutdown())
    second = asyncio.create_task(backend.shutdown())
    try:
        await _until(pipeline.destroy_entered.is_set)
        await asyncio.sleep(0.05)
        assert not second.done()  # it waits for the same teardown
    finally:
        released.set()
    await asyncio.wait_for(asyncio.gather(first, second), 5)
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_the_cleanup_stops_waiting_for_a_start_that_does_not_end_and_destroys_it_later(
    monkeypatch,
):
    """A start that does not end: the cleanup gives up after ``_PIPELINE_START_WAIT_S``.

    ``Inference.initialize()`` may never return (a worker that died before Dragon's barrier). The
    pipeline is destroyed if it ends later.
    """
    monkeypatch.setattr(vllm_mod, "_PIPELINE_START_WAIT_S", 0.2)
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)  # after the 0.2 s wait
        await asyncio.wait_for(backend.shutdown(), 5)  # nothing left to wait for
        assert pipeline.destroy_calls == 0  # still starting
        assert not pipeline.input_queue.closed  # still in use by the start
        assert _nothing_left(backend)
    finally:
        release.set()
    await _until(lambda: pipeline.destroy_calls == 1)
    assert not pipeline.destroyed_while_starting


@pytest.mark.asyncio
async def test_a_start_made_while_an_abandoned_start_cleans_up_starts_anew(monkeypatch):
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    first = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        first.cancel()
        await asyncio.sleep(0.05)
        first.cancel()  # its caller gave up on it; the cleanup goes on
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(1):
                await first
        second = asyncio.create_task(backend.initialize())
        await asyncio.sleep(0.05)
        assert not second.done()  # waits for that cleanup
    finally:
        release.set()
    assert await asyncio.wait_for(second, 5) is backend
    assert pipeline.made == 2
    assert pipeline.destroy_calls == 1  # the first start's pipeline
    await asyncio.wait_for(backend.shutdown(), 5)
    assert pipeline.destroy_calls == 2


@pytest.mark.asyncio
async def test_a_call_that_waits_for_a_failing_start_gets_its_cause(monkeypatch):
    release = threading.Event()
    pipeline = FakeInference(release=release, init_error=RuntimeError("no GPU left"))
    backend = _starting_backend(monkeypatch, pipeline)
    first = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        second = asyncio.create_task(backend.initialize())
        await asyncio.sleep(0.05)
    finally:
        release.set()
    with pytest.raises(RuntimeError, match="no GPU left"):
        await asyncio.wait_for(first, 5)
    with pytest.raises(RuntimeError, match="did not start") as info:
        await asyncio.wait_for(second, 5)
    assert "no GPU left" in str(info.value.__cause__)
    assert pipeline.made == 1


@pytest.mark.asyncio
async def test_a_shutdown_still_finishes_when_the_one_that_began_the_teardown_is_cancelled(
    monkeypatch,
):
    """Two shutdown() calls at once (``Session.close()`` and a campaign's own cleanup, say).

    The first began the teardown and is cancelled, which cancels the teardown. The second was never
    cancelled: it must not raise ``CancelledError``, and it returns once ``destroy()`` ended.
    """
    released = threading.Event()
    pipeline = _SlowDestroy(released)
    backend = _starting_backend(monkeypatch, pipeline)
    await asyncio.wait_for(backend.initialize(), 5)
    first = asyncio.create_task(backend.shutdown())
    second = asyncio.create_task(backend.shutdown())
    try:
        await _until(pipeline.destroy_entered.is_set)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(first, 5)
        await asyncio.sleep(0.05)
        assert not second.done()  # it waits for destroy() to end
    finally:
        released.set()
    await asyncio.wait_for(second, 5)
    assert pipeline.destroy_ended.is_set()
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)


def test_the_program_ends_only_after_the_cleanup_of_a_cancelled_start_destroyed_the_pipeline(
    monkeypatch,
):
    """``main()`` gives up on a start whose cleanup is inside ``destroy()``, then returns.

    ``asyncio.run()`` then cancels every task left, the cleanup's too: it must still return only
    once ``destroy()`` ended, or the interpreter kills the thread that runs it.
    """
    init_release, destroy_release = threading.Event(), threading.Event()
    pipeline = _SlowDestroy(destroy_release, release=init_release)
    backend = _starting_backend(monkeypatch, pipeline)

    async def main():
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        start.cancel()
        init_release.set()
        await _until(pipeline.destroy_entered.is_set)
        start.cancel()  # the caller stops waiting for the cleanup
        await asyncio.wait([start], timeout=5)
        threading.Timer(0.2, destroy_release.set).start()  # destroy() ends after main() returned

    try:
        asyncio.run(main())
        assert pipeline.destroy_ended.is_set()
    finally:
        init_release.set()
        destroy_release.set()
    assert pipeline.destroy_calls == 1


@pytest.mark.asyncio
async def test_a_cleanup_cancelled_before_it_ran_runs_again(monkeypatch):
    """The start failed after it made the input queue, before the pipeline thread existed, and its
    cleanup was cancelled before its first step (``asyncio.run()`` does that at exit): the cleanup
    runs again, so the input queue is closed and leaves the registry."""
    pipeline = FakeInference()
    backend = _starting_backend(monkeypatch, pipeline)
    make_queue, queues = backend._get_input_queue, []

    def make_queue_then_fail():
        queues.append(make_queue())
        raise RuntimeError("no pipeline config")

    backend._get_input_queue = make_queue_then_fail
    make_teardown, teardowns = backend._teardown_once, []

    def cancel_the_first_teardown():
        task = make_teardown()
        if not teardowns:
            task.cancel()  # before its first step
        teardowns.append(task)
        return task

    backend._teardown_once = cancel_the_first_teardown
    with pytest.raises(RuntimeError, match="no pipeline config"):
        await asyncio.wait_for(backend.initialize(), 5)
    assert len(teardowns) == 2  # it ran again
    assert pipeline.made == 0
    assert queues[0].closed
    assert _nothing_left(backend)


@pytest.mark.asyncio
async def test_a_cancel_and_a_shutdown_as_the_start_finishes_destroy_the_pipeline_once(monkeypatch):
    """The caller's cancel and a shutdown() land in the step where the start finishes: the cancelled
    initialize() and the shutdown() share one teardown."""
    pipeline = FakeInference()
    backend = _starting_backend(monkeypatch, pipeline)
    finish_start, stops = backend._start, []

    async def start_then_get_stopped():
        await finish_start()
        starting.cancel()
        stops.append(asyncio.create_task(backend.shutdown()))

    backend._start = start_then_get_stopped
    starting = asyncio.create_task(backend.initialize())
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(starting, 5)
    await asyncio.wait_for(stops[0], 5)
    assert pipeline.destroy_calls == 1
    assert _nothing_left(backend)


async def _shutdown_during_the_load_then_cancel(monkeypatch):
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)
    starting = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        start = backend._start_task
        stopping = asyncio.create_task(backend.shutdown())  # the start will raise RuntimeError
        await asyncio.sleep(0.05)
        starting.cancel()
        await asyncio.sleep(0.05)
    finally:
        release.set()
    await asyncio.wait_for(stopping, 5)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(starting, 5)
    assert pipeline.destroy_calls == 1
    return start


async def _port_in_use_then_cancel_during_the_cleanup(monkeypatch):
    released = threading.Event()
    pipeline = _SlowDestroy(released)
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        backend = _starting_backend(monkeypatch, pipeline, use_service=True, port=port)
        backend.hostname = "127.0.0.1"
        starting = asyncio.create_task(backend.initialize())
        try:
            await _until(pipeline.destroy_entered.is_set)  # the start raised OSError: cleaning up
            start = backend._start_task
            starting.cancel()
            await asyncio.sleep(0.05)
        finally:
            released.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(starting, 5)
    assert pipeline.destroy_calls == 1
    return start


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario", [_shutdown_during_the_load_then_cancel, _port_in_use_then_cancel_during_the_cleanup]
)
async def test_a_cancelled_initialize_leaves_no_error_of_its_start_unread(monkeypatch, scenario):
    """The caller of initialize() was cancelled while the start ended with an error of its own: a
    shutdown() during the load, or the HTTP port in use.

    asyncio logs "Task exception was never retrieved" for a task whose exception nobody read, when
    the task is collected; ``_log_traceback`` is the flag it checks. The flag, not a garbage
    collection: in the HTTP case a traceback keeps the task alive, so the log never comes even when
    the error is unread.
    """
    start = await scenario(monkeypatch)
    assert start.done()
    assert not start._log_traceback


def test_a_failed_start_whose_caller_gave_up_logs_no_error_when_the_program_ends(monkeypatch):
    """The start failed on its own, and its caller gave up while the cleanup was inside
    ``destroy()``.

    ``asyncio.run()`` then cancels the start at exit: it must not report the start's
    error as an unhandled exception.
    """
    init_release, destroy_release = threading.Event(), threading.Event()
    pipeline = _SlowDestroy(
        destroy_release, release=init_release, init_error=RuntimeError("no GPU")
    )
    backend = _starting_backend(monkeypatch, pipeline)
    reported = []

    async def main():
        asyncio.get_running_loop().set_exception_handler(
            lambda _, context: reported.append(context["message"])
        )
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        init_release.set()  # initialize() raises: the start cleans up
        await _until(pipeline.destroy_entered.is_set)
        start.cancel()
        await asyncio.sleep(0.05)
        start.cancel()  # the caller gives up on the start
        await asyncio.wait([start], timeout=5)
        threading.Timer(0.2, destroy_release.set).start()  # destroy() ends after main() returned

    try:
        asyncio.run(main())
        gc.collect()
    finally:
        init_release.set()
        destroy_release.set()
    assert reported == []
    assert pipeline.destroy_ended.is_set()
    assert pipeline.destroy_calls == 1


def test_a_pipeline_up_after_the_cleanup_gave_up_is_destroyed_before_the_program_ends(monkeypatch):
    """vLLM finishes loading after the cleanup stopped waiting for it and after ``main()``
    returned: the program must not end while that pipeline's ``destroy()`` runs."""
    monkeypatch.setattr(vllm_mod, "_PIPELINE_START_WAIT_S", 0.1)
    init_release, destroy_release = threading.Event(), threading.Event()
    pipeline = _SlowDestroy(destroy_release, release=init_release)
    backend = _starting_backend(monkeypatch, pipeline)

    async def main():
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)  # after the 0.1 s wait
        assert pipeline.destroy_calls == 0  # still loading
        threading.Timer(0.1, init_release.set).start()
        threading.Timer(0.3, destroy_release.set).start()

    try:
        asyncio.run(main())
        assert pipeline.destroy_ended.is_set()
    finally:
        init_release.set()
        destroy_release.set()
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting


def test_a_pipeline_up_after_the_event_loop_closed_is_still_destroyed(monkeypatch):
    """The program runs its own loop and closes it while vLLM is still loading (after the cleanup
    stopped waiting): nothing on the loop is left to destroy the pipeline once it is up."""
    monkeypatch.setattr(vllm_mod, "_PIPELINE_START_WAIT_S", 0.1)
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)

    async def main():
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)

    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()  # it does not wait for the thread that loads vLLM
        release.set()
    deadline = time.monotonic() + 5
    while pipeline.destroy_calls == 0 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting


@pytest.mark.asyncio
async def test_an_inference_that_fails_after_the_cleanup_gave_up_closes_the_input_queue(
    monkeypatch, caplog
):
    """``Inference()`` itself fails, after the cleanup stopped waiting for it: no pipeline, so no
    ``destroy()`` closes the input queue.

    The error is logged: nobody else sees it.
    """
    monkeypatch.setattr(vllm_mod, "_PIPELINE_START_WAIT_S", 0.1)
    entered, release, queues = threading.Event(), threading.Event(), []

    def inference(config, input_queue):
        queues.append(input_queue)
        entered.set()
        release.wait(timeout=10)
        raise RuntimeError("cannot reach the workers")

    backend = _starting_backend(monkeypatch, inference)
    vllm_mod.logger.addHandler(caplog.handler)  # the rhapsody logger may not propagate to root
    start = asyncio.create_task(backend.initialize())
    try:
        await _until(entered.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)
        assert not queues[0].closed  # still in use by the start
        assert _nothing_left(backend)
        release.set()
        await _until(lambda: queues[0].closed)
    finally:
        release.set()
        vllm_mod.logger.removeHandler(caplog.handler)
    assert "cannot reach the workers" in caplog.text


async def _fail_on_its_own(pipeline, init_release, backend):
    init_release.set()  # Inference.initialize() raises: the start cleans up
    await _until(pipeline.destroy_entered.is_set)
    return "no GPU left"


async def _stopped_by_shutdown(pipeline, init_release, backend):
    asyncio.create_task(backend.shutdown())
    await asyncio.sleep(0.05)
    init_release.set()
    return "shutdown"


@pytest.mark.asyncio
@pytest.mark.parametrize("end", [_fail_on_its_own, _stopped_by_shutdown])
async def test_a_waiting_call_keeps_the_cause_when_the_first_caller_is_cancelled(monkeypatch, end):
    """A second initialize() waits for a start that fails on its own, or that a shutdown() stops;
    then the first caller is cancelled, so the start ends cancelled.

    The second call's error still has the start's error as its cause.
    """
    init_release, destroy_release = threading.Event(), threading.Event()
    pipeline = _SlowDestroy(
        destroy_release, release=init_release, init_error=RuntimeError("no GPU left")
    )
    backend = _starting_backend(monkeypatch, pipeline)
    first = asyncio.create_task(backend.initialize())
    try:
        await _until(pipeline.entered.is_set)
        second = asyncio.create_task(backend.initialize())
        await asyncio.sleep(0.05)
        cause = await end(pipeline, init_release, backend)
        first.cancel()
        await asyncio.sleep(0.05)
    finally:
        init_release.set()
        destroy_release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(first, 5)
    with pytest.raises(RuntimeError, match="did not start") as info:
        await asyncio.wait_for(second, 5)
    assert cause in str(info.value.__cause__)
    assert pipeline.made == 1


def test_a_late_destroy_that_hangs_holds_the_program_at_most_the_destroy_timeout(monkeypatch):
    """The pipeline of a start whose cleanup gave up is destroyed by its own thread, which the
    program waits for at exit: no longer than ``_DESTROY_TIMEOUT_S`` if ``destroy()`` hangs."""
    monkeypatch.setattr(vllm_mod, "_PIPELINE_START_WAIT_S", 0.1)
    monkeypatch.setattr(vllm_mod, "_DESTROY_TIMEOUT_S", 0.2)
    init_release, destroy_release = threading.Event(), threading.Event()
    pipeline = _SlowDestroy(destroy_release, release=init_release)  # destroy() blocks 10 s
    backend = _starting_backend(monkeypatch, pipeline)

    async def main():
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)
        init_release.set()  # vLLM finishes loading as the program ends

    began = time.monotonic()
    try:
        asyncio.run(main())
        took = time.monotonic() - began
        assert pipeline.destroy_entered.is_set()
        assert not pipeline.destroy_ended.is_set()
        assert not pipeline.input_queue.closed  # destroy() may still use it
    finally:
        init_release.set()
        destroy_release.set()
    assert took < 5


def test_a_pipeline_up_after_the_loop_closed_during_the_wait_is_still_destroyed(monkeypatch):
    """The program gives up on the start and closes its own loop while the cleanup still waits for
    vLLM to load (within ``_PIPELINE_START_WAIT_S``): that cleanup cannot run any more, so the
    thread that loads vLLM destroys the pipeline."""
    release = threading.Event()
    pipeline = FakeInference(release=release)
    backend = _starting_backend(monkeypatch, pipeline)

    async def main():
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        start.cancel()
        await asyncio.sleep(0.05)
        start.cancel()  # the caller gives up; the cleanup still waits for the thread
        await asyncio.wait([start], timeout=1)

    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
        release.set()
    deadline = time.monotonic() + 5
    while pipeline.destroy_calls == 0 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert pipeline.destroy_calls == 1
    assert not pipeline.destroyed_while_starting
    # The start, still pending on the closed loop, is closed when collected: quietly.
    unraisable = []
    previous_hook = sys.unraisablehook
    sys.unraisablehook = lambda report: unraisable.append(repr(report.exc_value))
    try:
        main = backend = None  # drop the last references to the start
        gc.collect()
    finally:
        sys.unraisablehook = previous_hook
    assert unraisable == []


@pytest.mark.asyncio
async def test_a_start_that_fails_as_the_cleanup_gives_up_leaves_no_error_unread(monkeypatch):
    """The thread that loads vLLM fails just as the cleanup's wait runs out: the cleanup goes on as
    if in time, and the thread's error is read, so asyncio reports nothing."""
    monkeypatch.setattr(vllm_mod, "_PIPELINE_START_WAIT_S", 0.1)
    release = threading.Event()
    pipeline = FakeInference(release=release, init_error=RuntimeError("late failure"))
    backend = _starting_backend(monkeypatch, pipeline)
    abandon = vllm_mod._PipelineBuild.abandon

    def abandon_as_the_thread_ends(build):
        release.set()
        deadline = time.monotonic() + 5
        while not build._ended and time.monotonic() < deadline:  # the thread is at its very end
            time.sleep(0.001)
        assert build._ended
        return abandon(build)

    monkeypatch.setattr(vllm_mod._PipelineBuild, "abandon", abandon_as_the_thread_ends)
    loop = asyncio.get_running_loop()
    reported = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _, context: reported.append(context["message"]))
    try:
        start = asyncio.create_task(backend.initialize())
        await _until(pipeline.entered.is_set)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(start, 5)
        del start
        await asyncio.sleep(0.1)
        gc.collect()
    finally:
        loop.set_exception_handler(previous)
    assert reported == []
    assert pipeline.destroy_calls == 1  # by the cleanup, as if in time
