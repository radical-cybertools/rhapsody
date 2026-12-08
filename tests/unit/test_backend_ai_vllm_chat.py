"""The backend's ``/v1/chat/completions`` route in its three modes.

The model pieces (tokenizer, vLLM's parsers) are the fakes of ``fake_chat``, loaded through
``vllm._load_chat_support``; Dragon is ``fake_dragon``'s pipeline (pre-batch) or a fake proxy (the
per-request modes). Requests go through a real aiohttp server, as an agent's HTTP client sends
them.
"""

import asyncio
import contextlib
import copy
import json
import time
from types import SimpleNamespace

import pytest

pytest.importorskip(
    "dragon.ai.inference",
    reason="dragon.ai.inference (dragonhpc[ai]) is required for DragonVllmInferenceBackend tests",
)

from aiohttp import web
from aiohttp.test_utils import TestClient
from aiohttp.test_utils import TestServer
from fake_chat import AGENT_REQUEST
from fake_chat import FakeTokenizer
from fake_chat import chat_support
from fake_dragon import FakePipeline
from fake_dragon import model_config
from fake_dragon import prompt_tokens
from fake_dragon import running_backend

from rhapsody.backends.ai import vllm as vllm_mod
from rhapsody.backends.ai.config import BatchingConfig
from rhapsody.backends.ai.config import GuardrailsConfig
from rhapsody.backends.ai.vllm import DragonVllmInferenceBackend

REQUIRED_REPLY = '[{"name": "esmacs_cg", "parameters": {"compound": "c004211"}}]'
TOOL = AGENT_REQUEST["tools"][0]


def simple(**fields):
    return {"model": "m", "messages": [{"role": "user", "content": "hi"}], **fields}


def use_support(monkeypatch, support=None, error=None):
    """Make the backend load ``support`` (or fail with ``error``)."""

    def load(model, tool_call_parser, reasoning_parser):
        if error is not None:
            raise error
        return support or chat_support()

    monkeypatch.setattr(vllm_mod, "_load_chat_support", load)


@contextlib.asynccontextmanager
async def http_client(backend):
    app = web.Application()
    app.router.add_post("/v1/chat/completions", backend._handle_chat_completions)
    async with TestClient(TestServer(app)) as client:
        yield client


async def post(client, body, headers=None):
    response = await client.post("/v1/chat/completions", json=body, headers=headers or {})
    return response.status, await response.json()


def required_reply(prompt, item):
    return {
        "assistant": REQUIRED_REPLY,
        "finish_reason": "stop",
        "total_prompt_tokens": prompt_tokens(prompt),
        "total_output_tokens": 17,
        "hostname": "node7",
    }


# ============================================================================
# Pre-batch
# ============================================================================


async def test_prebatch_serves_the_agent_request(monkeypatch):
    """The agents' request: the rendered prompt as text (vLLM tokenizes it to the template's token
    ids), the tool schema, vLLM's sampling, and the reply's tool calls in OpenAI's shape."""
    support = chat_support()
    use_support(monkeypatch, support)
    ids, text = support.render(support.prepare(AGENT_REQUEST).request)
    pipeline = FakePipeline(chat_respond=required_reply)
    async with running_backend(monkeypatch, pipeline=pipeline) as (backend, _):
        async with http_client(backend) as client:
            status, out = await post(client, AGENT_REQUEST)

    assert status == 200, out
    (item,) = pipeline.input_queue.items
    assert pipeline.queries == []  # not through query(): that would wrap the prompt in messages
    assert item[1] == [text]
    assert pipeline.engine_prompts == [text]  # one prompt, the template's text: not re-rendered
    assert support.tokenizer.encode(text, add_special_tokens=True) == ids  # as vLLM tokenizes it
    n = len(ids)
    assert item[0] == ["Job T2/d5, stage cg. Compounds: c004211, c051877."]  # for the guardrails
    assert item[4] is None  # the tools are in the rendered prompt
    assert item[5]["type"] == "array" and item[5]["minItems"] == 1
    assert item[8] == {
        "temperature": 0,
        "top_p": 0.95,
        "top_k": 20,
        "repetition_penalty": 1.0,
        "max_tokens": 512,
        "seed": 0,
    }
    choice = out["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    (call,) = choice["message"]["tool_calls"]
    assert call["type"] == "function"
    assert call["function"] == {"name": "esmacs_cg", "arguments": '{"compound": "c004211"}'}
    assert out["usage"] == {"prompt_tokens": n, "completion_tokens": 17, "total_tokens": n + 17}


async def test_prebatch_batches_only_requests_that_share_sampling_and_schema(monkeypatch):
    use_support(monkeypatch)
    pipeline = FakePipeline()
    async with running_backend(
        monkeypatch, pipeline=pipeline, max_batch_wait_ms=100, timeout_s=2
    ) as (
        backend,
        _,
    ):
        async with http_client(backend) as client:
            results = await asyncio.gather(
                post(client, simple(temperature=0, seed=1)),
                post(client, simple(temperature=0, seed=1)),
                post(client, simple(temperature=0.7, seed=1)),
                backend.generate(["plain"]),
            )

    assert [r[0] for r in results[:3]] == [200, 200, 200]
    assert results[3] == ["re: plain"]
    assert pipeline.queries == [["plain"]]  # plain prompts still go through query()
    sizes = sorted(len(item[1]) for item in pipeline.input_queue.items)
    assert sizes == [1, 2]
    assert all(isinstance(prompt, str) for prompt in pipeline.engine_prompts)
    temperatures = sorted(item[8]["temperature"] for item in pipeline.input_queue.items)
    assert temperatures == [0, 0.7]
    assert all(r[1]["choices"][0]["message"]["content"] == "ok" for r in results[:3])


async def test_prebatch_requests_without_max_tokens_share_an_item(monkeypatch):
    """Their max_tokens is the context their prompt leaves: the item carries the largest, as vLLM
    stops each sequence at the context."""
    support = chat_support(max_model_len=64)
    use_support(monkeypatch, support)
    long = simple(temperature=0)
    long["messages"][0]["content"] = "many words " * 10
    limits = [support.prepare(b).max_tokens for b in (simple(temperature=0), long)]
    assert limits[0] > limits[1]
    pipeline = FakePipeline()
    async with running_backend(
        monkeypatch, pipeline=pipeline, max_batch_wait_ms=100, timeout_s=2
    ) as (backend, _):
        async with http_client(backend) as client:
            results = await asyncio.gather(post(client, simple(temperature=0)), post(client, long))
    assert [r[0] for r in results] == [200, 200]
    (item,) = pipeline.input_queue.items
    assert len(item[1]) == 2
    assert item[8]["max_tokens"] == limits[0]


async def test_prebatch_zero_wait_sends_a_lone_request_at_once(monkeypatch):
    use_support(monkeypatch)
    async with running_backend(monkeypatch, max_batch_wait_ms=0) as (backend, _):
        async with http_client(backend) as client:
            await post(client, simple())  # the first one waits for the tokenizer
            start = time.perf_counter()
            status, _ = await post(client, simple())
            elapsed = time.perf_counter() - start
    assert status == 200
    assert elapsed < 0.25, elapsed

    async with running_backend(monkeypatch, max_batch_wait_ms=400) as (backend, _):
        async with http_client(backend) as client:
            await post(client, simple())
            start = time.perf_counter()
            await post(client, simple())
            assert time.perf_counter() - start >= 0.4


async def test_prebatch_groups_that_cannot_share_an_item_wait_one_window_in_all(monkeypatch):
    """Requests that differ in seed go in items of their own, one after another.

    Each waits the window from its own arrival, not a new window after the item before it: N groups
    finish in about one window plus N generations, not N windows.
    """
    use_support(monkeypatch)
    pipeline = FakePipeline(delay=0.05)  # 50 ms per generation
    n, window = 5, 0.2
    async with running_backend(
        monkeypatch, pipeline=pipeline, max_batch_wait_ms=window * 1000, timeout_s=2
    ) as (backend, _):
        async with http_client(backend) as client:
            await post(client, simple())  # the first one waits for the tokenizer
            pipeline.input_queue.items.clear()
            start = time.perf_counter()
            results = await asyncio.gather(
                *(post(client, simple(temperature=0, seed=seed)) for seed in range(n))
            )
            elapsed = time.perf_counter() - start
    assert [r[0] for r in results] == [200] * n
    assert sorted(item[8]["seed"] for item in pipeline.input_queue.items) == list(range(n))
    # One window and n generations is 0.45 s; a window per group would be n * 0.25 = 1.25 s.
    assert elapsed < window + n * 0.05 + 0.3, elapsed


async def test_prebatch_a_request_cancelled_before_its_batch_is_never_sent(monkeypatch):
    """A client that goes away (aiohttp cancels the handler) while its request waits for the
    batch window: the request leaves the pending list, and Dragon never gets it."""
    support = chat_support()
    use_support(monkeypatch, support)
    pipeline = FakePipeline()
    async with running_backend(
        monkeypatch, pipeline=pipeline, max_batch_wait_ms=200, timeout_s=2
    ) as (backend, _):
        prepared = support.prepare(simple(temperature=0), text_prompt=True)
        task = asyncio.create_task(backend._chat_generate(prepared))
        await asyncio.sleep(0.02)
        assert [req.chat for req in backend._pending_requests] == [prepared]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert backend._pending_requests == []
        await asyncio.sleep(0.3)  # past the batch window
    assert pipeline.input_queue.items == []


async def test_prebatch_sends_a_llama_style_prompt_without_the_bos_vllm_adds(monkeypatch):
    """A template that starts with the BOS its tokenizer adds again: the text goes without it."""
    tokenizer = FakeTokenizer(bos_token="<s>", template_bos=True)
    support = chat_support(tokenizer=tokenizer)
    use_support(monkeypatch, support)
    ids, text = support.render(support.prepare(simple()).request)
    pipeline = FakePipeline()
    async with running_backend(monkeypatch, pipeline=pipeline) as (backend, _):
        async with http_client(backend) as client:
            status, out = await post(client, simple())

    assert status == 200, out
    assert text.startswith("<s>") and ids[0] == 0
    (item,) = pipeline.input_queue.items
    assert item[1] == [text[len("<s>") :]]
    assert tokenizer.encode(item[1][0], add_special_tokens=True) == ids
    assert out["usage"]["prompt_tokens"] == len(ids)


async def test_prebatch_sends_a_prompt_no_text_gives_alone_with_its_token_ids(monkeypatch):
    """A tokenizer that adds a BOS the template lacks: no text tokenizes to the template's ids, so
    each request is a single item with its token ids, never a pre-batch of token-id dicts (Dragon
    reads that as one conversation)."""
    support = chat_support(tokenizer=FakeTokenizer(bos_token="<s>"))
    use_support(monkeypatch, support)
    ids = support.prepare(simple(temperature=0)).prompt_token_ids
    pipeline = FakePipeline()
    async with running_backend(
        monkeypatch, pipeline=pipeline, max_batch_wait_ms=100, timeout_s=2
    ) as (backend, _):
        async with http_client(backend) as client:
            results = await asyncio.gather(
                post(client, simple(temperature=0)), post(client, simple(temperature=0))
            )

    assert [r[0] for r in results] == [200, 200]
    assert [item[:2] for item in pipeline.input_queue.items] == [
        ("hi", {"prompt_token_ids": ids}),
        ("hi", {"prompt_token_ids": ids}),
    ]
    assert pipeline.engine_prompts == [{"prompt_token_ids": ids}] * 2
    assert all(item[8]["temperature"] == 0 for item in pipeline.input_queue.items)


async def test_prebatch_with_guardrails_refuses_chat(monkeypatch):
    """Dragon's guardrails worker drops a pre-batch item's schema and answers the prompts it refuses
    before the others, so the batch's replies would reach the wrong requests."""
    use_support(monkeypatch)
    pipeline = FakePipeline()
    guardrails = GuardrailsConfig(enabled=True)
    async with running_backend(monkeypatch, pipeline=pipeline, guardrails=guardrails) as (
        backend,
        _,
    ):
        async with http_client(backend) as client:
            plain = await post(client, simple())
            required = await post(client, AGENT_REQUEST)
    for status, out in (plain, required):
        assert status == 400
        assert "guardrails" in out["error"]["message"]
    assert pipeline.input_queue.items == []


@pytest.mark.parametrize("wait", [-1, "10", None, True])
def test_max_batch_wait_ms_must_be_a_number_not_below_zero(wait):
    with pytest.raises(ValueError, match="max_batch_wait_ms"):
        DragonVllmInferenceBackend(model=model_config(), max_batch_wait_ms=wait)


async def test_prebatch_without_per_request_sampling(monkeypatch):
    """PyPI dragonhpc 0.15.0: no sampling override, no counts in the reply.

    The item has no slot 8, the route counts the reply's tokens, and a sampling field is refused.
    """
    use_support(monkeypatch, chat_support(per_request_sampling=False, pipeline_max_tokens=100))

    def old_reply(prompt, item):
        return {"assistant": "two words", "model_inference_latency": 0.1, "hostname": "node7"}

    pipeline = FakePipeline(chat_respond=old_reply)
    async with running_backend(monkeypatch, pipeline=pipeline) as (backend, _):
        async with http_client(backend) as client:
            status, out = await post(client, simple())
            refused_status, refused = await post(client, simple(temperature=0))

    assert status == 200
    (item,) = pipeline.input_queue.items
    assert len(item) == 8
    assert out["choices"][0]["finish_reason"] == "stop"
    assert out["usage"]["completion_tokens"] == 3
    assert refused_status == 400
    assert "cannot take sampling parameters per request" in refused["error"]["message"]


@pytest.mark.parametrize(
    ("answer", "status", "message"),
    [
        (ValueError("Input length (9000) exceeds"), 400, "Input length (9000) exceeds"),
        (RuntimeError("worker died"), 500, "RuntimeError: worker died"),
    ],
)
async def test_prebatch_dragon_errors(monkeypatch, answer, status, message):
    use_support(monkeypatch)
    pipeline = FakePipeline(chat_respond=lambda prompt, item: answer)
    async with running_backend(monkeypatch, pipeline=pipeline) as (backend, _):
        async with http_client(backend) as client:
            got_status, out = await post(client, simple())
    assert got_status == status
    assert message in out["error"]["message"]
    assert out["error"]["code"] == status


async def test_prebatch_dragon_s_failure_text_is_500(monkeypatch):
    """PyPI dragonhpc 0.15.0 answers a failed generation with a text reply, not an exception.

    A "required" request would read it as no tool calls: the route answers 500 instead, without the
    traceback.
    """
    use_support(monkeypatch, chat_support(per_request_sampling=False))
    failure = (
        "LLM inference failed. Please try again later. Exception: CUDA out of memory\n"
        "Traceback: File engine.py, line 9"
    )
    pipeline = FakePipeline(chat_respond=lambda prompt, item: {"assistant": failure})
    async with running_backend(monkeypatch, pipeline=pipeline) as (backend, _):
        async with http_client(backend) as client:
            # without its sampling fields, which that build refuses
            body = {k: v for k, v in AGENT_REQUEST.items() if k not in _SAMPLING}
            status, out = await post(client, body)
    assert status == 500
    assert "CUDA out of memory" in out["error"]["message"]
    assert "Traceback" not in out["error"]["message"]
    assert len(pipeline.input_queue.items) == 1


_SAMPLING = ("temperature", "seed", "max_tokens")


async def test_prebatch_no_reply_in_time_is_504(monkeypatch):
    use_support(monkeypatch)
    pipeline = FakePipeline(chat_respond=lambda prompt, item: None, delay=1.0)
    async with running_backend(monkeypatch, pipeline=pipeline, timeout_s=0.1) as (backend, _):
        async with http_client(backend) as client:
            status, out = await post(client, simple())
    assert status == 504
    assert out["error"]["code"] == 504


async def test_prebatch_pipeline_failure_is_500(monkeypatch):
    use_support(monkeypatch)
    async with running_backend(monkeypatch, pipeline=FakePipeline(fail=True)) as (backend, _):
        async with http_client(backend) as client:
            status, out = await post(client, simple())
    assert status == 500
    assert "pipeline down" in out["error"]["message"]


# ============================================================================
# The per-request modes
# ============================================================================


class ChatProxy:
    """Stands in for DragonQueueLLMProxy: records each chat() and answers a ChatResult."""

    def __init__(self, text=REQUIRED_REPLY, error=None, hang=False):
        self.text = text
        self.error = error
        self.hang = hang
        self.calls = []

    async def chat(
        self, messages, tools=None, json_schema=None, continue_final_message=False, **kw
    ):
        self.calls.append({"messages": messages, "tools": tools, "json_schema": json_schema, **kw})
        if self.hang:
            await asyncio.Event().wait()
        if self.error is not None:
            raise self.error
        return SimpleNamespace(
            text=self.text, finish_reason="stop", prompt_tokens=40, output_tokens=9
        )

    async def shutdown(self):
        pass


MODES = {
    "dynamic": (BatchingConfig(enabled=True, batch_type="dynamic"), {}),
    "streaming": (BatchingConfig(enabled=False), {"use_async_streaming": True}),
}


@contextlib.asynccontextmanager
async def per_request_backend(mode, proxy, guardrails=None):
    batching, options = MODES[mode]
    backend = DragonVllmInferenceBackend(
        model=model_config(**options),
        batching=batching,
        guardrails=guardrails,
        use_service=False,
    )
    backend._proxy = proxy
    backend.inference_pipeline = FakePipeline()
    backend.is_initialized = True
    try:
        async with http_client(backend) as client:
            yield client
    finally:
        await backend.shutdown()


@pytest.mark.parametrize("mode", sorted(MODES))
async def test_per_request_modes_send_token_ids_with_sampling_and_schema(monkeypatch, mode):
    use_support(monkeypatch)
    proxy = ChatProxy()
    async with per_request_backend(mode, proxy) as client:
        status, out = await post(client, AGENT_REQUEST, headers={"X-Request-Id": "r1"})

    assert status == 200, out
    (call,) = proxy.calls
    assert set(call["messages"]) == {"prompt_token_ids"}
    assert call["tools"] is None
    assert call["json_schema"]["type"] == "array"
    assert call["sampling_params_override"]["max_tokens"] == 512
    assert call["sampling_params_override"]["temperature"] == 0
    assert call["return_usage"] is True
    assert out["id"] == "chatcmpl-r1"
    assert out["choices"][0]["finish_reason"] == "tool_calls"
    assert out["choices"][0]["message"]["tool_calls"][0]["function"]["name"] == "esmacs_cg"
    n = len(call["messages"]["prompt_token_ids"])
    assert out["usage"] == {"prompt_tokens": n, "completion_tokens": 9, "total_tokens": n + 9}


@pytest.mark.parametrize("mode", sorted(MODES))
async def test_per_request_modes_errors(monkeypatch, mode):
    use_support(monkeypatch)
    async with per_request_backend(mode, ChatProxy(error=ValueError("bad override"))) as client:
        status, out = await post(client, simple())
    assert (status, out["error"]["message"]) == (400, "bad override")

    monkeypatch.setattr(vllm_mod, "_BATCH_RESPONSE_TIMEOUT_S", 0.05)
    async with per_request_backend(mode, ChatProxy(hang=True)) as client:
        status, out = await post(client, simple())
    assert status == 504


async def test_dynamic_batching_with_guardrails_refuses_chat(monkeypatch):
    use_support(monkeypatch)
    proxy = ChatProxy()
    async with per_request_backend("dynamic", proxy, GuardrailsConfig(enabled=True)) as client:
        status, out = await post(client, simple())
    assert status == 400
    assert "guardrails" in out["error"]["message"]
    assert proxy.calls == []


# ============================================================================
# Errors before Dragon
# ============================================================================


async def test_bad_requests_get_vllm_error_bodies(monkeypatch):
    use_support(monkeypatch, chat_support(tool_call_parser=None))
    pipeline = FakePipeline()
    async with running_backend(monkeypatch, pipeline=pipeline) as (backend, _):
        async with http_client(backend) as client:
            no_parser = await post(client, copy.deepcopy(AGENT_REQUEST))
            stream = await post(client, simple(stream=True))
            response = await client.post("/v1/chat/completions", data="{not json")
            not_json = (response.status, await response.json())
    assert no_parser[0] == 400
    assert no_parser[1]["error"]["message"].startswith('tool_choice="required" requires')
    assert no_parser[1]["error"]["type"] == "BadRequestError"
    assert stream == (400, stream[1])
    assert stream[1]["error"]["message"] == "`stream` is not supported by this server"
    assert not_json[0] == 400
    assert pipeline.input_queue.items == []


async def test_a_failed_load_answers_500_and_says_why(monkeypatch):
    use_support(monkeypatch, error=OSError("no tokenizer files"))
    async with running_backend(monkeypatch) as (backend, _):
        async with http_client(backend) as client:
            status, out = await post(client, simple())
    assert status == 500
    assert "no tokenizer files" in out["error"]["message"]


async def test_the_next_request_loads_again_after_a_failed_load(monkeypatch):
    """A Hugging Face hub error at start passes: the request that got it answers 500, the next
    one loads again and is served."""
    loads = []

    def load(model, tool_call_parser, reasoning_parser):
        loads.append(model.model_name)
        if len(loads) == 1:
            raise OSError("hub unreachable")
        return chat_support()

    monkeypatch.setattr(vllm_mod, "_load_chat_support", load)
    async with running_backend(monkeypatch) as (backend, _):
        async with http_client(backend) as client:
            failed = await post(client, simple())
            await asyncio.sleep(0)  # the load's done callback
            served = await post(client, simple())
    assert failed[0] == 500 and "hub unreachable" in failed[1]["error"]["message"]
    assert served[0] == 200
    assert len(loads) == 2


async def test_the_model_loads_once_for_all_requests(monkeypatch):
    loads = []

    def load(model, tool_call_parser, reasoning_parser):
        loads.append((model.model_name, tool_call_parser, reasoning_parser))
        time.sleep(0.05)
        return chat_support()

    monkeypatch.setattr(vllm_mod, "_load_chat_support", load)
    async with running_backend(
        monkeypatch, tool_call_parser="hermes", reasoning_parser="qwen3"
    ) as (backend, _):
        async with http_client(backend) as client:
            results = await asyncio.gather(*(post(client, simple()) for _ in range(5)))
    assert [r[0] for r in results] == [200] * 5
    assert loads == [("test-model", "hermes", "qwen3")]


@pytest.mark.parametrize(
    ("parsers", "loads_at_start"),
    [({"tool_call_parser": "hermes"}, True), ({"reasoning_parser": "qwen3"}, True), ({}, False)],
)
async def test_the_model_loads_at_server_start_only_with_a_parser(
    monkeypatch, parsers, loads_at_start
):
    """Transformers and vLLM cost about 0.8 GB in the backend's process: a backend without a parser
    loads them only when a chat request comes, so /generate alone never does."""
    loads = []

    def load(model, tool_call_parser, reasoning_parser):
        loads.append((tool_call_parser, reasoning_parser))
        return chat_support(tool_call_parser=tool_call_parser)

    monkeypatch.setattr(vllm_mod, "_load_chat_support", load)
    async with running_backend(monkeypatch, **parsers) as (backend, _):
        backend.hostname, backend.port = "127.0.0.1", 0
        await backend._start_http_server()
        try:
            started = backend._chat_support is not None
            if started:
                await backend._chat_support
            async with http_client(backend) as client:
                status, _ = await post(client, simple())
        finally:
            await backend.runner.cleanup()
    assert started is loads_at_start
    assert status == 200
    assert len(loads) == 1


def test_pickled_backend_drops_the_chat_route_state():
    import pickle

    backend = DragonVllmInferenceBackend(model=model_config(), tool_call_parser="hermes")
    backend._chat_support = object()
    clone = pickle.loads(pickle.dumps(backend))
    assert clone._chat_support is None
    assert clone.tool_call_parser == "hermes"
