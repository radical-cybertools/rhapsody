# AI-HPC

RHAPSODY provides a seamless integration with high-performance AI inference infrastructure.

## Dragon-VLLM Inference Backend

The Dragon-VLLM integration provides a high-performance inference backend that combines Dragon's distributed computing capabilities with vLLM's efficient LLM serving.

### Overview

The `DragonVllmInferenceBackend` offers:

- **Three inference modes**: pre-batch (RHAPSODY batches requests), dynamic batching (Dragon batches them) and async streaming (Dragon runs requests concurrently); see [Inference Modes](#inference-modes)
- **Server Mode**: Optional HTTP server with OpenAI-compatible API endpoints
- **Engine Mode**: Direct Python API for programmatic access
- **Async Operations**: Non-blocking inference with asyncio integration
- **Multi-Node Support**: Scale inference across multiple GPU nodes

### Installation

Install RHAPSODY with Dragon AI (vLLM) support — this pulls in `dragonhpc[ai]` (which bundles vLLM and the Dragon vLLM compatibility plugin) automatically:

```bash
pip install "rhapsody-py[ai]"
```

!!! warning "Prerequisites"
    The Dragon-VLLM backend requires:

    - Python >= 3.11
    - GPU nodes with CUDA support

### Basic Usage

Here's a complete example of using the Dragon-VLLM backend for AI inference:

```python
import asyncio
import multiprocessing as mp

from rhapsody import Session
from rhapsody.api import AITask, ComputeTask
from rhapsody.backends import DragonExecutionBackend, DragonVllmInferenceBackend
from rhapsody.backends.ai.config import HardwareConfig, ModelConfig

async def main():
    # Set Dragon as the multiprocessing start method
    mp.set_start_method("dragon")

    # Initialize execution backend for compute tasks
    execution_backend = await DragonExecutionBackend()

    # Initialize inference backend for AI tasks
    inference_backend = await DragonVllmInferenceBackend(
        model=ModelConfig(
            model_name="HuggingFaceTB/SmolLM2-1.7B-Instruct",  # or a local snapshot path
            hf_token="...",
            tp_size=1,
        ),
        hardware=HardwareConfig(num_nodes=1, num_gpus=1, node_offset=0),
        port=8001,
    )

    # Create a session with both backends
    session = Session([execution_backend, inference_backend])

    # Define mixed workload: AI and compute tasks
    tasks = [
        AITask(
            prompt="What is the capital of France?",
            backend=inference_backend.name
        ),
        AITask(
            prompt=["Tell me a joke", "What is 2+2?"],
            backend=inference_backend.name
        ),
        ComputeTask(
            executable="/usr/bin/echo",
            arguments=["Hello from Dragon!"],
            backend=execution_backend.name,
        ),
    ]

    # Submit all tasks at once
    await session.submit_tasks(tasks)

    # Wait for results
    results = await asyncio.gather(*tasks)

    # Process results
    for i, task in enumerate(results):
        if "prompt" in task:
            # AITask: use .response for model output
            print(f"Task {i + 1} [AI]: {task.response}")
        else:
            # ComputeTask (executable): use .stdout for output
            print(f"Task {i + 1} [Compute]: {task.stdout}")

    await session.close()

if __name__ == "__main__":
    asyncio.run(main())
```

!!! important "Running with Dragon"
    Scripts using Dragon backends must be launched with the `dragon` command:
    ```bash
    dragon -m my_script.py
    ```

!!! note "An `AITask` with `agent_id` is a turn of an agent"
    `AITask(prompt=..., agent_id="analyst-0", backend="agents")` is one message to an agent that
    an agent backend has started: `response` is the agent's answer, and the agent keeps its
    conversation for its next turn. Such a task names its backend, and leaves the per-request
    fields (`model`, `inference_endpoint`, `system_prompt`, `temperature`, `max_tokens`,
    `top_p`, `top_k`, `stop_sequences`) unset, because the agent's model, role and sampling are
    fixed when it starts; the constructor refuses it otherwise. `DragonVllmInferenceBackend`
    reports such a task FAILED, with the reason, without sending it to the model. A turn may
    also end suspended on tool calls for the owner to run: `response` is then None, and the
    agent's next turn hands back their results as `AITask(prompt=None, tool_results=[...],
    agent_id=..., backend=...)` (D3 in [Agent backends](../execution/agent-backends.md)).

!!! note "Starting processes through Dragon's `multiprocessing` bridge"
    Importing `DragonVllmInferenceBackend`, or any module under `rhapsody.backends.ai` such as `rhapsody.backends.ai.config`, imports `dragon.ai.inference`, which sets `DRAGON_PATCH_MP` to `""`; a program that also starts processes through the bridge must set `os.environ["DRAGON_PATCH_MP"] = "True"` after those imports (Dragon's own inference tests do the same), or those processes fail with `ValueError: cannot find context for 'dragon'`.

### Configuration

`DragonVllmInferenceBackend` takes typed configuration objects — re-exported as-is from `dragon.ai.inference` via `rhapsody.backends.ai.config` — instead of a YAML file. `model` is required; `hardware`, `batching`, `guardrails`, and `dynamic_worker` are optional and default to sensible values (single node/GPU, pre-batch batching, guardrails and dynamic worker scaling off) when omitted.

```python
from rhapsody.backends.ai.config import (
    BatchingConfig,
    DynamicWorkerConfig,
    GuardrailsConfig,
    HardwareConfig,
    ModelConfig,
)

inference_backend = await DragonVllmInferenceBackend(
    model=ModelConfig(
        model_name="HuggingFaceTB/SmolLM2-1.7B-Instruct",  # or a local snapshot path
        hf_token="...",
        tp_size=1,
        max_tokens=256,
    ),
    hardware=HardwareConfig(num_nodes=1, num_gpus=1, node_offset=0),
    batching=BatchingConfig(enabled=True, batch_type="pre-batch"),  # see Inference Modes
    guardrails=GuardrailsConfig(enabled=False),
    dynamic_worker=DynamicWorkerConfig(enabled=False),
    port=8001,
)
```

### Configuration Options

`DragonVllmInferenceBackend`'s own constructor parameters:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `model` | `ModelConfig` | Required | Model name/path, HF token, tensor-parallel size, sampling defaults |
| `hardware` | `HardwareConfig` | `HardwareConfig()` | Node/GPU allocation, node offset for multi-service deployments |
| `batching` | `BatchingConfig` | pre-batch enabled | Request batching mode: `"pre-batch"` (RHAPSODY batches), `"dynamic"` (Dragon batches), or `enabled=False` for async streaming; see [Inference Modes](#inference-modes) |
| `guardrails` | `GuardrailsConfig` | disabled | Optional PromptGuard-based prompt filtering |
| `dynamic_worker` | `DynamicWorkerConfig` | disabled | Optional automatic GPU worker spin-up/spin-down |
| `port` | int | 8000 | HTTP server port (if `use_service=True`) |
| `use_service` | bool | True | Enable HTTP server with OpenAI-compatible API |
| `max_batch_size` | int | 1024 | Pre-batch only: maximum requests RHAPSODY accumulates client-side per pipeline call |
| `max_batch_wait_ms` | int | 500 | Pre-batch only: how long a batch waits for more requests after its first one arrived; 0 sends it at once |
| `max_inflight_requests` | int | 1024 | Dynamic batching and async streaming: prompts in flight at once; more wait |
| `tool_call_parser` | str | None | vLLM's tool parser for `/v1/chat/completions` (`"hermes"` for Qwen3); see [Chat Completions](#chat-completions) |
| `reasoning_parser` | str | None | vLLM's reasoning parser for `/v1/chat/completions` (`"qwen3"`) |

`ModelConfig`/`HardwareConfig`/`BatchingConfig`/`GuardrailsConfig`/`DynamicWorkerConfig` are `dragon.ai.inference` dataclasses — see the [Dragon AI inference API reference](https://dragonhpc.github.io/dragon/doc/_build/html/ref/ai/inference/index.html) for the full field list on each.

### Server Mode vs Engine Mode

#### Server Mode (HTTP API)

When `use_service=True`, the backend starts an HTTP server with OpenAI-compatible endpoints:

```python
inference_backend = await DragonVllmInferenceBackend(
    model=ModelConfig(model_name="llama-3-8b", hf_token="...", tp_size=1),
    use_service=True,
    port=8000
)

# Access via HTTP
# GET  http://<hostname>:8000/health
# POST http://<hostname>:8000/generate
# POST http://<hostname>:8000/v1/chat/completions  (OpenAI-compatible)
# GET  http://<hostname>:8000/v1/models
```

#### Engine Mode (Direct API)

When `use_service=False`, use the Python API directly:

```python
inference_backend = await DragonVllmInferenceBackend(
    model=ModelConfig(model_name="llama-3-8b", hf_token="...", tp_size=1),
    use_service=False
)

# Direct inference
results = await inference_backend.generate(
    prompts=["What is AI?", "Explain machine learning"],
    timeout=300
)
```

### Inference Modes

The backend runs in one of three modes, set by `batching` and `ModelConfig(use_async_streaming=...)`:

| Mode | Configuration | Who batches | Use it for |
|------|---------------|-------------|------------|
| Pre-batch (default) | `BatchingConfig(enabled=True, batch_type="pre-batch")` | RHAPSODY | large sets of independent prompts |
| Dynamic batching | `BatchingConfig(enabled=True, batch_type="dynamic")` | Dragon | single requests, where async streaming is not available |
| Async streaming (recommended for agents and mixed traffic) | `ModelConfig(use_async_streaming=True)` with `BatchingConfig(enabled=False)` | vLLM, in Dragon's `AsyncLLM` loop | agents, and agents next to plain `AITask`s |

#### Pre-batch

RHAPSODY accumulates requests and sends them to the pipeline as one batch:

1. Accumulates requests for up to `max_batch_wait_ms` milliseconds after the first one arrived (0: sends at once; requests that arrive while a batch is in flight form the next one, which goes as soon as that batch is answered if its first request has waited `max_batch_wait_ms` already)
2. Processes immediately when batch reaches `max_batch_size`
3. Submits combined batch to vLLM pipeline
4. Distributes responses back to individual requests

This is more efficient than processing requests one at a time when many prompts arrive at once. Each batch emits the batch telemetry events (`BatchStarted`, then `BatchDone` or `BatchFailed`).

!!! tip "Performance Tuning"
    - Increase `max_batch_size` for higher throughput with more memory
    - Reduce `max_batch_wait_ms` for lower latency
    - Use `ModelConfig(tp_size=...)` greater than 1 for large models that don't fit on a single GPU

#### Per-request modes: dynamic batching and async streaming

In both per-request modes RHAPSODY sends each prompt as one request; Dragon's pipeline decides how to run them:

- **RHAPSODY sends each prompt as one request** through Dragon's own `DragonQueueLLMProxy`.
- **Each reply goes back to the call that asked,** so `task["response"]` keeps the order of the task's prompts.
- **`task["usage"]` holds the token counts:** `prompt_tokens`, `output_tokens` and `cached_prompt_tokens`, summed over the task's prompts, plus `partial` when a prompt ended without counts.
- **At most `max_inflight_requests` prompts (default 1024) are in flight at once;** more wait.
- **No answer within the backend's response timeout fails the prompt.**
- **RHAPSODY forms no batches of its own,** so the backend emits no batch telemetry events (`BatchStarted`, `BatchDone`, `BatchFailed`) and ignores `max_batch_size` and `max_batch_wait_ms`.

With dynamic batching (`BatchingConfig(enabled=True, batch_type="dynamic")`) Dragon's preprocessing worker groups the requests into batches for vLLM.

With async streaming (`ModelConfig(use_async_streaming=True)` and `BatchingConfig(enabled=False)`) Dragon's `AsyncLLM` loop takes the requests one by one and runs up to vLLM's `max_num_seqs` of them at once, so a long request does not hold back the others. Async streaming differs from dynamic batching in two ways:

- **Only async streaming cancels a timed-out request on the worker.** Its loop tells the proxy that it accepted the request, and the proxy cancels by that acceptance. In dynamic batching a timed-out request still runs to its end on the worker.
- **Async streaming needs Dragon's lux-integration build.** The PyPI release (`dragonhpc==0.15.0`) does not have the concurrent `AsyncLLM` loop.

The backend refuses `ModelConfig(use_async_streaming=True)` with batching on or left unset, and with `GuardrailsConfig(enabled=True)`, with a `ValueError` at construction: Dragon runs neither with async streaming.

With `BatchingConfig(enabled=False)` and no async streaming, the backend also sends one request per prompt, whatever `batch_type` says, because the pipeline then reads one prompt per request.

The per-request modes are also what other clients of the same pipeline need: an agent's model client sends one chat request per model call. `input_queue()` returns the pipeline's input queue for them, and raises `RuntimeError` in pre-batch mode, because the pipeline would not answer such requests.

```python
llm = await DragonVllmInferenceBackend(
    name="vllm",
    model=ModelConfig(
        model_name="Qwen/Qwen3-8B", hf_token="...", tp_size=1, use_async_streaming=True
    ),
    batching=BatchingConfig(enabled=False),
)
queue = llm.input_queue()  # for an agent backend's agents
```

### Chat Completions

With `use_service=True`, `POST /v1/chat/completions` answers the requests `vllm serve` (vLLM 0.19) answers, the way it answers them, so an agent written against `vllm serve` runs unchanged, tool calls included:

```python
llm = await DragonVllmInferenceBackend(
    model=ModelConfig(model_name="Qwen/Qwen3-8B", hf_token="...", tp_size=1, max_model_len=8192),
    port=8000,
    max_batch_wait_ms=0,
    tool_call_parser="hermes",   # vllm serve --enable-auto-tool-choice --tool-call-parser hermes
    reasoning_parser="qwen3",    # vllm serve --reasoning-parser qwen3
)
```

For each request the route:

- **renders the conversation and the tools with the model's chat template,** as vLLM does, with the request's `chat_template_kwargs` (Qwen3's `enable_thinking`, for example), and sends Dragon the prompt's token ids;
- **applies the request's sampling parameters** (`temperature`, `top_p`, `top_k`, `seed`, `stop`, the penalties, `max_tokens` or `max_completion_tokens`); a field the request leaves out takes the model's `generation_config.json` value, then vLLM's default, as `vllm serve` does;
- **turns `tool_choice: "required"` or a named tool into a JSON schema** for structured output, as vLLM does, and `response_format` of type `json_schema` likewise;
- **reads the reply:** tool calls with `finish_reason: "tool_calls"` (the JSON array of a `"required"` call, the named tool's arguments, or vLLM's tool parser for `"auto"`), reasoning with vLLM's reasoning parser, and `usage` with the prompt's and the reply's token counts.

The route works in all three [inference modes](#inference-modes). In pre-batch mode a batch holds only requests with the same sampling parameters and schema (requests that leave out `max_tokens` share one, the largest: vLLM stops each reply where the context ends), and Dragon gets each prompt as the text that vLLM tokenizes back to those token ids, because a pre-batch item takes text prompts only (for a model whose template starts with the BOS its tokenizer adds again, the text leaves that BOS out; a prompt no text reproduces is sent alone, as its token ids). Groups of requests that differ in sampling or schema (agents with different tools under `tool_choice: "required"`, or different seeds) are sent one after another, each when the one before it is answered, so mixed traffic is served better by dynamic batching. Set `max_batch_wait_ms=0` so that a request alone is not held back. The backend loads the model's tokenizer and vLLM's parsers once, in a thread, so vLLM and transformers must be importable where the backend runs; they take about 0.8 GB in its process. It loads them when its HTTP server starts if `tool_call_parser` or `reasoning_parser` is set, and otherwise when the first chat request comes, which waits for them.

Where the route differs from `vllm serve`:

- **It refuses what it cannot do (HTTP 400) instead of ignoring it:** streaming, `n` > 1, logprobs, beam search, `min_p`, `logit_bias` and vLLM's other extra sampling fields, a `response_format` other than `text` and `json_schema`, and a request's own chat template.
- **Per-request sampling needs Dragon's lux-integration build,** as dynamic batching and async streaming do. With PyPI `dragonhpc==0.15.0` (pre-batch mode only) the route refuses a request that sets a sampling parameter, `max_tokens` included; a request that sets none gets the pipeline's `ModelConfig` values, and the route counts the reply's tokens itself and infers its finish reason. That build answers a failed generation with an "LLM inference failed" text, which the route returns as HTTP 500.
- **`skip_special_tokens` and the other output options are the pipeline's** (`ModelConfig`), not the request's.
- **With a JSON schema (`tool_choice: "required"`, a named tool, `response_format` `json_schema`), the schema holds from the reply's first token.** `vllm serve --reasoning-parser` lets a thinking model reason first; Dragon's engine has no reasoning parser, so with thinking on the model answers without reasoning, and the reply has no `reasoning`. With thinking off, as agents send it, the replies are the same.
- **The reply's `model` is the request's;** the route serves one model and does not check the name. `stop_reason` is always `null`.
- **Messages with several content parts are joined into one text** (vLLM's "string" content format), as Qwen3's template needs.
- **With guardrails on, the route refuses every request.** In dynamic batching and async streaming Dragon would check the token ids instead of the text. In pre-batch mode its guardrails worker drops the JSON schema and answers the prompts it refuses before the others, so replies would reach the wrong requests.
- **`ModelConfig.system_prompt` does not apply to chat requests:** the request's messages are the whole conversation, as with `vllm serve`.
- **Request fields are checked strictly:** a string where vLLM's request model would accept a number (`"seed": "5"`) gets 400. With `tool_call_parser` or `reasoning_parser` set, vLLM's own request model also checks each request before it is sent. The route is tested with vLLM 0.19.1; with a vLLM whose reasoning parsers lack `extract_reasoning()` (0.11 has `extract_reasoning_content()`), the load fails with a clear error. A load that fails (a Hugging Face hub error, say) answers the waiting requests with HTTP 500, and the next chat request loads again. Fields of `chat_template_kwargs` the template does not use reach the template, which ignores them; vLLM drops them first; the prompt is the same.
