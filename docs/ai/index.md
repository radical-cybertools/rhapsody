# AI-HPC

RHAPSODY provides a seamless integration with high-performance AI inference infrastructure.

## Dragon-VLLM Inference Backend

The Dragon-VLLM integration provides a high-performance inference backend that combines Dragon's distributed computing capabilities with vLLM's efficient LLM serving.

### Overview

The `DragonVllmInferenceBackend` offers:

- **Request Batching**: Automatically accumulates individual requests into efficient batches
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
    reports such a task FAILED, with the reason, without sending it to the model.

### Configuration

`DragonVllmInferenceBackend` takes typed configuration objects — re-exported as-is from `dragon.ai.inference` via `rhapsody.backends.ai.config` — instead of a YAML file. `model` is required; `hardware`, `batching`, `guardrails`, and `dynamic_worker` are optional and default to sensible values (single node/GPU, request batching enabled, guardrails and dynamic worker scaling off) when omitted.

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
    batching=BatchingConfig(enabled=True, batch_type="pre-batch"),  # or "dynamic" (see Dynamic Batching)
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
| `batching` | `BatchingConfig` | pre-batch enabled | Request batching mode: `"pre-batch"` (RHAPSODY batches) or `"dynamic"` (Dragon batches; see Dynamic Batching) |
| `guardrails` | `GuardrailsConfig` | disabled | Optional PromptGuard-based prompt filtering |
| `dynamic_worker` | `DynamicWorkerConfig` | disabled | Optional automatic GPU worker spin-up/spin-down |
| `port` | int | 8000 | HTTP server port (if `use_service=True`) |
| `use_service` | bool | True | Enable HTTP server with OpenAI-compatible API |
| `max_batch_size` | int | 1024 | Maximum requests RHAPSODY accumulates client-side per pipeline call |
| `max_batch_wait_ms` | int | 500 | Maximum time to wait for client-side batch accumulation |
| `max_inflight_requests` | int | 1024 | Dynamic batching only: prompts in flight at once; more wait |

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

### Batching Strategy

The backend automatically batches requests for optimal throughput:

1. Accumulates requests for up to `max_batch_wait_ms` milliseconds
2. Processes immediately when batch reaches `max_batch_size`
3. Submits combined batch to vLLM pipeline
4. Distributes responses back to individual requests

This is significantly more efficient than processing requests individually, especially for high-throughput workloads.

!!! tip "Performance Tuning"
    - Increase `max_batch_size` for higher throughput with more memory
    - Reduce `max_batch_wait_ms` for lower latency
    - Use `ModelConfig(tp_size=...)` greater than 1 for large models that don't fit on a single GPU

### Dynamic Batching

With `batching=BatchingConfig(enabled=True, batch_type="dynamic")`, Dragon's pipeline batches the
requests itself:

- **RHAPSODY sends each prompt as one request** through Dragon's own `DragonQueueLLMProxy`.
- **Each reply goes back to the call that asked,** so `task["response"]` keeps the order of the task's prompts.
- **`task["usage"]` holds the token counts:** `prompt_tokens`, `output_tokens` and `cached_prompt_tokens`, summed over the task's prompts, plus `partial` when a prompt ended without counts.
- **At most `max_inflight_requests` prompts (default 1024) are in flight at once;** more wait.
- **No answer within the backend's response timeout fails the prompt,** and its request is cancelled on the worker.

Dynamic batching is also what other clients of the same pipeline need: an agent's model client sends one chat request per model call. `input_queue()` returns the pipeline's input queue for them, and raises `RuntimeError` with pre-batch batching, because the pipeline would not answer such requests.

```python
llm = await DragonVllmInferenceBackend(
    name="vllm",
    model=ModelConfig(model_name="Qwen/Qwen3-8B", hf_token="...", tp_size=1),
    batching=BatchingConfig(enabled=True, batch_type="dynamic"),
)
queue = llm.input_queue()  # for an agent backend's agents
```

In dynamic mode RHAPSODY forms no batches of its own, so the backend emits no batch telemetry events (`BatchStarted`, `BatchDone`, `BatchFailed`).
