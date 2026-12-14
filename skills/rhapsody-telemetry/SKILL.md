---
name: rhapsody-telemetry
description: >-
  Monitor, inspect, export and diagnose the telemetry of a RHAPSODY run. Covers turning it on
  with session.start_telemetry, watching a run live with subscribe() (progress, failure alerts,
  resource thresholds), reading summary(), task spans, OpenTelemetry metrics and the JSONL
  checkpoint file after the run, plotting it, forwarding it to OTLP or Prometheus tools, adding
  custom events, and explaining why a run was slow or why tasks failed (low concurrency, long
  waits, failures by error type, idle GPUs, memory pressure). Use when the user wants to monitor
  or profile a RHAPSODY run, asks why it was slow, stalled or failed, or mentions RHAPSODY
  telemetry, start_telemetry, TelemetryManager, ResourceUpdate, a .telemetry.jsonl file, or
  OpenTelemetry/OTLP export of a RHAPSODY session. For running and placing tasks use
  rhapsody-execution; for scaling studies and comparing configurations use rhapsody-performance.
metadata:
  rhapsody-version: "0.9.0"
---

# RHAPSODY Telemetry

RHAPSODY records what happens in a session: every task's lifecycle, the resource use of the
nodes it runs on, and, for inference backends, every batch. The data goes through the
OpenTelemetry SDK into memory, and optionally to a JSONL file and to OTel tools. No collector or
database is needed. This skill takes an agent from "turn it on" to "this is why the run was slow".

The changelog marks the telemetry layer **experimental**: names and fields may change between
releases, so check them against the installed code.

## Sources of truth

- `$RHAPSODY_REPO` is the root of a RHAPSODY checkout. When this skill sits in
  `<repo>/skills/rhapsody-telemetry/`, it is two directories up. Without a checkout, read the
  same paths at `https://github.com/radical-cybertools/rhapsody/blob/v<version>/<path>`.
  Documentation is also published at `https://radical-cybertools.github.io/rhapsody/`.
- Telemetry docs: `$RHAPSODY_REPO/docs/telemetry/` (`index.md`, `quickstart.md`,
  `reference.md` for every event, field, metric and span, `integrations.md`, `faq.md`).
- Code: `$RHAPSODY_REPO/src/rhapsody/telemetry/` (`manager.py`, `events.py`, `adapters/`).
  The installed code wins over any prose, including this file.

## When to use / not use

Use this skill to:
- turn telemetry on for a RHAPSODY program;
- watch a run while it executes;
- read, plot or export the data afterwards;
- find out why a run was slow, stalled, or had failures.

Do not use it for:
- **Choosing a backend, writing tasks, placing them on CPUs or GPUs:** use the
  `rhapsody-execution` skill.
- **Scaling studies, repeated runs and configuration comparisons:** use the
  `rhapsody-performance` skill. It builds on the data described here.
- **Workflows** (tasks that consume other tasks' outputs): AsyncFlow has its own telemetry
  entry point and skills.

## Data model

| Kind | What | Where to read it |
|---|---|---|
| Events | Frozen dataclasses: `SessionStarted`/`SessionEnded`; `TaskCreated`, `TaskSubmitted`, `TaskQueued`, `TaskStarted`, then `TaskCompleted`, `TaskFailed` or `TaskCanceled`; `ResourceUpdate` per node (and per GPU) every poll | `subscribe()` callbacks, the JSONL file |
| Spans | One `session` span; one `task` span per task, from `TaskCreated` to its end, with `status` and `error_type` | `task_spans()`, `read_traces()`, span exporters |
| Metrics | `tasks_submitted` … `tasks_canceled`, `tasks_running`, `task_duration_seconds` (`TaskStarted` to end; see Limits), `node_*_utilization` | `read_metrics()`, metric readers |

Every event has `event_time` (when it happened), `emit_time`, `session_id`, `backend`, `task_id`
and `node_id`. Field tables: `$RHAPSODY_REPO/docs/telemetry/reference.md`.

## Steps

### 1. Check the environment

```bash
pip install 'rhapsody-py[telemetry]'     # opentelemetry-sdk, psutil, nvidia-ml-py
python -c "import inspect, rhapsody; from rhapsody.api import Session; print(rhapsody.__version__, inspect.signature(Session.start_telemetry))"
```

GPU metrics on the Concurrent backend need `nvidia-ml-py` and a loaded NVIDIA driver. Dragon
backends sample GPUs through Dragon.

### 2. Turn telemetry on

```python
import asyncio
from concurrent.futures import ThreadPoolExecutor

from rhapsody.api import ComputeTask, Session
from rhapsody.backends import ConcurrentExecutionBackend


async def main():
    backend = await ConcurrentExecutionBackend(ThreadPoolExecutor(max_workers=4))
    session = Session(backends=[backend], work_dir="./run")

    # Start before the first submit_tasks(), and keep the returned manager.
    telemetry = await session.start_telemetry(
        resource_poll_interval=1.0,  # seconds between resource samples (default 5)
        checkpoint_path="./telemetry",  # also write a JSONL file here (default: none)
    )

    tasks = [ComputeTask(executable="/bin/sleep", arguments=["0.2"]) for _ in range(16)]
    async with session:  # close() stops telemetry first, then the backends
        await session.submit_tasks(tasks)
        await session.wait_tasks(tasks)

    print(telemetry.summary()["tasks"])  # the manager stays readable after close


if __name__ == "__main__":
    asyncio.run(main())
```

Rules:
- **Start before submitting.** A task submitted before `start_telemetry()` is recorded only from
  its next state change: usually just its end, marked `incomplete_lifecycle`, with no
  executable. The counts then show more tasks completed than submitted.
- **Keep the manager.** `session.get_telemetry()` works only while the session is open; after
  `close()` it raises `RuntimeError`. Every read method stays usable on the kept manager.
- **Closing drains.** `close()` processes every queued event before it stops telemetry
  (`drain_on_stop=True`). Pass `drain_on_stop=False` when a job is close to its walltime: queued
  events are then dropped with a warning.
- **The file.** `checkpoint_path` is a directory. The file is
  `<session uid>.<unix start time>.telemetry.jsonl`. Events reach it about once a second, so it
  can be followed during the run (`tail -f`). `checkpoint_interval=<s>` also writes periodic
  metric and span snapshots; without it they are written only at close.
- All parameters: "`start_telemetry` parameters" in `$RHAPSODY_REPO/docs/telemetry/quickstart.md`.

### 3. Watch a run live

Subscribers receive every event as the dispatch loop processes it. Register them right after
`start_telemetry()`:

```python
from rhapsody.telemetry import ResourceUpdate, TaskCompleted, TaskFailed

progress = {"finished": 0}


def monitor(event):
    if isinstance(event, (TaskCompleted, TaskFailed)):
        progress["finished"] += 1
        if progress["finished"] % 100 == 0:
            print(f"{progress['finished']} tasks finished", flush=True)
    if isinstance(event, TaskFailed):
        print(f"FAILED {event.task_id}: {event.error_type}", flush=True)
    if isinstance(event, ResourceUpdate) and event.resource_scope == "per_node":
        if event.memory_percent is not None and event.memory_percent > 90:
            print(f"memory {event.memory_percent:.0f}% on {event.node_id}", flush=True)


telemetry.subscribe(monitor)
```

- A callback can also be `async def`; it then runs as a task of its own.
- An exception in a callback is logged and never stops the session.
- Keep callbacks short: they run on the session's event loop.
- `TaskFailed` carries `error_type`: the exception's class name, or `"unknown"` when the
  backend recorded no exception (on most backends, an executable that exited non-zero). From
  RHAPSODY 0.9.0 its `event.attributes` also carry, when known, `error_message`, `exit_code`,
  `traceback` and `stderr`. In 0.8.0 `error_type` is all: the message and exit code are only on
  the task (`task.exception`, `task.stderr`, `task.exit_code`).
- More examples (an SLA monitor, a GPU alert): "Building a custom analytics component" in
  `$RHAPSODY_REPO/docs/telemetry/integrations.md`.

### 4. Read the data after the run

```python
summary = telemetry.summary()
print(summary["tasks"])  # submitted, completed, failed, canceled, running
print(summary["resources"])  # the last node-level sample of each backend/node

for span in telemetry.task_spans():  # one plain dict per task
    if span["status"] != "completed":
        print(span["task_id"], span["status"], span.get("error_type"))

for rm in telemetry.read_metrics().resource_metrics:
    for sm in rm.scope_metrics:
        for metric in sm.metrics:
            if metric.name == "task_duration_seconds":  # TaskStarted (accepted) to end
                for dp in metric.data.data_points:
                    print(dp.attributes["executable"], dp.count, round(dp.sum / dp.count, 3))
```

Know what each number measures:
- `summary()["duration"]` and `task_spans()[i]["duration_seconds"]` cover the **whole task
  life**, from `TaskCreated` to the end, including routing and waiting. They are not execution
  time.
- **Execution time** is `task_duration_seconds`, or `duration_seconds` on `TaskCompleted` and
  `TaskFailed`: from `TaskStarted` to the end. `TaskStarted` marks when the backend accepted
  the task, so this includes any time spent waiting for a free worker (see Limits).
- `summary()["resources"]` holds each node's last node-level sample. On a GPU node its
  `gpu_percent` is the busiest GPU; the values of each GPU are in the `per_gpu` events.
- For exact times, use the events' `event_time`; span start and end are stamped when the
  dispatch loop processes the event (limitation L4).
- `read_traces()` returns raw OTel spans. `TelemetryReader(telemetry).read_traces(task_id=...)`
  filters them.

**The JSONL file.** Each line has a `section`: `event` (one per event, with `trace_id` and
`span_id`), `metric` (snapshots) or `span` (finished spans). Read it with the standard library
(see [references/diagnosis.md](references/diagnosis.md)), `jq` or pandas ("Replaying a JSONL
checkpoint" in `integrations.md`).

**Plots.** Both scripts take one JSONL file and need `matplotlib` and `numpy`:

```bash
python $RHAPSODY_REPO/examples/telemetry/plot_dashboard.py <file>.telemetry.jsonl         # overview: concurrency, throughput, CPU/memory/GPU
python $RHAPSODY_REPO/examples/telemetry/plot_session_snapshot.py <file>.telemetry.jsonl  # diagnostics: waits, latency CDFs, counter cross-check
```

Each writes a PNG next to the input file, with the same name. The panels are described in
`$RHAPSODY_REPO/examples/telemetry/README.md`. The concurrency and wait panels count from
`TaskStarted`, so they have the same limit as the numbers above (see Limits).

### 5. Send the data to other tools

| Goal | How |
|---|---|
| One OTLP JSON file of all spans, after the run | `telemetry.export_as_otlp("./traces.json")` after `close()` |
| Live spans and metrics to an OTLP collector (Jaeger, Tempo, Grafana and others) | `span_processors=` and `metric_readers=` in `start_telemetry()` |
| A Prometheus scrape endpoint | a `PrometheusMetricReader` in `metric_readers=` |

```python
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# Endpoint from OTEL_EXPORTER_OTLP_ENDPOINT (default http://localhost:4318)
telemetry = await session.start_telemetry(
    span_processors=[BatchSpanProcessor(OTLPSpanExporter())],
    metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())],
)
```

- **Extra packages:** exporters are not part of the `telemetry` extra. Install
  `opentelemetry-exporter-otlp-proto-http` (or `-grpc`) or `opentelemetry-exporter-prometheus`.
- **Unchanged reads:** the in-memory reads (`summary()`, `task_spans()` and the others) keep
  working alongside the exporters.
- **Service name:** `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` are read from the
  environment, or pass `resource=`.
- **Setup:** docker setups and the Grafana dashboard are in
  `$RHAPSODY_REPO/docs/telemetry/integrations.md`.

### 6. Diagnose a slow or failing run

Start from the symptom, read the signal, then act. Snippets for each signal, computed from the
JSONL file, are in [references/diagnosis.md](references/diagnosis.md).

| Symptom | Signal | Likely cause → action |
|---|---|---|
| Run slower than expected, nodes not busy | Peak and mean number of tasks running at once, against the worker count (today these count tasks the backend accepted; see Limits) | Tasks submitted in small groups or awaited one by one, or too few workers → submit the whole workload at once; size the backend to the allocation |
| Tasks wait long before they run | `TaskSubmitted` → `TaskQueued` and `TaskQueued` → `TaskStarted` per task; execution time through the run (today the wait for a free worker is inside execution time; see Limits) | Backend saturated (execution time of same-size tasks grows through the run) → more workers or nodes, fewer and larger tasks; slow routing → many tiny tasks, so make them coarser |
| Tasks fail | `TaskFailed` grouped by `error_type`, then the tasks' `exception`/`stderr` | One dominant type → fix that cause (missing file, bad argument, out of memory); retry and failure handling are in the `rhapsody-execution` skill |
| GPUs idle | `per_gpu` `gpu_percent` while tasks run | Tasks not bound to GPUs, or CPU-bound → check placement with the `rhapsody-execution` skill |
| Nodes run out of memory | `per_node` `memory_percent` near 100 | Too many tasks per node → fewer concurrent tasks per node |
| Durations of 0 or missing | `incomplete_lifecycle` on end events and spans | The backend never reported `RUNNING` for those tasks, or they were cancelled before they started |

Compare the task window (first `TaskSubmitted` to the last end) with the summed execution
time divided by the worker count, the number of tasks the backend can run at once (per backend
in `references/diagnosis.md`). Below half the window means the workers sat idle, in waiting or
overhead, not in slow tasks. Today a value close to the window proves nothing: the summed time
includes waiting for a free worker (see Limits).

### 7. Add your own events

```python
import time

from rhapsody.telemetry import define_event
from rhapsody.telemetry.events import make_event

StageTimer = define_event("myapp.StageTimer", stage=str, seconds=float)  # once, at module level

t0 = time.time()
sum(range(1_000_000))  # the application's own step
telemetry.emit(
    make_event(
        StageTimer,
        session_id=telemetry.session_id,
        backend="app",
        stage="preprocess",
        seconds=time.time() - t0,
        event_time=t0,
    )
)
```

- **Naming:** the name must contain a dot, and fields must not reuse base field names; both
  raise `ValueError`.
- **When to emit:** `emit()` is synchronous; call it while the session is open, since events
  emitted after `close()` are dropped.
- **Where they appear:** custom events reach subscribers and the JSONL file like any other event.
- **Spans of your own:** `telemetry.span_scope(name, attributes)` opens one.
- **Details:** "Custom events" and "Span annotation and enrichment API" in
  `$RHAPSODY_REPO/docs/telemetry/reference.md`.

## Experimental parts

- **Inference telemetry.** A `DragonVllmInferenceBackend` in a session with telemetry reports
  each batch. It emits `rhapsody.inference.BatchStarted`, then `BatchDone` or `BatchFailed`
  (with `error_type`). It opens a `chat {model}` span linked to the batch's tasks, sets per-task
  batch attributes, and records `rhapsody.inference.*` histograms and counters. Prompt and
  response text is never recorded. Read the spans with
  `[s for s in telemetry.read_traces() if s.name.startswith("chat")]`. See "Inference
  telemetry" in `reference.md`. Running inference itself is covered by the `rhapsody-ai-hpc`
  skill.
- **Backend emitters and instrumentations.** These are for backend authors: `backend.telemetry`
  emits plain events, and an `Instrumentation` registered for the backend's `telemetry_domain`
  turns them into spans and metrics. See "Backends, emitters and instrumentations" in
  `reference.md`.

## Existing examples (read before writing new code)

| Need | Where |
|---|---|
| A real session that writes a JSONL file, CPU only | `$RHAPSODY_REPO/examples/telemetry/viz/run_real_session.py` |
| Live events, metrics and spans with a GPU stress task (compile the `.cu` file first) | `$RHAPSODY_REPO/examples/telemetry/00-telemetry.py` |
| Inference telemetry, and its plots | `$RHAPSODY_REPO/examples/telemetry/01-inference-telemetry.py`, `01-inference-telemetry-plot.py` |
| Overview and diagnostic plots of a JSONL file | `$RHAPSODY_REPO/examples/telemetry/plot_dashboard.py`, `plot_session_snapshot.py` |
| Browser view of task placement, live or replayed | `$RHAPSODY_REPO/examples/telemetry/viz/README.md` |
| Telemetry cost per event | `$RHAPSODY_REPO/tests/performance/session_floor.py` |

## Limits

- **Start times.** `TaskStarted` (the backend's `RUNNING`) marks when the backend accepted a
  task, not when a worker started it. On every backend, time spent waiting for a free worker
  therefore counts as execution time, and the number of tasks "running" can exceed the worker
  count. The exceptions:
  - executables on the Concurrent backend start at once, so their start is real;
  - `DragonExecutionBackend` also reports end times late and several at once.

  Waits for a free worker and real concurrency can't be read directly from telemetry yet; the
  diagnosis snippets print a warning and say which readings are still safe.
- **Resource data differs by backend** ("Adapter coverage matrix" in `reference.md`):
  - **Concurrent:** host-wide CPU, memory, disk and network from `psutil`, which includes
    processes outside the workload. GPU data only for NVIDIA, through `nvidia-ml-py`.
  - **Dask:** one event per worker per poll, with `node_id` set to the worker's host (`127.0.0.1`
    on a local cluster), so several workers on one host give several events. Memory is the worker's use against its own memory
    limit. No GPU and no network data.
  - **Dragon** (`DragonExecutionBackend`, `DragonNativeExecutionBackend`): one event per node per
    poll, with GPUs through Dragon's collector. All Dragon backends of a session share one
    sampler. It starts a process on every node, so the first samples come only after a few
    seconds: a run of a few seconds can end with no resource data.
  - **Orbit and other backends:** no resource data; task events only.
- **Memory use.** Telemetry keeps every event of the session in memory. For very large runs,
  raise `resource_poll_interval` and write the file.
- **Documented limitations** ("Known limitations" in `reference.md`):
  - L3: the JSONL metric snapshot adds series together (`read_metrics()` keeps them apart);
  - L4: span times are offset from the events' own times;
  - L5: subscribers get events, not metrics;
  - L18: `export_as_otlp()` mislabels span kinds and drops links.
- **One session at a time.** Each session has its own manager and file; nothing is kept across sessions.

## Composes with

- **`rhapsody-execution`:** build and run the workload. Its template takes `--telemetry <dir>`.
- **`rhapsody-performance`:** repeated runs, scaling and comparisons built on this data.
- **`rhapsody-ai-hpc`:** inference backends, whose batches this telemetry records.
- **AsyncFlow skills:** workflow telemetry, through the engine's own `start_telemetry()`.

## Troubleshooting

| Symptom | Cause → fix |
|---|---|
| `RuntimeError: Telemetry not started` from `session.get_telemetry()` | Called after `close()` or before `start_telemetry()` → keep the manager `start_telemetry()` returned |
| `ModuleNotFoundError: opentelemetry` | → `pip install 'rhapsody-py[telemetry]'` |
| No JSONL file | `checkpoint_path` not set → pass a directory; look for `<session uid>.*.telemetry.jsonl` |
| JSONL file lags behind the run | About a second of lag is normal: events are flushed about once a second. Metric and span lines appear only at close unless `checkpoint_interval` is set. For no lag, watch with `subscribe()` |
| No GPU data | See "GPU utilization is not showing up" in `$RHAPSODY_REPO/docs/telemetry/faq.md`; Dask reports none |
| Some tasks missing or without a start | Submitted before `start_telemetry()`, or dropped at close with `drain_on_stop=False` (a warning is logged) |
| `pynvml initialization failed ... GPU metrics disabled` | Normal on a node without NVIDIA GPUs or driver; no action |
| `ValueError` from `define_event` | The name has no dot, or a field shadows a base field |
| Leftover Dragon processes after an abnormal exit | Run `dragon-cleanup` |

Turn on logs to see telemetry warnings:

```python
import logging, rhapsody
rhapsody.enable_logging(logging.DEBUG)   # call before creating backends
```
