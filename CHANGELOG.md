# Changelog

## [Unreleased]

### Added

- **`DragonExecutionBackend(observe_peaks=True)`** reports each task's peak memory as
  `task["observed"] = {"host_mem": GiB, "gpu_mem": GiB per GPU}`, which AsyncFlow's
  `ResourcePolicy` learns memory demand from. Executable tasks run under a small launcher
  (`rhapsody.backends.execution._peak`) that reaps the command with `wait4` for its peak RSS
  and, when `pynvml` is installed, samples its per-process GPU memory through NVML; a job sums
  its ranks, with `host_mem_max` (the largest) and `ranks`, and ranks that stayed at the
  launcher's own size count as one, the largest of them. Native function tasks share pool workers, so
  they report the worker's peak RSS during the call (its growth as `host_mem_growth`), marked
  `"approximate": True`. Off by default. With a Dragon whose Batch
  tasks report their processes' resource usage (`Task.rusage`), executable peaks are read from
  there instead of running the launcher; `peak_source` (`"auto"`, `"dragon"`, `"launcher"`)
  chooses. See
  `docs/getting-started/resource-specification.md#peak-memory-observe_peaks`.
- **`ConcurrentExecutionBackend(observe_peaks=True)`** reports `task["observed"]` with the
  same keys: executables run under the same launcher (peak RSS, GPU memory with `pynvml`);
  functions report the call's times, and in a `ProcessPoolExecutor` on Linux the worker's
  peak RSS during the call (`"approximate": True`). Off by default. A cancelled command stops
  as one run without the launcher does: it stays in the launcher's process group, which
  the backend signals.
- **`observed` carries the task's execution window** — `started` and `ended` (wall clock, where
  the task ran), `host`/`hosts` and `cpu_seconds`, from the launcher, from a native function's
  wrapper, and from Dragon's rusage when Dragon reports them. Backends report RUNNING when they
  hand a task over, which can be well before it runs; these times say when it ran. A function
  task that raises reports what was measured until it raised, so FAILED tasks carry
  `observed` too. The new options are keyword-only, after the existing parameters, so
  positional calls keep their meaning. The launcher runs with `python -I`, gives the command
  default signal dispositions and a process group of its own, and sets NVML up off the
  command's path; records go to a fresh directory per run.
- **`DragonNativeExecutionBackend(observe_peaks=True)`** reports `task["observed"]` with the
  keys and rules of the other backends: pool functions measure their call in the worker (the
  worker's peak RSS during the call, `"approximate": True`); executables run under the peak
  launcher, per rank in a `process_templates` group; functions that run as their own process, or
  as group members, write the launcher's record from inside. Every task reports `started`,
  `ended`, `host` and `cpu_seconds`, also when FAILED. A task that died with its worker or
  process (killed for memory, or for its timeout) reports what is known: `killed`, `exit_code`,
  `timed_out`, with `host_mem` None. Dragon's native API has no per-task `rusage`, so
  `peak_source="auto"` means the launcher. Off by default.
- **`DragonNativeExecutionBackend(worker_oom_score_adj=500)`**: pool workers raise their own
  `oom_score_adj`, so the kernel kills a worker before Dragon's services under memory pressure.
  The client keeps each worker's pid from its ready message, and numbers each worker's tasks.
- **Telemetry: `TaskCompleted` and `TaskFailed` carry what the task used** — with
  `observe_peaks`, `task["observed"]` is flattened into the event's attributes and onto the task
  span, memory in bytes (`memory_peak_bytes`, `cpu_seconds`, `exec_start`, `exec_end`,
  `exec_host`, ...). See `docs/telemetry/reference.md`.
- **`Session(retained_tasks=100_000)`**: how many ended tasks the Session keeps for repeats, oldest
  dropped first; `None` keeps all and `0` none. It replaces `Session._tasks`, which kept every task
  object for the Session's life and was never read. A repeat of a dropped uid runs again.

### Changed

- **BEHAVIOUR CHANGE: a uid names one task in a `Session`.** A task submitted with the uid of a
  running task, or of an ended task the Session keeps, is a repeat: it gets that task's future
  and results and never reaches a backend. Before, a repeat of a running task was also sent to
  the backend, which ran it again and kept it in place of the first task; a repeat of an ended
  task ran again with a new future. A repeat of an ended task gets its `state`, `return_value`,
  `response`, `exception` (its own copy, without the traceback), `stdout`, `stderr` and
  `exit_code`, and a future that is already done. A repeat with another function (by module and
  qualified name) or executable logs a warning and still attaches. A task its backend rejects is
  not kept: its uid runs when submitted again, and that run settles the rejected task's future,
  as before. A call that repeats a uid another call is still submitting waits for the backend's
  answer. Repeats send no telemetry task events. To run the same work again, give it a new uid.
  The Advanced Usage guide has the details.
- **`submit_tasks()` waits for every backend of a call before it raises.** It raises the first
  error in the order of the backends and logs the others, which were lost before. If the call is
  cancelled meanwhile, it logs them all.
- **Telemetry (experimental): `TaskFailed` carries the failure details** — the event had only
  `error_type`, the exception's class name, so a failure could not be debugged from telemetry
  once the task objects were gone. Its attributes now add `error_message` (`str(exception)`),
  `exit_code` when the backend set one, the `traceback` (the text a backend stored on the task,
  else the exception's formatted traceback) and the task's `stderr` unless the message or the
  traceback already ends with it. Each is set only when known. The texts are capped at 2048
  characters each and keep their tail. The details reach the JSONL checkpoint (event and span
  records), the task span and `export_as_otlp()`; the span's status description stays the short
  `error_type`. Metric attributes are unchanged. A failed task can take up to 6,144 more
  characters in memory and in each record; see "TaskFailed" in the telemetry reference.

### Fixed

- **A vLLM start that was cancelled or failed no longer leaves vLLM running.**
  `DragonVllmInferenceBackend.initialize()` builds Dragon's `Inference` pipeline in a thread, which
  a cancel cannot stop, and `shutdown()` did nothing unless the start had finished. So a start
  cancelled while vLLM loaded, or one that failed after the pipeline was up (the HTTP server could
  not bind its port, say), left the pipeline, vLLM and the input queue behind. Now a start that
  fails or is cancelled cleans up before `initialize()` raises: it stops the batch processor and
  the HTTP server, waits for the pipeline thread to end, then destroys the pipeline. Further
  cancels do not cut that cleanup short, nor does the end of `asyncio.run()`: the program ends
  once the cleanup's `destroy()` has returned (at most 120 s).
  - BEHAVIOUR CHANGE: a cancelled or failing `initialize()` returns only after the cleanup: as
    long as vLLM takes to finish loading (at most 10 minutes) plus `destroy()` (at most 120 s). A
    timeout around `initialize()` stretches by as much. Cancelling it a second time ends the
    wait, not the cleanup. The start logs a warning when it cleans up, and its own error as a
    warning if its caller was cancelled (`initialize()` then raises `CancelledError`).
  - A pipeline still starting after those 10 minutes is cleaned up by the thread that builds it,
    when that thread ends: it destroys the pipeline (waiting at most 120 s), or closes the input
    queue if `Inference()` or `destroy()` failed, and logs the start's error. It does so also if
    the event loop closed while the cleanup still waited. At exit the program waits for that
    thread, as it did before: as long as vLLM takes to load (for ever if `Inference.initialize()`
    never returns), plus at most 120 s for `destroy()`. A restart in the meantime builds a second
    pipeline beside it, which competes for the same GPUs.
  - Not covered: a program that stops its event loop with the start still pending and closes the
    loop only after vLLM finished loading. Nothing destroys that pipeline: no task can run on a
    stopped loop, and the loading thread cannot tell it from a loop that will run again.
  - `shutdown()` during a start stops it and waits for its cleanup; `initialize()` then raises
    `RuntimeError`. One teardown runs at a time: two `shutdown()` calls at once destroy the
    pipeline once. If the call that began the teardown is cancelled, the others finish it and
    wait for its `destroy()`.
  - Unchanged: a `shutdown()` that is itself cancelled, also by the end of `asyncio.run()`, stops
    waiting at once, and its `destroy()` goes on in a daemon thread that the program does not
    wait for. Await `shutdown()` before the program ends.
  - A second `initialize()` during a start (`submit_tasks()` starts the backend too) waits for
    that start instead of building a second pipeline, and raises `RuntimeError` (with the start's
    error as its cause) if the start fails.
  - The input queue is closed when no pipeline was built or `destroy()` failed, and `runner` and
    `site` are reset to `None` once the HTTP server is stopped.

- **`wait_tasks()` on an ended task no longer keeps a future for it.** Each call gets a new future
  that is already done.
- **`DaskExecutionBackend` checks every task of a call before submitting any.** A call with a task
  that has neither a function nor an executable now submits none of its tasks. Before, the tasks
  ahead of it ran, although the call raised.
- **Telemetry: function tasks labelled `executable="None"`** — a `ComputeTask` built with
  `function=` also stores `executable=None`, and the telemetry label took the executable whenever
  the key was present. Every function task's events, task spans and task metrics carried
  `executable="None"`. The label now skips a `None` executable and uses the function's name (the
  class name for a callable instance), as it already did for task dicts without an `executable`
  key. So the task metrics now have one series per function name instead of a single
  `executable="None"` series, and a lambda shows as `"<lambda>"`: a dashboard or query that
  filters on `executable="None"` stops matching.

- **`import rhapsody` broke Dragon's `multiprocessing` bridge** (#159) — `rhapsody.backends`
  imported `DragonVllmInferenceBackend` with the package, and with it `dragon.ai.inference`,
  whose `llm_engine.py` sets `DRAGON_PATCH_MP` to `""` at import. Processes a program then
  started through Dragon's `multiprocessing` bridge lacked Dragon's start method and failed with
  `ValueError: cannot find context for 'dragon'`. The vLLM backend now loads on first use (a
  module `__getattr__`): `from rhapsody.backends import DragonVllmInferenceBackend` still works
  and type checkers still see its type, but the name is no longer in `rhapsody.backends.__all__`.
  `dir(rhapsody.backends)` lists it, so tools that read every listed name, such as `help()` and
  `inspect.getmembers()`, load it. If it cannot be imported, `hasattr` returns `False`, `getattr`
  with a default returns the default and `from rhapsody.backends import ...` raises
  `ImportError`, as before; attribute access raises an `AttributeError` chained from the
  `ImportError`. Importing the vLLM backend, or any module under `rhapsody.backends.ai` such as
  `rhapsody.backends.ai.config`, still clears the variable, which is Dragon's to change; a
  program that also starts processes through the bridge can set `DRAGON_PATCH_MP=True` again
  after that import (see `docs/ai/index.md`).

## [0.8.0] 2026-11-29

### Added

- **`DragonNativeExecutionBackend`** (backend name `dragon_native`) — a second
  Dragon backend beside `DragonExecutionBackend`, on Dragon's `Process`,
  `ProcessGroup`, `Policy` and `Queue`, without `dragon.workflows.batch`. It takes
  the same task descriptions. Functions run in a persistent pool of workers, by
  default one per physical core, pinned to their hosts and CPUs (placed functions
  on a worker of that host, GPU tasks on a worker started for that GPU set),
  executables as one native process each, and
  `process_templates` as one process group, with the PMI chosen by `pmi`. Unlike a
  Batch job, a group has no PMI by default. A relay process on the client's node
  trades tasks and results with the client in batches, so a client process that
  keeps its GIL busy still starts tasks quickly. See `docs/execution/dragon-native.md`.
  `tests/integration/test-hpc/benchmarks/dragon_throughput.py` measures it with
  `--with-rhapsody-dragon-native`, and `--workers_per_node` sets its pool size;
  `tests/performance/dragon_native_busy_client.py` measures it next to a busy thread.
- **`DragonNativeExecutionBackend(hosts=...)`** limits a backend to some of the runtime's
  nodes: its pool, its unplaced tasks (process tasks and group templates whose policy names no
  node included, a template's ranks in blocks over the nodes), its process slots and the
  placements it accepts. `hosts="local"` is the client's node, so several clients of one
  multi-node runtime can each keep their pool on their own node without importing Dragon. A list
  names nodes as Dragon does (the ids in `topology()`); a name that is not a Dragon node fails the
  start, with Dragon's name for it where the backend can tell. Telemetry still samples every node.
- **Telemetry (experimental): every backend has an emitter.** `backend.telemetry` is a no-op
  emitter (`enabled` is `False`) until the telemetry manager attaches the backend and hands it a
  real one through the new `BaseBackend.register_emitter` / `DataBackend.register_emitter` hook
  (the counterpart of `register_callback`; override it to react). A backend reports plain data
  with `self.telemetry.emit(name, attributes)` and never imports OpenTelemetry. `Session` now
  also attaches data backends to telemetry (emitter only: no resource adapter). A failing
  emitter handoff is now logged as a warning with its traceback instead of at debug level.
- **Telemetry (experimental): instrumentations.** A backend names its domain with the class
  attribute `telemetry_domain` (on `BaseBackend` and `DataBackend`); the manager hosts the
  instrumentation registered for it (`rhapsody.telemetry.instrumentation`:
  `Instrumentation`, `register_instrumentation`) and routes the backend's events to it. See
  "Backends, emitters and instrumentations" in the telemetry reference.
- **Telemetry (experimental): inference telemetry for `DragonVllmInferenceBackend`.** Per batch:
  one `chat {model}` span (real start and end, linked to the task spans of the batch),
  per-task attributes (batch id, prompt count, queue wait, timeouts), histograms of the request
  queue wait, batch duration and Dragon's model time, and counters of requests, prompts,
  timed-out prompts and batches. Prompt and response text is never carried. Names follow the
  OpenTelemetry GenAI conventions, which are still in development. See "Inference telemetry" in
  the telemetry reference.

- **Agent Skills: `skills/rhapsody-telemetry/`** teaches AI coding agents to turn on, watch, read,
  export and diagnose RHAPSODY telemetry (low concurrency, long waits, failures by error type, idle
  GPUs, memory pressure), with stdlib snippets that read the JSONL checkpoint in
  `references/diagnosis.md`. `TaskStarted` still marks when a backend accepted a task, not when
  it started, so the skill states that limit and its wait and concurrency readings print a
  warning. `rhapsody-execution` now names it.

### Changed

- **The `telemetry` extra needs `opentelemetry-sdk>=1.30.0`** (was 1.20), only for the histogram
  bucket advice of the inference durations.

- **Telemetry (experimental): task and resource metrics are recorded by a task instrumentation**
  instead of the `TelemetryManager`. Instrument names, descriptions, attributes, values, the
  `rhapsody` meter scope and `task_count()` / `summary()` are unchanged (a golden test pins them).
  The manager now hosts instrumentations and routes events to them. Three small differences: a
  failing metric update no longer skips that event's task span update, and the reverse; a failing
  metric update is logged as a warning once per backend and instrumentation, then at debug level,
  instead of one error per event; and a restarted manager no longer carries running-task and
  node-resource state over from the previous run.

- **BEHAVIOUR CHANGE: `DragonVllmInferenceBackend` keeps the exception object of a failed batch.**
  When the batch processor fails a batch, `task["exception"]` is now the exception itself (it was
  its text). Telemetry `error_type` of such a task is the exception class instead of `"str"`,
  `await task` of such an AITask now raises that exception (before, it returned normally),
  AsyncFlow reports the original exception class instead of a wrapped `RuntimeError`, and
  `Session.wait_tasks()` is unchanged.

- **BEHAVIOUR CHANGE: a failing batch no longer fails the requests that wait in the queue.**
  `DragonVllmInferenceBackend` used to fail the batch it was processing and every pending request,
  including requests that were never sent. It now fails only the batch it was processing; the
  pending requests go into the next batch. If the pipeline stays down, each following batch fails
  in turn (one batch window and one error log each), so the requests still fail, one batch at a
  time instead of all at once.

- **Telemetry (experimental, BEHAVIOUR CHANGE): the batch end event `rhapsody.inference.BatchEnded`
  is split into `BatchDone` and `BatchFailed`.** `BatchDone` is emitted when every prompt of the
  batch was answered. `BatchFailed` carries the same fields plus `error_type` (the exception class
  name) and is emitted when prompts timed out (before, such a batch ended with `BatchEnded`),
  when Dragon answered a prompt with an exception, and when the batch processor fails a batch
  (before, that path emitted no end event at all). Code that subscribes to `BatchEnded` or reads
  it from the JSONL file must handle both names. The batch span of a failed batch is closed with
  status ERROR and the `error.type` attribute; the metrics are recorded as for a good batch.

### Removed

- **BEHAVIOUR CHANGE: RADICAL-Pilot backend** — `RadicalExecutionBackend`
  (`rhapsody.backends.execution.radical_pilot`) and its tests are removed, with no
  deprecation period, along with the `radical_pilot` extra, its `rhapsody.backends` entry
  point, the `radical_pilot` pytest marker, the `make test-rp` target and the RADICAL-Pilot
  sections of the docs and skills. `discover_backends()` and `BackendRegistry` no longer
  report a `radical_pilot` backend: `from rhapsody.backends import RadicalExecutionBackend`
  now raises `ImportError`, `get_backend("radical_pilot")` raises
  `ValueError("Backend 'radical_pilot' not found ...")`, and
  `pip install "rhapsody-py[radical_pilot]"` no longer installs RADICAL-Pilot.
  For HPC execution, use `DragonExecutionBackend`; "Coming from RADICAL-Pilot" in
  `docs/getting-started/resource-specification.md` maps the old task keys. The
  data-linking hooks on `BaseBackend` (`supports_implicit_data_linking`,
  `supports_explicit_data_linking`, `link_implicit_data_deps`, `link_explicit_data_deps`)
  stay as a backend-neutral extension point; no built-in backend declares them now.

- **`radical.prof` profiling in `OrbitExecutionBackend`** — the optional, undeclared
  `radical.prof` import (a standalone profiling package, not on PyPI) and its
  `task_submit`, `task_batch_flush` and `task_complete` events are removed. radical.orbit's
  `examples/analyze_rhapsody.py` reads these events and will be updated on the Orbit side.
  Orbit task execution is unchanged.

### Fixed

- **A cancelled command stops its process** — `cancel_task()` on
  `ConcurrentExecutionBackend` reported `CANCELED` while the task's command ran on to
  the end, with whatever it was using. The backend now sends SIGTERM to the command and
  the processes it started, and SIGKILL to what is left after `term_grace` seconds (5
  by default), and reports `CANCELED` once they have stopped, so `cancel_task()` can
  take up to that long to return. Each command runs in its own session, because killing
  a shell alone leaves its children running: a signal sent to the process group of the
  caller, such as Ctrl-C in a terminal, no longer reaches commands directly.
  `shutdown()` and `asyncio.run()` stop them instead. `shutdown()` now waits for the
  commands, and a repeated `cancel_task()` no longer reports the task twice.
- **A task's function is pickled once, not once per task.** `DragonNativeExecutionBackend` (pool
  tasks) and `ConcurrentExecutionBackend` on a process pool cloudpickled each task's function
  again. For a function cloudpickle cannot import by name (a closure, a lambda, a function of
  `__main__`), each pickle scans every loaded module, so in a process that has loaded a few
  thousand modules a task wrapped in two closures cost about a millisecond of the event loop's
  time. A function's pickle is now kept, once a second pickle of it comes out the same, and given
  again while nothing it holds has changed: the function and its code, closure, defaults,
  attributes and the globals its code reads, and the functions, containers, cells and type hints
  among them, are the same objects with the same contents. A function holding an object whose
  changes cannot be seen this way (an instance, a class or module pickled by value) is pickled for
  every task, as before, at about the cost of `cloudpickle.dumps`, and so is a function that
  changes before every task or whose pickle has been over 1 MB. A closure made for a single task is
  never kept. The native backend still loads a task's function and arguments on the
  worker as from one pickle, so an object both hold stays one object.
- **BEHAVIOUR CHANGE: the native backend's worker message is `(uid, fn_data, rest)`.** It was
  `(uid, body)`: a worker and a client of different versions cannot run each other's tasks.
- **`DragonNativeExecutionBackend` no longer holds the event loop for a whole batch.**
  `submit_tasks` built every task of a batch in one go, and the result thread's batches of task
  states were handed to the callback in one loop callback: a batch of a few thousand tasks held
  the loop for seconds, and every other coroutine of the process with it. Both now let the loop
  run every 20 ms. A task that a submit has not reached yet can be cancelled, and is cancelled at
  shutdown.
- **BEHAVIOUR CHANGE: `DragonNativeExecutionBackend.cancel_task` returns `True` for a task of a
  batch still being submitted**, and reports it CANCELED; it returned `False` for a task the
  backend had not built yet. A CANCELED callback that raises an `Exception` is now logged, and the
  other CANCELED states and the cancel itself go on; `cancel_task` used to raise it to its caller.
- **BEHAVIOUR CHANGE: `DragonNativeExecutionBackend.submit_tasks` calls can interleave.** Two
  concurrent calls now build their tasks in turns, 20 ms at a time. A call cancelled midway leaves
  the tasks it already built running and reports the rest CANCELED; after any other error the
  caller fails the batch, as before.
- **The telemetry checkpoint file can be followed during a run.** The docs said the JSONL file
  is line-buffered and can be read with `tail -f`; since it moved to a 128 KB buffer it stayed
  empty until the buffer filled or the session closed, unless `checkpoint_interval` was set. The
  manager now flushes it about a second after events are written (one timer at a time, so at
  most one write per second and nothing while no events arrive). The buffer stays, and
  `checkpoint_interval` still sets the metric and span snapshots.
- **Telemetry on GPU nodes: per-GPU samples no longer overwrite the node's values.** Each poll
  sends a node-level `ResourceUpdate` and then one per GPU, which carries only that GPU's
  `gpu_percent`. `summary()["resources"]` kept the last of them, so on a GPU node it showed CPU,
  memory, disk and network as `null`, and the `node_gpu_utilization` metric ended at the last
  GPU's value instead of the busiest one. Both now use only the node-level sample, whose
  `gpu_percent` is the busiest GPU; the per-GPU events are unchanged. A custom adapter that sends
  only per-GPU samples no longer appears in `summary()["resources"]` or in the node metrics.
- **Telemetry under Dragon no longer keeps a core busy.** The Dragon telemetry adapter runs its
  resource samplers as a Dragon `ProcessGroup`, and Dragon 0.15's group client watches the group's
  exception queue in a thread that spins a whole core for as long as the group runs: every process
  with RHAPSODY's telemetry on under Dragon carried one, and at interpreter exit, with telemetry
  not stopped, the process never ended. The group now ignores errors on exit, so Dragon starts no
  such thread; a sampler that fails costs only its node's readings, as before.
- **Telemetry costs less CPU per task.** An application with tens of thousands of tasks per engine
  sends six events per task through the telemetry manager (an AsyncFlow engine does), and each cost
  more than it had to. The task counters and the running-tasks gauge are now tallied in the
  instrumentation and read by observable instruments when metrics are collected, instead of one
  instrument call per lifecycle event; each finished task still records its duration as it ends.
  A subscriber's kind (coroutine function or not) is found once, when it subscribes, not for every
  event; the checkpoint writer reuses one JSON encoder and each event class's field names; a task
  span's final attributes are set in one call; and event ids come from a generator of their own
  (seeded from `os.urandom`, seeded again in a forked child) instead of a system call per event.
  `summary()`, `task_count()`, `task_spans()`, `read_traces()`, `read_metrics()` and the
  checkpoint file give what they gave. One difference for a metric reader passed with
  `metric_readers` that sets its temporality per instrument kind: the task counters are now
  `ObservableCounter` and `ObservableUpDownCounter` instruments, so such a reader must name those
  kinds to get them as deltas (OTLP's `DELTA` preference does).
- **BEHAVIOUR CHANGE: `ConcurrentExecutionBackend` lets go of a task once it has reported the
  task's final state.** It kept every task it ran in `tasks`, and each task's handler (an asyncio
  task) in the task's `"future"`, so an engine on it kept every task, and in Python 3.12 each
  `async def` function task cost more than the one before (`asyncio.run` walks every live asyncio
  task). Now `tasks` holds only the tasks that have not ended, and a task that ended has no
  `"future"`; its results stay in the task. `cancel_all_tasks()` returns the number of tasks that
  were still running, not of every task the backend ran. A task cancelled before it started, a
  later task with the same uid, and a handler that an eager task factory ran to its end inside
  `submit_tasks` are handled too. The noop backend no longer keeps a finished asyncio task per
  task under an eager task factory.

- **`DragonVllmInferenceBackend`: a `queue.Empty` from `get_nowait()` no longer fails a whole batch** — the
  response loop called `empty()` and then `get_nowait()`. Dragon documents `empty()` as
  unreliable, so `get_nowait()` could still raise `queue.Empty`, and the batch processor then
  failed the batch. The loop now only calls `get_nowait()` and treats `queue.Empty` as "no answer
  yet".

- **`DragonVllmInferenceBackend`: a prompt that Dragon answers with an exception object fails its
  task** — a worker that fails a prompt puts the exception object in the response queue
  (`RuntimeError(...)`), which was returned as the prompt's result and the task was reported DONE.
  The task is now reported FAILED with `task["exception"]` set to that exception; the prompt's
  result is `"ERROR: <class>: <message>"`; the batch ends with `BatchFailed`. The string
  `"LLM inference failed ..."` that Dragon sends for a failed whole batch is not detected (it has
  no marker): such a task is still reported DONE.

- **`DragonVllmInferenceBackend`: `generate([])` no longer hangs** — a request without prompts was
  never answered, so the call waited until its timeout. `generate()` now raises `ValueError` for
  an empty prompt list. An `AITask` cannot have an empty prompt (its constructor refuses it); a
  plain dict task without prompts is still not validated and is never finished.

- **Telemetry: a batch that fails in the batch processor now ends its batch span** — the batch
  span stayed open until the next batch or the end of the session, ending with "batch did not
  finish", and the queue times of its tasks were missing. It now emits `BatchFailed` (see above).
  A batch cancelled while in flight (for example by a shutdown) still emits no end event.

- **`DragonVllmInferenceBackend`: late responses after a batch timeout no longer leak into the next
  batch** — the answers of a batch that timed out used to stay in the one response queue shared by
  all batches, and the next batch read them as its own, so a task could get another task's text and
  be reported DONE with healthy-looking telemetry (issue B2). A batch that gives up now hands its
  response queue to a background task that reads and discards the late answers and then closes it;
  the next batch uses a new queue. Batches that are fully read still share one queue, so nothing is
  allocated per batch. Shutdown now runs `Inference.destroy()` in a thread with a bounded wait
  (120 s) while the late answers are discarded. This also removes a shutdown hang: with the old
  code, one timed-out batch of 224 prompts (more late answers than one 100-slot response queue
  holds) made `shutdown()` hang, and with this change it returns in a few seconds. Checked with a
  0.5B model on one node with one GPU (1 hang in 1 run before, no hang in 5 of 5 runs after) and
  on two nodes with one GPU each (no hang in 5 of 5 runs after; the old code was not run there).

- **BEHAVIOUR CHANGE: `DragonVllmInferenceBackend` reports a timed-out AITask as FAILED, not DONE** —
  when some prompts of a task got no response within the batch deadline (300 s), the task was
  reported DONE with `"ERROR: Timeout ..."` strings as its response. It is now reported FAILED,
  with `task["exception"]` set to a `TimeoutError` and the partial response kept (answered prompts
  plus the `ERROR:` strings). `Session.wait_tasks()` now sees the failure, and in AsyncFlow the
  dependents of such a task no longer run. `generate()` and the HTTP endpoints are unchanged.
  The deadline covers the whole batch, not each task: if a batch takes longer than 300 s, every
  task with a prompt still unanswered at that point is FAILED, including tasks whose prompts
  were last in the batch. The deadline is the module constant `_BATCH_RESPONSE_TIMEOUT_S`.

- **Executable tasks submitted through `OrbitExecutionBackend` never completed** — the
  radical.orbit rhapsody plugin sends DONE notifications without `stdout`, and an executable's
  result is its stdout, so the consumer's callback failed (`KeyError: 'stdout'`) and the task's
  future never resolved. For a DONE executable without `stdout`, the backend now fetches the task
  (`get_task`) and fires DONE with its output. If the fetch fails, or the fetched task carries no
  `stdout` (as a pool dispatcher's task record does), the task is reported FAILED with the
  reason. A cancel while the fetch runs is a no-op, since the task has already finished, and
  `shutdown()` waits for fetches in flight.
- **Telemetry: `Failed to detach context` error at shutdown, and task spans without a parent** —
  `TelemetryManager.start()` attached the session span as the ambient OTel context of the
  asyncio task that called it. When `stop()` ran in another task, OTel logged
  `ERROR Failed to detach context` (`ValueError: ... was created in a different Context`). Task
  events emitted from a context the session never touched, e.g. ORBIT callbacks, gave task spans
  without a parent. The ambient session span also leaked into the caller's OTel context. The
  session span is now never attached: it is the explicit parent of task and scope spans that
  have no caller span.

## [0.7.0] 2026-11-09

### Changed

- **HPC test suite restructured into groups** — `tests/integration/test-hpc/run_suite.py`
  runs `tasks`, `placement`, `scale`, and `mpi` as separate `dragon` launches in one
  allocation, each with a time budget, and merges the results into one JUnit file. A crash
  or hang costs that group, not the whole run, and appears as a failed `<group>.launcher`
  test. Duplicate tests were merged, leaving 19 tests instead of 24, and GPU tests now check
  the exact GPU assigned. `RHAPSODY_RUN_SCALE` is removed: use `-m scale`. The new
  `RHAPSODY_HPC_REQUIRE` turns a missing capability into a failure instead of a skip. The
  throughput benchmark moved to `tests/integration/test-hpc/benchmarks/dragon_throughput.py`.

- **Task metrics no longer carry `task_id`** — `tasks_*` and
  `task_duration_seconds` aggregate per (session, backend, executable,
  task_type). The `task_id` attribute opened a new metric series for every task:
  memory grew with the task count, and it was the most expensive part of
  per-event processing. Per-task identity stays on the task spans; dashboards
  that grouped these metrics by `task_id` need to use the spans. Event ids are
  built without a `UUID` object (still UUID4 hex).
  Together about 30% less telemetry cost per task and per dependent step.
- **Dragon pin raised to `dragonhpc==0.15.0`** in the `dragon` extra (was
  `==0.14.1`). radex needs `DDict.wait_for_keys()` (first in 0.14.2), and 0.15.0
  supports co-located attach to a running Dragon runtime, which 0.14.1 lacks.
  Dragon start-up and teardown are noticeably slower on 0.15.0 (35-60% longer
  Dragon test suites on Perlmutter). Because the `backends`/`all` extras also
  include `dragon`, they now resolve `dragonhpc[ai]` at 0.15.0 (vLLM
  `>=0.11,<0.20`); the `ai` extra on its own stays unpinned.

### Fixed

- **Telemetry dropped events on `stop()`** — `stop()` gave the event backlog a
  fixed 5 s to drain and then dropped the rest, logging only that the drain had
  not finished: a 100k-task session lost 59% of its task events. It now queues
  the stop sentinel behind the backlog and waits for the dispatch loop to reach
  it, as long as the backlog shrinks (logging progress). A crashed dispatch loop
  is reported at once, a stalled one is cancelled after one stall window, and
  both warnings give the number of events not processed.
  `start_telemetry(drain_on_stop=False)` skips the backlog instead (discarded
  with a warning) for a fast shutdown, e.g. close to a job walltime.
- **`tasks_running` counted tasks that never ran** — a task that ended before
  RUNNING decremented the gauge without a matching increment, and its -1 could
  land on a different label set than its +1. Each task now counts once, and its
  -1 uses the labels of its +1.
- **`DragonExecutionBackend` oversubscribed partial-node Slurm allocations** (#95) —
  Dragon's `Batch` starts `os.cpu_count() // 2` workers per node, even when the job may use
  only part of the node: a 4-CPU job on a 512-CPU node got 256 workers on those 4 CPUs, and
  every task took minutes. When the job may use fewer physical cores than that on the nodes
  Batch uses, the backend now passes `workers_per_node` (one per allowed core on the smallest
  node) and logs a warning. Batch's placement capacity for process and MPI jobs is unchanged,
  so those jobs still place ranks as if the job had whole nodes. A `workers_per_node` in
  `batch_kwargs` takes precedence; `size_pool_to_affinity=False` keeps Batch's sizing and only
  warns. Whole-node allocations are unchanged. Supersedes the `Node.num_cpus` patch first
  proposed in #106, which also shrank the placement capacity and hung process jobs with more
  ranks than `allowed // 2`.

- **Dragon process/job exit codes reported like the other backends** — a
  non-zero exit code from a `process()`/`job()` task (executables, and functions
  run via `process_template`/`process_templates`) no longer becomes a
  `SystemExit` in `task["exception"]`, which exited the caller when the task was
  awaited. `task["exit_code"]` is now set (`0` on success; for a job, a non-zero
  code from Dragon's per-rank list, whose order is not guaranteed — all codes
  stay in `task["return_value"]`), and awaiting a failed task raises
  `TaskExecutionError(uid, stderr, exit_code)` with the task's stderr (for
  templated functions, the rank's traceback), as documented and as the
  concurrent and dask backends do.
  `task["exception"]` stays `None` for these failures.
- **Dragon-side cancellations reported off the event loop** — when Dragon
  cancelled a task itself (a timeout or an upstream cancel, surfacing as
  `TaskCancelledError` from `get()`), `DragonExecutionBackend` called the
  registered callback with `CANCELED` directly on its `dragon_monitor_loop`
  thread, while `DONE`/`FAILED` were handed to the event loop with
  `call_soon_threadsafe`. Consumers that touch asyncio from the callback had
  those calls rejected (and the error swallowed by the monitor loop), so
  dependents waited on their own periodic scans. Cancellations now take the
  same `call_soon_threadsafe` path; a task already reported by `cancel_task()`
  is still reported only once.
- **Dragon MPI jobs launched with Cray's PMI everywhere** — `DragonExecutionBackend`
  passed no PMI to `Batch.options()`, so every `process_templates` job got Batch's
  default, `PMIBackend.CRAY`. That is right for Cray MPICH, but with Open MPI each
  rank ran as a one-rank job with no error (Open MPI 5), or every rank exited 1
  (Open MPI 4.1). A new `pmi` argument (`"pmix"`, `"cray"`, `"none"` or a
  `PMIBackend`) sets the PMI for every job, and `"pmi"` in a task's
  `task_backend_specific_kwargs` overrides it; only job submissions get it, and an
  unknown name fails any task. With neither, Batch's default is kept, and a warning
  is logged once for each kind of job it can break: an executable with several ranks,
  and a Python function with one rank or with several. Under Cray MPICH
  (`CRAY_MPICH_DIR` or `CRAY_MPICH_VERSION` set), where that default is right, a debug
  line takes its place. The first multi-rank job without a `timeout`, or with `None`,
  which now means the default, logs a warning too: when a rank dies, Dragon does not
  end the job, and the other ranks wait until the timeout (`1e9` s by default).
  `"pmi": "none"` declares a job's processes non-MPI: they run without a PMI, and
  neither warning is logged. No job is refused.
- **Example 02's and the tutorials' parallel function jobs crashed on a non-Cray
  node** — with Batch's default PMI, every rank of a 2+2 Python function job aborted
  with "double free or corruption" (exit code -6) under Dragon 0.14.1 and 0.15.0.
  Their parallel jobs now set `"pmi": "none"`.

- **`pip install rhapsody-py[dragon]` could not import Dragon's `Batch`** —
  dragonhpc 0.15.0 imports `requests` in `dragon.workflows.batch`, but lists it
  only under its own extras, so a plain install failed with
  `ModuleNotFoundError: No module named 'requests'`. The `dragon` extra now
  requires `dragonhpc[requests]==0.15.0`.

- **`discover_backends()` reports real availability** — a backend is available only when its
  runtime dependencies are importable (new `BaseBackend.is_available()`); Dragon,
  RADICAL-Pilot and Orbit were reported available without them.
- **`OrbitExecutionBackend` is exported from `rhapsody.backends`**, like the other backends.
- **Docs**: real `DragonExecutionBackend` constructor, no `Session.get_statistics()`, correct
  default session uid, removed never-implemented `RHAPSODY_LOG_LEVEL` / `RHAPSODY_WORK_DIR`.

### Removed

- **Python 3.9 and 3.10 support** — RHAPSODY now requires Python 3.11 or
  newer (`requires-python = ">=3.11"`). Python 3.9 reached end of life in
  October 2025 and 3.10 in October 2026, and CI no longer tests them. The 3.8,
  3.9 and 3.10 classifiers are gone, and the install, contributing and AI
  backend docs say 3.11.

### Added

- **Agent Skills** — `skills/rhapsody-execution/` teaches AI coding agents to run RHAPSODY
  workloads (backends, tasks, resources, CPU/GPU affinity, failures, multi-node Dragon).

## [0.6.0] 2026-10-19

### Fixed

- **`DaskExecutionBackend` PicklingError on async function tasks** — `submit_tasks`
  wrapped every async callable in a local closure decorated with
  `@functools.wraps(task["function"])` before submitting it. `@wraps` copies the
  original function's `__module__`/`__qualname__` onto the closure, so pickling it
  by reference resolved to a *different* object living at that name and raised
  `PicklingError: Can't pickle <function ...>: it's not the same object as
  module.name`. Dask workers already natively detect `iscoroutinefunction()` on a
  submitted callable and run it on the worker's own event loop (no thread pool) —
  sync and async callables are now both submitted directly (optionally through
  `functools.partial` to pre-bind kwargs), eliminating the wrapper entirely rather
  than patching around it.
- **`DaskExecutionBackend._check_resources_satisfiable()` could never detect a
  satisfiable resource request** — it called `Client.scheduler_info()`, which for
  an asynchronous client always returns a cached snapshot with an empty `workers`
  mapping (see that method's own docstring). Every resource-constrained task
  failed regardless of whether a matching worker actually existed. Fixed to use
  `await client.scheduler.identity()`, Dask's own documented alternative for a
  live per-worker view (called with no `n_workers=` kwarg — that parameter is
  absent on older `distributed` releases still within this project's
  `dask[distributed]>=2023.0.0` support range and raises `TypeError` there).
- **`DaskExecutionBackend` could silently share one Dask `Future` across two
  distinct tasks** — `client.submit()` defaults to `pure=True` with no explicit
  `key`, deriving the Dask key from `tokenize(func, kwargs, *args)`. Two RHAPSODY
  tasks calling the same function with the same arguments tokenized to the
  identical key, so the second `submit()` silently returned the first task's
  `Future` instead of doing independent work. Fixed by always passing
  `key=task["uid"]` (unless the caller already set one via
  `task_backend_specific_kwargs`).
- **`DaskExecutionBackend.shutdown()` always closed the Dask `Client`**, even one
  the caller supplied via `client=`/`cluster=` — the constructor already tracked
  `_client_provided`/`_cluster_provided` but never consulted them at shutdown.
  Ownership is now tracked explicitly (`_owns_client`) and `shutdown()` only
  closes a client this backend created itself.

### Changed

- **`DaskExecutionBackend`** no longer mutates the caller's task dict for
  submission bookkeeping: `task["args"]` is no longer rewritten, and
  `asyncio.Future` arguments are no longer silently filtered out of `args`
  (nothing in RHAPSODY's task contract puts one there; a genuinely unpicklable
  argument now surfaces as a real, attributable submission failure on that task
  instead of silently shifting positional args). The Dask `Future` handle moved
  off the shared task dict into a private per-task runtime record.
- **`DaskExecutionBackend.submit_tasks()`** now raises `ValueError` immediately for
  a task specifying neither `function` nor `executable`, instead of recording it
  as a per-task `FAILED` callback — this is a caller programming error, not a
  runtime submission failure. Also raises `BackendError` if the Dask client
  itself is unusable (e.g. scheduler connection lost), rather than attributing a
  whole-backend outage to whichever task happened to be submitting at the time.
- **`DaskExecutionBackend`** now requires an externally-supplied `client=` to have
  been constructed with `asynchronous=True`; raises `ValueError` at init time
  otherwise instead of failing confusingly later.
- Registered callbacks on `DaskExecutionBackend` may now be sync or async
  callables; a raising callback is caught and logged instead of corrupting task
  completion state.

### Added

- **Data-linking capability flags on `BaseBackend`** —
  `supports_implicit_data_linking` and `supports_explicit_data_linking` (both
  `False` by default; `True` on `RadicalExecutionBackend`) declare which data-linking
  hooks a backend implements. Workflow engines such as AsyncFlow call
  `link_implicit_data_deps` / `link_explicit_data_deps` only on backends that declare
  the matching capability. Backends declaring explicit linking must return a
  data-dependency descriptor containing at least `"target"`. Previously AsyncFlow
  called the hooks on every backend and expected a descriptor that only RADICAL-Pilot
  returned, so any explicit `OutputFile` → `InputFile` dependency shut the engine down
  on all other backends.
- `examples/07-dask-backend-slrum-cluster.py` — `DaskExecutionBackend` against a
  real Slurm allocation via `dask_jobqueue.SLURMCluster`, including the
  `asynchronous=True`/`async with` construction required for non-`LocalCluster`
  cluster managers driven from async code (see `docs/getting-started/advanced-usage.md#dask-distributed-backend`).
  Documented in `examples/README.md`.
- Regression tests for all four fixes above, plus client/cluster
  ownership-on-shutdown tests, async-callback and callback-isolation tests, and a
  test proving the deleted `@wraps`-closure pattern really did break pickling.
- **New `rhapsody.backends.data` package**, introducing two data backends:
  - **`RedisDataBackend`** — launches and owns one or more independent
    `redis-server` processes and hands back a `host:port` endpoint per node.
  - **`DragonDataBackend`** — constructs and owns a Dragon `DDict` and hands
    back its serialized descriptor.
  - Both follow a shared `DataBackend`/`Endpoint` lifecycle (state machine
    `CREATED → STARTING → {READY, FAILED}`, `{CREATED,READY,FAILED} →
    SHUTDOWN`; idempotent `start()`/`shutdown()`; `await RedisDataBackend(...)`/
    `await DragonDataBackend(...)` as a single step, consistent with every
    execution backend), and neither constructs a client itself — callers build
    whichever client they want (RADEX's typed clients, or a native one like
    `redis-py`/`dragon.data.ddict.DDict.attach()`) from the endpoint.
  - `Session` now accepts `DataBackend` instances in the same list/`add_backend()`
    call as execution backends, for shared lifecycle/`work_dir` bookkeeping and
    inclusion in `session.close()`.
  - New docs: **AI**, **Data**, and **Execution** top-level sections
    (`docs/ai/index.md`, `docs/data-backends/{index,redis,dragon}.md`,
    `docs/execution/index.md`).
  - New examples under `examples/data/`: paired Redis/Dragon producer/consumer
    scripts, once using RADEX's typed clients and once using plain
    `redis-py`/native `dragon.data.ddict.DDict`.

## [0.5.0] - 2026-08-20

### Added

- **`OrbitExecutionBackend`** — submits tasks to a remote HPC node through the
  ORBIT broker/endpoint infrastructure (`radical.orbit`); the endpoint node
  runs a RHAPSODY plugin with a local backend (e.g. Dragon) that actually
  executes the work. Delegates to `RhapsodyClient` internally, inheriting
  template compression, pipelined batching, and event-based wait/batch
  notifications.
- **`NoopExecutionBackend`** — tasks are marked `DONE` immediately without
  executing anything; for benchmarking RHAPSODY's own submission/orchestration
  overhead independent of any real backend.
- **Dragon 0.14.1 public API migration completed** for `DragonExecutionBackend`
  — task metadata (`name`, `timeout`, `stdout`/`stderr`) now goes through
  `Batch.options()` rather than direct kwargs to `process()`/`job()`/`function()`,
  matching the 0.14.1 API. `V1`/`V2` backends and the `BatchError`/`Policy`
  imports they required are removed; `DragonExecutionBackendV3` is kept only as
  a deprecated alias.
- **`DragonVllmInferenceBackend` migrated to `dragon.ai.inference`** — moved from
  `rhapsody.backends.inference` to `rhapsody.backends.ai`, and from a YAML
  `config_file=` argument to typed config objects (`ModelConfig`,
  `HardwareConfig`, `BatchingConfig`, `GuardrailsConfig`, `DynamicWorkerConfig`
  in the new `rhapsody.backends.ai.config`), re-exported as-is from
  `dragon.ai.inference`. **Breaking change** for existing callers still passing
  `config_file="config.yaml"` — see `docs/ai/index.md` for the new
  constructor shape.
- `DragonVllmInferenceBackend` now supports `await DragonVllmInferenceBackend(...)`
  as a single step, consistent with every other backend (`DragonExecutionBackend`,
  `ConcurrentExecutionBackend`, `DaskExecutionBackend`, `RadicalExecutionBackend`).
  The existing two-step `backend = DragonVllmInferenceBackend(...); await backend.initialize()`
  pattern still works unchanged. Docs, README, examples, and the tutorial
  notebook updated to the new pattern.
- **conda packaging** — added a conda-forge staged-recipes candidate
  (`recipe/meta.yaml`), excluded from the `check-yaml` pre-commit hook since
  conda recipes use Jinja templating that isn't plain YAML.
- **ReadTheDocs configuration** (`.readthedocs.yaml`) — builds docs via
  `mkdocs`, installing the `.[docs]` extra.

### Fixed

- **`__version__` drifted from package metadata** — the 0.4.0 sdist shipped
  `__version__ = "0.2.0"` while `pyproject.toml` said `0.4.0`. `__version__` is
  now derived from the installed distribution's metadata
  (`importlib.metadata.version("rhapsody-py")`), so `pyproject.toml` stays the
  single source of truth and the two can't drift again.
- **Task completions silently dropped under load** — `submit_tasks()` used to
  register each task into `_monitored_batches` only after building the *entire*
  batch, so a fast task could complete and be polled by the monitor thread
  before its own registration landed; the monitor loop then treated the
  unmatched tuid as "already delivered as cancelled" and dropped the result
  permanently. `build_task()` now registers each task immediately after Dragon
  dispatch, and the monitor loop buffers (`_pending_tuids`) and retries any
  tuid that arrives before registration instead of assuming cancellation.
  `cancel_task()` now marks confirmed cancellations in `_cancelled_tuids` so
  genuinely cancelled tuids are still discarded immediately.
- **Dragon exit codes not surfacing as `FAILED`** — Dragon 0.14.1's
  `process()`/`job()` tasks return a non-zero exit code as the task *result*
  instead of raising, so a failed executable was silently reported `DONE`.
  Non-zero `int`/`list[int]` results from process/job tasks are now normalized
  to a raised `SystemExit` so RHAPSODY delivers `FAILED` as expected.
- **`runinfo/` directory left behind after every run** — Dragon's `task_logs`
  feature (needed so `capture_stdio=False` tasks get real stdout/stderr content
  back via `get_stdout()`/`get_stderr()`) creates a `runinfo/<run-id>/` tree and
  `manifest.jsonl` in the working directory. `shutdown()` now removes it via
  `Batch.log_dir()` after `join()`/`destroy()` complete.
- **CI silently reporting broken Dragon installs as "skipped"** — `make test-ci`
  treated *any* `test-dragon-only` failure (dragon launcher genuinely missing,
  or dragon present but broken) as "Dragon not available on this Python
  version" and reported success either way. It now only skips when the
  `dragon` launcher itself isn't on `PATH`; a real test failure now fails the
  build.
- **Missing `flask`/`gunicorn` dependency** — `dragon.workflows.batch` imports
  `dragon.telemetry.telemetry` unconditionally, which requires `flask`/
  `gunicorn` even when telemetry is never used; `dragonhpc`'s own package
  metadata doesn't declare them. Added to the `dragon` extra in
  `pyproject.toml`, and CI now installs via `pip install -e ".[dragon]"`
  instead of a bare `pip install dragonhpc` so the extra actually takes effect.
- Stale test assertion in `test_monitor_loop_get_called_after_poll` expecting
  `get(block=False)`; the code correctly calls `get(block=True)` (poll() and
  the DDict write aren't atomic) since an earlier fix — the test just never
  caught up.

## [0.4.0] - 2026-06-11

### Added

- **Dragon 0.14.0 full migration** — `DragonExecutionBackendV3` is fully ported
  to the DragonHPC 0.14.0 API. Key changes:
  - **Sharded DDict** — task results are now read from the correct DDict shard
    using `results_ddict.manager(shard_idx)[tuid]`, matching how Dragon 0.14.0
    writes results per `manager_idx`. The previous unsharded access caused the
    monitor loop to block indefinitely.
  - **Real task cancellation** — `cancel_task()` now calls Dragon's
    `batch_task.cancel()` instead of a soft/fake cancel. Cancelled tasks are
    eagerly removed from both `_task_registry` and `_monitored_batches`,
    preventing the monitor thread from stalling on DDict polls for tasks that
    will never deliver results.
  - **Stdout capture restored** — Dragon 0.14.0 removed the unconditional
    `stdout=Popen.PIPE` that Dragon 0.13.2 applied automatically. RHAPSODY now
    explicitly injects it across all five `ProcessTemplate` construction paths so
    stdout is captured for every process and executable task by default. Users can
    override it via `process_template`.
  - **Python 3.13 support** — Dragon 0.14.0 extends support to Python 3.13; the
    CI matrix and `pyproject.toml` extras comment are updated accordingly.

- **HPC integration test suite** (`tests/integration/test-hpc/dragon/`) — 25
  end-to-end tests across five categories: multi-node GPU execution, single-node
  GPU, task pinning and affinity, scale/stress (10 K+ tasks), and MPI
  (mpi4py gather/allreduce/broadcast). Topology is detected dynamically from
  `dragon.native.machine.System`; tests auto-skip when the required resources
  are absent. The entire suite is excluded from CI via a `pytest_ignore_collect`
  hook and only runs on a live cluster with `RHAPSODY_HPC=1`.

- **HPC machine guides** — new setup guides for PSC Bridges-2 (SSH-based Dragon
  launcher with TCP transport) and Purdue Anvil (Cray PE stack, identical to
  Delta). The HPC machines index now clarifies that `ConcurrentExecutionBackend`
  works out of the box on every machine, while `DragonExecutionBackendV3`
  requires machine-specific configuration documented per page.

- **Team and contributor documentation** — `docs/project/team.md` and
  `README.md` updated to credit both the RADICAL Research Group (Rutgers) and
  the HPE team.

### Changed

- **`TaskStateManager.update_task`** — removed per-call `asyncio.get_running_loop()`
  / `try-except RuntimeError` on-loop detection. All backends already call this
  from the event loop; the check was firing 128 K+ times per 64 K-task workload
  and always taking the inline branch. The method now calls the implementation
  directly. Unused `asyncio.Lock` also removed.

- **`_build_process_template_kwargs` helper** — ProcessTemplate construction
  across all five task priorities is consolidated into a single helper, adopted
  from the `ashao/dragon-executor-hanging-bugfix` branch and adapted for
  RHAPSODY's `stdout_pipe` semantics. Co-Authored-By: Andrew Shao (HPE).

### Fixed

- **Monitor loop race condition** — the two-step `if tuid not in dict` / `dict[tuid]`
  access in `_monitor_loop` was a TOCTOU race with `cancel_task` running on the
  event loop. Replaced with a single atomic `dict.get(tuid)` call.

- **Python 3.13 `asyncio.get_event_loop()` error** — the `backend_v3` test
  fixture called `asyncio.get_event_loop()` in a sync context. Python 3.13
  tightened this from a `DeprecationWarning` to a hard `RuntimeError`. Fixed
  by using `asyncio.new_event_loop()` instead.

- **`long_running` task fixture unresponsive to cancellation** — the integration
  test helper used `time.sleep(60)`, which ignores Dragon's `kill_by_exception`
  mechanism until the sleep finishes (up to 60 seconds). Changed to a
  `while True: time.sleep(0.1)` loop so the Dragon worker is freed within
  ~100 ms of cancellation.

## [0.3.1] - 2026-05-19

### Fixed

- Pinned `dragonhpc==0.13.2` in the `dragon` optional dependency. Dragon 0.14.0
  changed DDict write routing in `Batch` such that `DragonExecutionBackendV3`'s
  monitor loop blocks indefinitely on every task result. Users on Dragon 0.14.0
  should upgrade to the forthcoming release that includes the full migration fix.

## [0.3.0] - 2026-05-15

### Added

- **`SpanBuffer`** — new public, thread-safe span collector that replaces
  `InMemorySpanExporter` as RHAPSODY's internal span store. Uses `list.extend()`
  for O(1) appends (vs. the exporter's O(n²) `tuple +=` per flush). `shutdown()`
  is a no-op so spans remain accessible after `tracer_provider.shutdown()`.
  `get_finished_spans()`, `clear()`, and `force_flush()` match the
  `InMemorySpanExporter` API.

- **Provider-agnostic OTel injection** — `TelemetryManager.__init__()` and
  `Session.start_telemetry()` accept three new optional parameters:
  - `span_processors: list | None` — OTel `SpanProcessor` instances
    (e.g. `BatchSpanProcessor(OTLPSpanExporter())`) added to RHAPSODY's private
    `TracerProvider` alongside the internal `SpanBuffer`. Callers own exporter
    construction; RHAPSODY never imports specific exporter classes.
  - `metric_readers: list | None` — OTel `MetricReader` instances
    (e.g. `PeriodicExportingMetricReader(OTLPMetricExporter())`) added to
    RHAPSODY's private `MeterProvider` alongside `InMemoryMetricReader`.
  - `resource: Resource | None` — optional OTel `Resource` override.
    `None` (default) calls `Resource.create()` which reads `OTEL_SERVICE_NAME`
    and `OTEL_RESOURCE_ATTRIBUTES` from the environment automatically.

- **`TelemetryManager.annotate_current_span(event)`** — records a `BaseEvent`
  as an OTel span event (with serialized attributes) on the currently active
  span. No-op when no valid span is active or telemetry is stopped.

- **`TelemetryManager.register_span_enricher(func)`** — registers a callback
  invoked at `TaskCreated` time that returns extra `dict` attributes to stamp
  onto the task's OTel span. Multiple enrichers are applied in registration
  order. Used by orchestration layers (e.g. AsyncFlow) to inject workflow-level
  grouping keys.

- **`TelemetryManager.export_as_otlp(path=None)`** — serializes all finished
  spans to a standards-compliant OTLP JSON payload (the POST `/v1/traces` wire
  format: 32/16-char hex IDs, nanosecond timestamps as strings, typed KV
  attributes). Returns the JSON string and optionally writes to `path`.

- **`TelemetryManager._task_contexts`** — internal dict that captures the OTel
  context (`context.get_current()`) at `TaskCreated` emit time and restores it
  via `attach/detach` in `_process_event()`. This is the standard in-process OTel
  propagation pattern across asyncio task boundaries.

- **`TelemetryManager._session_ctx_token`** — stores the attach token for the
  session span context, detached cleanly in `stop()`.

### Performance

- **Batch-drain dispatch loop** — replaced the per-event
  `asyncio.wait_for(queue.get(), timeout=0.05)` pattern in `_dispatch_loop`
  with a batch-drain approach that reduces asyncio event-loop interactions from
  O(N) to O(N/500) under burst load.

  Key changes:
  - Fast path: drain up to 500 events per iteration with `queue.get_nowait()`
    (plain `deque.popleft()` — zero asyncio scheduling overhead, no timer handle,
    no `Task` allocation per event). Fall back to a blocking `await queue.get()`
    only when the queue is empty.
  - `asyncio.sleep(0)` yielded once per *full* batch, not once per event.
    Partial batches block naturally on the next `await queue.get()`.
  - `_flush_batch()` — new helper that processes OTel instruments, writes the
    JSONL checkpoint, and dispatches to subscribers for an entire batch at once.
    Subscriber dispatch is guarded by `if self._subscribers` to skip the inner
    loop when no subscribers are registered.
  - `_write_batch()` — new helper that serializes a batch of events and issues a
    **single `file.write()` call** per batch. Uses
    `dataclasses.fields() + getattr` instead of `dataclasses.asdict()`: avoids
    the deep-recursive copy, and correctly captures `init=False` class-level
    fields (e.g. `event_type`) that `vars()` / `__dict__` miss on frozen
    dataclass subclasses.
  - Checkpoint file opened with `buffering=131072` (128 KB block buffer) instead
    of `buffering=1` (line-buffered). The previous setting issued one `write()`
    syscall per event — up to 80 000 syscalls for a 40 K-task session.
  - **Sentinel-based shutdown** — `stop()` sets `_running=False`, awaits
    `queue.join()` with a 5 s timeout to guarantee full drain, then pushes
    `_STOP_SENTINEL` to unblock the dispatch loop cleanly. `emit()` is now a
    no-op after `stop()` to prevent late emissions racing with the sentinel.

  Measured at 40 000 tasks (`DragonExecutionBackend`):

  | | Telemetry overhead |
  |---|---|
  | Before (per-event `wait_for`) | +7 s (3.66× slower than no-telemetry) |
  | After (batch-drain) | +2 s (1.73× slower than no-telemetry) |

  **71% reduction in telemetry overhead** at 40 K tasks.

### Fixed

- **Task callback contract (`stdout`/`stderr`)** — `task["stdout"]` and `task["stderr"]` are now guaranteed to be `str` (never absent, never `None`) after any DONE or FAILED callback across all backends. `DragonExecutionBackendV3`, `ConcurrentExecutionBackend`, and `DaskExecutionBackend` each had paths that left the key missing or set it to `None`, causing `KeyError: 'stdout'` in consumers using bracket notation. A new `pytest.mark.result_contract` marker groups seven cross-backend regression tests that enforce this invariant.

- **`TaskCreated` as task span head** — task spans were previously opened at
  `TaskSubmitted`, leaving `TaskCreated` (the earliest lifecycle event) with
  only a `trace_id` and no `span_id` in the JSONL. The span is now opened at
  `TaskCreated` so all lifecycle events carry both `trace_id` and `span_id`,
  making the JSONL 100% OTel-aligned from the first event.

- **Same-batch span ordering hazard** — when `TaskCreated` and
  `TaskCompleted` / `TaskFailed` land in the same 500-event batch,
  `_process_event` closes the span before `_span_ids_for_event` can look it up
  for intermediate events in the batch. Fixed by:
  - `_completed_span_ctx` dict: stores the `SpanContext` snapshot when a span
    is ended so intermediate events in the same batch can still retrieve it
    via `.get()` (not `.pop()`).
  - Terminal events (Completed/Failed/Canceled) `.pop()` the entry, ensuring
    no unbounded growth.
  - Same fix applied to the session span: `_completed_session_ctx` snapshot is
    taken at `SessionEnded` so JSONL serialization for same-batch session events
    still finds a valid context.

- **`ResourceUpdate` JSONL correlation** — `ResourceUpdate` events now carry
  the session span's `trace_id` and `span_id` (previously `(None, None)`),
  making node and GPU metrics queryable within the session trace in Jaeger /
  Tempo.

- **`TaskSubmitted` / `TaskQueued` fallback** — if `TaskCreated` was never
  seen (incomplete lifecycle, e.g. task registered before telemetry started),
  `TaskSubmitted` opens the task span instead, preserving best-effort
  correlation.

- **External trace/span injection** — components outside RHAPSODY (e.g. an
  orchestration layer or application code) can now emit events that carry an
  explicit `trace_id` / `span_id` and have them written to the JSONL with the
  correct OTel correlation IDs, enabling cross-component trace stitching.

- **Memory leak in `ConcurrentExecutionBackend._run_executable`** — file
  handles (`stdout_f`, `stderr_f`) opened for `capture_stdio=True` tasks were
  not closed on exception paths (subprocess launch failure, timeout, etc.).
  Refactored to initialize both handles and `exit_code` before the `try` block
  and close them in `finally`, eliminating the leak.

- **OTel span parent hierarchy** — task spans previously had no parent span and
  scattered across multiple unrelated traces. Root cause: `_dispatch_loop` runs
  in a separate asyncio `Task` and does not inherit the calling coroutine's OTel
  context. Fix: capture `context.get_current()` at `TaskCreated` emit time,
  store in `_task_contexts`, restore via `attach/detach` in `_process_event()`.
  All task spans now correctly nest under the session root span in the trace
  hierarchy.

- **`span_scope()` session span fallback** — when called from a context with no
  valid active span (e.g. inside a block body spawned before `start_telemetry()`),
  `span_scope()` now explicitly uses `self._session_span` as the parent context
  instead of creating a root span. Replaces custom `_null_context()` with stdlib
  `nullcontext`.


### Changed

- **`TelemetryManager.export_as_otlp()`** — renamed from
  `export_traces_otlp_json()` for consistency with the OTel ecosystem naming
  convention.

- **`TelemetryManager.start()` OTel provider setup** — always uses
  `Resource.create({"service.name": "rhapsody", "session_id": ...})` as the
  default resource (reads `OTEL_SERVICE_NAME` from env automatically as
  fallback). Caller-supplied `span_processors` are added via
  `tracer_provider.add_span_processor()` after the internal `SpanBuffer` processor.
  Caller-supplied `metric_readers` are appended to the `MeterProvider` reader
  list alongside the internal `InMemoryMetricReader`.

### Docs

- **`docs/telemetry/integrations.md`**:
  - Fixed "Connecting an OTLP exporter" section: removed the broken
    `set_tracer_provider()` pattern (RHAPSODY creates private providers and
    ignores globals) and replaced with the correct `span_processors=` injection.
    Added tip block showing env-var configuration for Honeycomb/Grafana Cloud.
  - Fixed "Grafana + Prometheus Step 3": removed `set_meter_provider()` pattern;
    replaced with `metric_readers=[PrometheusMetricReader()]`.
  - Updated "What RHAPSODY produces" table: `InMemorySpanExporter` → `SpanBuffer`.

- **`docs/telemetry/quickstart.md`**: added three missing rows to the
  `start_telemetry` parameters table (`span_processors`, `metric_readers`,
  `resource`).

- **`docs/telemetry/reference.md`**: added "Span annotation and enrichment API"
  section documenting `span_scope()`, `annotate_current_span()`,
  `register_span_enricher()`, and `export_as_otlp()`.

- **`docs/telemetry/index.md`**: updated "OpenTelemetry compatibility" paragraph
  to accurately describe the private-provider model and direct users to the
  `span_processors`/`metric_readers` injection API.

- `ComputeTask`: new `capture_stdio: bool = False` parameter. When `True`, stdout and stderr from executable tasks are redirected directly to files (`{work_dir}/{session_uid}/{task_uid}.stdout` / `.stderr`) with zero in-memory buffering. `task.stdout` and `task.stderr` then hold file paths instead of decoded strings. Function tasks are unaffected regardless of the flag value.
- `ConcurrentExecutionBackend`: honours `capture_stdio` by passing open file handles to `asyncio.create_subprocess_exec` / `asyncio.create_subprocess_shell`; the kernel writes directly, no Python-level buffering.
- `DaskExecutionBackend`: honours `capture_stdio` in the module-level `_run_executable` function; file handles are passed to `subprocess.run` inside the worker process.
- `DragonExecutionBackendV3`: honours `capture_stdio` by wrapping the command in `bash -c "cmd 1>out 2>err"`, bypassing Dragon's internal PIPE infrastructure entirely.
- `BaseBackend`: added `_work_dir: str` (defaults to `os.getcwd()`) and `is_attached: bool = False`. `Session.add_backend()` is now the single authority that sets `_work_dir = {session.work_dir}/{session.uid}` and flips `is_attached = True`.
- `Session.add_backend()`: raises `RuntimeError` if the same backend instance is added to more than one session, preventing silent sharing bugs.
- Unit tests for `capture_stdio` across `ConcurrentExecutionBackend`, `DaskExecutionBackend`, and `DragonExecutionBackendV3`.
- Getting-started guide: new **Capturing stdout/stderr to Files** section in `docs/getting-started/advanced-usage.md`.

## [0.2.0] - 2026-04-04

### Added

- **Telemetry Abstraction Layer (TAL)**: new `rhapsody.telemetry` package providing event-driven, backend-agnostic observability built on the OpenTelemetry Python SDK.
    - `TelemetryManager`: central orchestrator owning the asyncio event bus, OTel `MeterProvider` + `TracerProvider` (in-memory), JSONL checkpoint writer, and subscriber fan-out.
    - `Session.enable_telemetry(resource_poll_interval, checkpoint_interval, checkpoint_path)`: one-call activation; returns a `TelemetryManager` wired into the task state manager and all registered backends.
    - **Event types**: `SessionStarted`, `SessionEnded`, `TaskSubmitted`, `TaskQueued`, `TaskStarted`, `TaskCompleted`, `TaskFailed`, `ResourceUpdate` — all frozen dataclasses with consistent `event_id`, `event_time`, `emit_time`, `session_id`, `backend` fields.
    - **OTel trace hierarchy**: session span (root) → task spans (children, opened on `TaskStarted`, closed on `TaskCompleted`/`TaskFailed`) → `ResourceUpdate` events anchored to the session span. Every JSONL line carries `trace_id` and `span_id`.
    - **`ResourceUpdate.resource_scope`**: computed discriminator field (`"per_node"` or `"per_gpu"`) set automatically from `gpu_id`. Replaces ad-hoc `gpu_id is None` checks throughout consumers.
    - **Per-GPU telemetry**: `ResourceUpdate` events with `resource_scope="per_gpu"` carry only `gpu_percent` and `gpu_id`; `cpu_percent`, `memory_percent`, and all I/O fields are `None` on per-GPU events. Node-level aggregates use `resource_scope="per_node"`.
    - **Backend adapters**:
        - `ConcurrentTelemetryAdapter`: psutil for CPU/memory/disk/net; pynvml (NVIDIA only) for per-device GPU, initialized once at thread start. `ImportError` on missing pynvml is silent; driver failures (e.g., no NVIDIA kernel module loaded) log a one-time `WARNING`.
        - `DaskTelemetryAdapter`: polls `scheduler_info()` per worker; emits disk I/O deltas from cumulative Dask counters; net I/O and GPU not exposed by Dask.
        - `DragonTelemetryAdapter`: reads Dragon's `dps` metric queue; emits per-device GPU events tagged with `device_id`; supports NVIDIA, AMD, and Intel GPU vendors.
    - **Adapter registration**: failures during `_attach_telemetry_adapter` now log at `WARNING` with full traceback instead of silently passing.
    - `TelemetryReader` and `TelemetrySubscriber`: typed pull/push interfaces over `TelemetryManager`.
    - `TelemetryManager.summary()`, `.task_spans()`, `.task_count()`, `.session_duration()`: convenience methods returning plain dicts; no OTel knowledge required.
    - JSONL checkpoint file (`rhapsody.session.<id>.<ts>.telemetry.jsonl`): line-buffered, readable during a live run; contains `event`, `metric`, and `span` sections.
    - OTel contract test suite: `tests/unit/telemetry/conftest.py` (`AdapterCapabilities`, `assert_resource_update_contract`) + `tests/unit/telemetry/test_otel_contract.py` (parametrized across Concurrent, Dask, Dragon).
    - Full telemetry documentation: `docs/telemetry/` (overview, events & metrics reference, quick start, integrations).
- `DragonExecutionBackendV3`: migrated to the Dragon batch.py streaming pipeline. Tasks submitted via `session.submit_tasks()` are dispatched individually by a continuously running background thread — there is no compile or start step.
- `DragonExecutionBackendV3`: accepts two new constructor parameters: `num_nodes` (total nodes) and `pool_nodes` (nodes per worker pool), forwarded directly to `Batch()`.
- `DragonExecutionBackendV3.fence()`: new method that delegates to `batch.fence()`, allowing callers to wait for all in-flight tasks submitted by this client to complete.
- `DragonExecutionBackendV3.create_ddict()`: new helper that creates a Dragon `DDict` instance directly from the backend.
- `DragonExecutionBackendV3._deliver_batch()`: replaces `_deliver_result` / `_deliver_failure`. All tasks that complete within a single monitor sweep are collected into a list and delivered to the asyncio event loop in **one** `call_soon_threadsafe` call instead of one per task — reducing cross-thread wakeups from O(tasks) to O(sweeps).
- `DragonExecutionBackendV3` result monitoring reads directly from `Batch.results_ddict` (the same distributed dict Dragon workers write to) instead of going through the `Task` object. The membership check and value read are now a single `try/except KeyError` operation, eliminating the redundant `__contains__` network round-trip (was two DDict RTTs per ready task, now one).
- `DragonExecutionBackendV3`: monitor thread now starts lazily on first `submit_tasks()` call instead of at `_async_init` time, eliminating the idle-spin phase while tasks are being built and registered.
- `DragonExecutionBackendV3._cancelled_tasks` converted from `list` to `set`: O(1) membership checks and automatic deduplication. Cancelled UIDs are now removed from the set once the monitor loop processes the task, preventing unbounded growth.
- `DragonExecutionBackendV3._task_registry` entries are now removed atomically (via `dict.pop`) on result or failure delivery, eliminating unbounded registry growth for long-running sessions.

### Changed

- `ResourceUpdate.cpu_percent` and `ResourceUpdate.memory_percent`: type changed from `float` (default `0.0`) to `float | None` (default `None`). These fields are `None` on `resource_scope="per_gpu"` events and non-null floats on `resource_scope="per_node"` events. Consumers filtering node-level events should use `event.resource_scope == "per_node"` instead of `event.gpu_id is None`.

### Fixed

- `ConcurrentTelemetryAdapter`: replaced nvidia-smi subprocess (one blocking call per poll, no per-device breakdown) with pynvml initialized once at thread start. Per-device GPU utilization is now collected with device index matching Dragon's pattern.
- `ConcurrentTelemetryAdapter`: pynvml driver failure (e.g., driver not loaded, permission denied) now logs a one-time `WARNING` instead of silently disabling GPU metrics with no indication.
- `ConcurrentExecutionBackend`: regular (synchronous) functions are now executed correctly in both `ThreadPoolExecutor` and `ProcessPoolExecutor`. Previously, all function tasks were dispatched via `asyncio.run(func(...))`, which raised `ValueError` for non-coroutine callables. The executor now detects `asyncio.iscoroutinefunction` and calls sync functions directly.
- `Session` / `TaskStateManager`: task futures now propagate exceptions on failure. Previously all futures were resolved with `set_result(task)` regardless of outcome. Failures now resolve as:
    - Function task raises → original exception propagated via `fut.set_exception(exc)`.
    - Executable task returns non-zero exit code → `fut.set_exception(TaskExecutionError(uid, stderr, exit_code))`.
    - Successful tasks → `fut.set_result(task)` (unchanged).
- `Session.wait_tasks`: replaced bare `except Exception` (which silently swallowed all errors) with `asyncio.gather(*futures, return_exceptions=True)`. Task failures no longer propagate through `wait_tasks`; callers inspect `task.state` / `task.exception` / `task.stderr` directly.
- API documentation: new **Wait Modes** reference in `docs/api/index.md` with a comparison table of `wait_tasks`, `asyncio.gather(*futures)`, and `await future / await task`, including exception types and when to use each.
- API documentation: new **Callable Task API** section documenting sync and async function support, executor behaviour, and result access fields.
- Getting-started guide: new **Wait Modes** and **Sync and Async Callable Tasks** sections added to `docs/getting-started/advanced-usage.md` with runnable code examples.
- `ConcurrentExecutionBackend`: executable tasks now honour per-task working directory via `task.cwd` (task-level) or `task_backend_specific_kwargs={"cwd": "..."}` (overrides task-level); passed as `cwd=` to `asyncio.create_subprocess_exec` / `asyncio.create_subprocess_shell`.
- `DaskExecutionBackend`: executable tasks now honour `cwd` from `task_backend_specific_kwargs` (overrides task-level `task.cwd`); forwarded to `_run_executable` which passes it as `cwd=` to `subprocess.run`.
- `DragonExecutionBackendV3`: documented that per-task working directory must be set via `task_backend_specific_kwargs={"process_template": {"cwd": "..."}}` (or `"process_templates"` for MPI jobs); this is the only supported mechanism in V3.
- `ConcurrentExecutionBackend`: executable tasks now honour `env` from `task_backend_specific_kwargs={"env": {...}}`; passed as `env=` to `asyncio.create_subprocess_exec` / `asyncio.create_subprocess_shell`. `None` (default) inherits the parent process environment.
- Unit tests for `cwd` and `env` behaviour across `ConcurrentExecutionBackend`, `DaskExecutionBackend`, and `DragonExecutionBackendV3`.
- `DaskExecutionBackend` now supports all three `ComputeTask` types: sync functions, async functions, and executable tasks (via subprocess inside a Dask worker).
- Cluster-agnostic design: pass `cluster=` or `client=` to target any Dask-compatible cluster (SLURM, Kubernetes, LocalCUDACluster, etc.) without changing task code.
- Resource scheduling via `task_backend_specific_kwargs={"resources": {"GPU": 1}}` routes tasks to workers advertising matching Dask resources.
- `shell=True` for executable tasks via `task_backend_specific_kwargs={"shell": True}`.
- `DaskExecutionBackend._check_resources_satisfiable()`: pre-submit check that immediately fails tasks with unsatisfiable resource constraints instead of hanging indefinitely. Function tasks set `task.exception`; executable tasks set `task.stderr` and `task.exit_code = 1`.
- Integration tests for Dask backend: end-to-end sync/async/executable task execution, cluster injection (cluster and client), and resource constraint failure behavior.

### Performance

- `DragonExecutionBackendV3._monitor_loop`: eliminated redundant `Batch.results_ddict.__contains__` check — each ready task previously required two distributed DDict network round-trips (membership test + value read); now a single `try/except KeyError` read is used, saving ~570µs per task on HPC interconnects (~5.7s for 10K tasks).
- `DragonExecutionBackendV3._monitor_loop`: monitor thread now starts lazily at first `submit_tasks()` call instead of at backend initialisation, eliminating ~1.2s of idle spinning while tasks are being built.
- `DragonExecutionBackendV3._deliver_batch`: cross-thread wakeups reduced from O(tasks) to O(sweeps) — all completions found in a single sweep are batched into one `call_soon_threadsafe` call (~0.78s saved for 10K tasks).
- `DragonExecutionBackendV3`: removed per-task `logger.debug` calls from the monitor hot path, eliminating 10K f-string allocations per run (29ms at 10K tasks, scales linearly).
- `TaskStateManager`: removed `_task_states` shadow dict — task state is now read directly from `task["state"]` (single source of truth), eliminating one dict write per task completion.
- `TaskStateManager._update_task_impl`: `_task_futures` entries are now removed via `dict.pop` on resolution, preventing unbounded memory growth at scale.
- `Session`: removed history recording (`task["history"]` timestamps) — two `time.time()` syscalls and two dict writes per task eliminated.
- `Session.get_statistics`: method removed entirely; it depended on history timestamps and iterated all tasks on every call.

Measured on 2 nodes / 128 workers (HPC), 10K function tasks:

| | Run 1 | Run 2 | Run 3 | Run 4 |
|---|---|---|---|---|
| Dragon batch only | 9.82s | 10.92s | 9.99s | 10.08s |
| RHAPSODY + Dragon batch | 10.50s | 12.17s | 9.92s | 11.18s |

RHAPSODY overhead reduced from ~7.8s (before) to ≤1.3s (after) — within normal run-to-run variance of the Dragon batch itself.

### Fixed

- `ConcurrentExecutionBackend._run_in_thread`: calling a regular (sync) function no longer raises `ValueError: a coroutine was expected`.
- `ConcurrentExecutionBackend._run_in_process`: same fix — sync functions are called directly after cloudpickle deserialization.
- `TaskStateManager._update_task_impl`: futures for failed tasks are now resolved with `set_exception` instead of `set_result`, so `await future` and `await asyncio.gather(*futures)` correctly raise on task failure.
- `TaskStateManager.get_wait_future`: same fix applied to the race-condition path (task already completed before `get_wait_future` was called).
- `Session.wait_tasks`: removed `except Exception: logger.error(...)` which was silently eating all non-timeout exceptions including programming errors.

### Changed

- `ComputeTask`: renamed `working_directory` parameter and dict key to `cwd` to distinguish task-level working directory from backend-level working directory (used by Dragon V1/V2 via `resources["working_dir"]`). Update call sites: `ComputeTask(cwd="/path")` and `task["cwd"]`.
- `DragonExecutionBackendV3`: removed the silently-ignored `working_directory` parameter from `__init__` and `create()` — it was never stored or used (unlike V1/V2 which honour `resources["working_dir"]`). Use `task_backend_specific_kwargs={"process_template": {"cwd": "..."}}` instead.
- `DaskExecutionBackend`: resource constraints are now specified exclusively via `task_backend_specific_kwargs={"resources": {...}}` (previously via `gpu=` / `cpu_threads=` on `ComputeTask`).
- `DaskExecutionBackend._build_dask_resources()`: reads from `task_backend_specific_kwargs["resources"]` instead of task-level `gpu` / `cpu_threads` fields.
- `DaskExecutionBackend._submit_executable()`: `shell=` now reads from `task_backend_specific_kwargs` for consistency.
- Optimized Dragon backend tests by using module-scoped fixtures, reusing a single backend instance per Dragon version (V1, V2, V3) across all tests instead of creating/destroying one per test.

### Breaking Changes

- **`DragonExecutionBackendV3`**: removed `num_workers`, `disable_background_batching`, and `disable_batch_submission` constructor parameters. These were incompatible with the new streaming pipeline — the Dragon batch always runs in streaming mode and worker counts are controlled via `num_nodes` / `pool_nodes`. Migration:
    - `DragonExecutionBackendV3(num_workers=16)` → `DragonExecutionBackendV3(num_nodes=4, pool_nodes=2)` (or simply omit both to let Dragon decide)
    - `DragonExecutionBackendV3(disable_batch_submission=True)` → remove (streaming is now always on)
    - `DragonExecutionBackendV3(disable_background_batching=True)` → remove
- **`ComputeTask` and `AITask`**: removed `ranks`, `memory`, `gpu`, `cpu_threads`, and `environment` parameters. These fields were never consumed by any execution backend — they were silently ignored, creating a misleading API. Resource requirements are now backend-specific and must be passed via `task_backend_specific_kwargs`. Migration:
  - `ComputeTask(executable=..., gpu=2)` → `ComputeTask(executable=..., task_backend_specific_kwargs={"resources": {"GPU": 2}})` (Dask) or `task_backend_specific_kwargs={"process_template": {"gpu": 2}}` (Dragon V3)
  - `ComputeTask(executable=..., environment={"K": "V"})` → `ComputeTask(executable=..., task_backend_specific_kwargs={"env": {"K": "V"}})` (Concurrent/Dask)
- **`ComputeTask`**: removed `cwd` and `shell` as named parameters. All execution context is now exclusively specified via `task_backend_specific_kwargs` for consistency. Migration:
  - `ComputeTask(executable=..., cwd="/path")` → `ComputeTask(executable=..., task_backend_specific_kwargs={"cwd": "/path"})`
  - `ComputeTask(executable=..., shell=True)` → `ComputeTask(executable=..., task_backend_specific_kwargs={"shell": True})`

### Fixed

- `_run_executable`: replaced `stdout=subprocess.PIPE, stderr=subprocess.PIPE` with `capture_output=True` (ruff UP022).

## [0.1.2] - 2026-02-16

### Fixed

- Fixed project URLs in `pyproject.toml` to point to the correct GitHub repository.
- Removed Python 3.8 classifier (package requires Python >= 3.9).

## [0.1.1] - 2026-02-16

### Fixed

- Fixed `ImportError` when installing `rhapsody-py` without optional backends (Dragon, Dask, RADICAL-Pilot). Optional backend imports in `backends/__init__.py` are now wrapped in `try/except`.

## [0.1.0] - 2025-02-16

### Added

- Initial PyPI release as `rhapsody-py` (import name: `rhapsody`).
- Execution backends: Concurrent (built-in), Dask, RADICAL-Pilot, Dragon (V1, V2, V3).
- Inference backend: Dragon-VLLM for LLM serving on HPC.
- Task API: `ComputeTask` for executables/functions, `AITask` for LLM inference.
- Session API for task submission, monitoring, and lifecycle management.
- Backend discovery and registry system.
- Removed ThreadPoolExecutor wait approach (`_wait_executor`), streamlining concurrency management.
- Added `disable_batch_submission` parameter to `DragonExecutionBackendV3` for configurable task submission strategy.
- Introduced polling-based batch monitoring with `_monitor_loop` and `_process_batch_results`.
