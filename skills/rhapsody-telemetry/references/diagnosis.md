# Diagnosing a RHAPSODY run from its telemetry

Each section below starts from a symptom: the signal to look at, a snippet that computes it from
the JSONL file, how to read the result, and what to do.

**How to run the snippets.** Put the first block (load) and any later blocks, in order, into one
file, then run it on the run's file. The one-line `task_spans()` variants in the text are for use
inside the program instead, on the kept telemetry manager.

```bash
python diagnose.py <session uid>.<start time>.telemetry.jsonl
```

The snippets use only the standard library. They read the `event` lines of the file, whose
fields are listed in `$RHAPSODY_REPO/docs/telemetry/reference.md`. Times are each event's own
`event_time` (seconds since the epoch).

## Load the file (always first)

```python
import json
import sys
from collections import Counter, defaultdict

EVENTS = []
with open(sys.argv[1]) as f:
    for line in f:
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue  # a file read during the run can end in a partial line
        if rec.get("section") == "event":
            EVENTS.append(rec)

END = ("TaskCompleted", "TaskFailed", "TaskCanceled")


def of_type(*types):
    return [e for e in EVENTS if e["event_type"] in types]


times = defaultdict(dict)  # task id -> {event type: event_time}
for e in EVENTS:
    if e.get("task_id") and e["event_type"].startswith("Task"):
        times[e["task_id"]][e["event_type"]] = e["event_time"]


def ended_at(t):
    return next((t[k] for k in END if k in t), None)


run_start = min(e["event_time"] for e in EVENTS)
run_end = max(e["event_time"] for e in EVENTS)
print(f"run: {run_end - run_start:.1f} s, {len(times)} tasks, {len(EVENTS)} events")
```

## Too few tasks running at once

**Signal:** how many tasks were between `TaskStarted` and their end at each moment, compared
with the number of workers (or cores, or GPUs) the backend had.

```python
steps = []
for t in times.values():
    if "TaskStarted" in t and ended_at(t) is not None:
        steps += [(t["TaskStarted"], 1), (ended_at(t), -1)]
steps.sort()  # at equal times an end (-1) sorts before a start (+1)

running = peak = 0
area, last = 0.0, steps[0][0] if steps else run_start
for when, step in steps:
    area += running * (when - last)
    running, last = running + step, when
    peak = max(peak, running)
busy_span = (steps[-1][0] - steps[0][0]) if steps else 0.0
mean = area / busy_span if busy_span else 0.0
work = sum(ended_at(t) - t["TaskStarted"] for t in times.values() if "TaskStarted" in t and ended_at(t))
print(f"running at once: peak {peak}, mean {mean:.1f} over {busy_span:.1f} s")
print(f"execution time summed over tasks: {work:.1f} s")
```

**Reading it:**
- **Peak below the worker count:** the backend never got enough tasks at once. Tasks were
  submitted in small groups, awaited one by one, or there were fewer tasks than workers.
- **Peak above the worker count:** on the Concurrent backend this is normal for executables.
  Only function tasks use the executor's workers; executables start at once as subprocesses.
- **Mean well below the peak:** concurrency rose and fell, usually because of a long tail of a
  few slow tasks or gaps between submissions.
- **Summed execution time divided by the worker count, far below the run length:** the run
  spent its time waiting or in overhead, not in tasks.

**Action:** submit the whole workload in one `submit_tasks()` call. Size the backend to the
allocation. Split long tail tasks or start them first.

## Tasks wait a long time before they run

**Signal:** per task, `TaskSubmitted` → `TaskQueued` (routing inside the session) and
`TaskQueued` → `TaskStarted` (waiting inside the backend for a free worker).

```python
def spread(values):
    values = sorted(values)
    if not values:
        return "no data"
    median, p95 = (values[min(len(values) - 1, int(q * len(values)))] for q in (0.5, 0.95))
    return f"median {median:.3f} s, p95 {p95:.3f} s, max {values[-1]:.3f} s"


def gap(a, b):
    return [t[b] - t[a] for t in times.values() if a in t and b in t]


execution = [ended_at(t) - t["TaskStarted"] for t in times.values() if "TaskStarted" in t and ended_at(t)]
print("routing  (submitted -> queued): ", spread(gap("TaskSubmitted", "TaskQueued")))
print("waiting  (queued -> started):   ", spread(gap("TaskQueued", "TaskStarted")))
print("executing (started -> end):     ", spread(execution))

by_queue_time = sorted((t["TaskQueued"], t["TaskStarted"] - t["TaskQueued"]) for t in times.values() if "TaskQueued" in t and "TaskStarted" in t)
quarter = len(by_queue_time) // 4
if quarter:
    print("waiting, first quarter of tasks:", spread([w for _, w in by_queue_time[:quarter]]))
    print("waiting, last quarter of tasks: ", spread([w for _, w in by_queue_time[-quarter:]]))
```

**Reading it:**
- **Waiting grows from the first quarter to the last:** the backend is saturated, which is
  expected when there are more tasks than workers. Waiting is a problem only when workers are
  idle meanwhile; check "Too few tasks running at once" and the CPU and GPU sections.
- **Waiting is long while concurrency is low:** the backend holds tasks back. Check per-task
  resource requests that only a few workers can satisfy.
- **Routing is large next to execution:** the tasks are very short, so RHAPSODY's per-task
  overhead dominates.

**Action:** add workers or nodes; make tasks coarser, so each one does more work; relax resource
requests that only a few workers can meet.

## Tasks fail

**Signal:** `TaskFailed` grouped by `error_type`. `TaskCanceled` is counted apart: cancellation
is intentional.

```python
failed = of_type("TaskFailed")
for error_type, n in Counter(e["error_type"] for e in failed).most_common():
    ids = [e["task_id"] for e in failed if e["error_type"] == error_type]
    print(f"{n} x {error_type}, e.g. {ids[:5]}")
print(f"{len(of_type('TaskCanceled'))} canceled, {len(failed)} failed, {len(of_type('TaskCompleted'))} completed")
```

In the program itself, the same grouping comes from the task spans:
`Counter(s.get("error_type") for s in telemetry.task_spans() if s["status"] == "failed")`.

**Reading it:**
- **The error type is the class name only.** The message is on the task object:
  `task.exception`, `task.stderr` and `task.exit_code` for the uids listed.
- **`unknown`** means the backend recorded no exception. On most backends this is an executable
  that exited non-zero: read its `exit_code` and `stderr`.
- **One dominant type** usually means one cause: a missing file or executable, a bad argument,
  out of memory.

**Action:** inspect a few failed tasks, fix the cause, and retry as new task objects (see the
`rhapsody-execution` skill for retries and the common errors).

## GPUs sitting idle

**Signal:** `per_gpu` `gpu_percent` for each node and GPU while tasks were running.

```python
first_start = min((t["TaskStarted"] for t in times.values() if "TaskStarted" in t), default=run_start)
last_end = max((ended_at(t) for t in times.values() if ended_at(t)), default=run_end)
gpus = defaultdict(list)
for e in of_type("ResourceUpdate"):
    if e["resource_scope"] == "per_gpu" and e["gpu_percent"] is not None and first_start <= e["event_time"] <= last_end:
        gpus[(e["node_id"], e["gpu_id"])].append(e["gpu_percent"])
for (node, gpu_id), values in sorted(gpus.items()):
    print(f"{node} GPU {gpu_id}: mean {sum(values) / len(values):.0f}%, max {max(values):.0f}%, {len(values)} samples")
if not gpus:
    print("no per-GPU data: the backend reports none, or no GPU was found (see Limits in SKILL.md)")
```

**Reading it:**
- **GPUs near 0 % while tasks run:** the tasks are not using them. Either they are not bound to
  a GPU, they run on the CPU, or they spend their time on I/O or setup.
- **Only some GPUs busy:** the tasks all land on the same devices.
- **Short bursts:** the tasks are too small to keep a GPU busy.

**Action:** check GPU placement (per-task GPU binding, `CUDA_VISIBLE_DEVICES`) with the
`rhapsody-execution` skill. Batch more work into each GPU task.

## Nodes busy, idle or out of memory

**Signal:** `per_node` `cpu_percent` and `memory_percent` for each node while tasks were running.
Run this after the GPU block, which sets the time window.

```python
cpu, mem = defaultdict(list), defaultdict(list)
for e in of_type("ResourceUpdate"):
    if e["resource_scope"] != "per_node" or not first_start <= e["event_time"] <= last_end:
        continue
    if e["cpu_percent"] is not None:
        cpu[e["node_id"]].append(e["cpu_percent"])
    if e["memory_percent"] is not None:
        mem[e["node_id"]].append(e["memory_percent"])
for node in sorted(set(cpu) | set(mem)):
    c, m = cpu.get(node, []), mem.get(node, [])
    cpu_text = f"CPU mean {sum(c) / len(c):.0f}%" if c else "no CPU data"
    mem_text = f"memory peak {max(m):.0f}%, last {m[-1]:.0f}%" if m else "no memory data"
    print(f"{node}: {cpu_text}, {mem_text}")
if not cpu and not mem:
    print("no per-node data while tasks ran: the run was shorter than the first samples, or the backend reports none")
```

**Reading it:**
- **Memory peak near 100 %:** tasks may be swapping or killed; check the exit codes and stderr of
  the failed tasks.
- **Memory rising steadily to the end:** something accumulates, in the tasks or in the client.
- **CPU low on a node while tasks run:** the tasks wait on I/O or on the network, or that node
  got few tasks.
- **CPU near 100 % with low throughput:** the node is oversubscribed.

Data differs by backend (see Limits in `SKILL.md`). Concurrent reports the whole host. Dask
reports each worker under its host's name, so several workers on one host are pooled here, and
their memory is measured against each worker's own limit.

**Action:** run fewer tasks per node at once, request more memory per task, or spread the work
over more nodes.

## Durations of 0, or tasks that never end

**Signal:** `incomplete_lifecycle` on end events, and tasks with no end event at all.

```python
incomplete = [e["task_id"] for e in of_type(*END) if (e.get("attributes") or {}).get("incomplete_lifecycle")]
never_ended = [tid for tid, t in times.items() if ended_at(t) is None]
print(f"{len(incomplete)} tasks ended without a recorded start, e.g. {incomplete[:5]}")
print(f"{len(never_ended)} tasks have no end event, e.g. {never_ended[:5]}")
```

In the program: `[s["task_id"] for s in telemetry.task_spans() if s.get("incomplete_lifecycle")]`.

**Reading it:**
- **Ended without a recorded start:** the backend did not report `RUNNING` for those tasks, they
  were cancelled before they started, or they were submitted before `start_telemetry()`. Their duration is 0 and `summary()` leaves them out.
- **No end event:** the session closed while they ran, the file was read during the run, or
  events were dropped at close with `drain_on_stop=False` (a warning is logged).

**Action:** for a custom backend, report `RUNNING` before the final state. Otherwise wait for the
tasks before closing the session, or keep `drain_on_stop=True`.
