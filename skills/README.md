# RHAPSODY Agent Skills

These are [Agent Skills](https://agentskills.io) that teach AI coding agents how to use RHAPSODY. An agent such as Claude Code, Codex, Cursor or Gemini CLI loads a skill when a request matches the skill's description, follows its steps, and uses the bundled scripts and templates.

The skills guide the agent and point it to RHAPSODY's own documentation, examples and source code, which stay the source of truth. Nothing in them is tied to a particular site or machine. Values such as node counts, paths or scheduler settings come from the target environment.

## Skills

| Skill | Use it for | Status |
|---|---|---|
| [`rhapsody-execution`](rhapsody-execution/SKILL.md) | Choose and configure a backend (Concurrent, Dask, Dragon, Orbit), define and submit workloads of `ComputeTask`s, set per-task resources and CPU/GPU affinity, monitor and collect results, handle failures and retries | Released (RHAPSODY 0.7.0) |
| [`rhapsody-telemetry`](rhapsody-telemetry/SKILL.md) | Turn on, watch, read, plot and export telemetry (OpenTelemetry, JSONL); add custom events; diagnose slow or failing runs (concurrency, waits, failures by error type, idle GPUs, memory) | Experimental (see Validation; one stated limit: task start times) |
| `rhapsody-performance` | Throughput and overhead experiments, strong/weak scaling, comparing configurations | Planned |
| `rhapsody-ai-hpc` | `AITask` and inference backends, coupling simulation with inference | Planned |

**RHAPSODY vs AsyncFlow:** RHAPSODY is a workload manager; it runs sets of independent tasks. Workflows (tasks that depend on other tasks, pipelines, DAGs) belong to AsyncFlow, which runs on the same backends and will ship its own skills.

```
rhapsody-execution/
├── SKILL.md                      # instructions the agent loads
├── references/backends.md        # per-backend constructor and per-task options
├── references/troubleshooting.md # symptom → cause → fix
├── references/multi-node.md      # machine-agnostic multi-node Dragon setup and launch
├── scripts/rhapsody_env.py       # environment report + live API signatures
└── assets/workload_template.py   # runnable heterogeneous workload (executables, functions, Dragon job)

rhapsody-telemetry/
├── SKILL.md                      # enable, watch, read, export, diagnose, custom events
└── references/diagnosis.md       # symptom → signal → action, with stdlib snippets over the JSONL file
```

## Install

Each skill is a self-contained folder; install it by putting that folder in a directory your agent scans for skills. Copy the folder, or symlink it to stay in sync with this checkout.

```bash
# Claude Code: personal skills (or <project>/.claude/skills/ for one project)
mkdir -p ~/.claude/skills
ln -s "$(pwd)/skills/rhapsody-execution" ~/.claude/skills/rhapsody-execution

# Other clients: use the skills directory your client documents, e.g.
ln -s "$(pwd)/skills/rhapsody-execution" ~/.agents/skills/rhapsody-execution
```

Skills cite RHAPSODY files as `$RHAPSODY_REPO/<path>`, the root of a RHAPSODY checkout. The agent finds the files in one of three ways:

- **Inside the repository** (or through a symlink back to it): `$RHAPSODY_REPO` is two directories above the skill.
- **From a copy elsewhere:** set `export RHAPSODY_REPO=/path/to/rhapsody`.
- **With no checkout:** the agent reads the same paths on GitHub at the tag that matches the installed version.

Install RHAPSODY itself in the environment where tasks will run:

```bash
pip install rhapsody-py                 # plus extras as needed: [dask], [dragon], [telemetry], ...
```

## Use

Ask in plain language. The agent selects the skill from its description:

- "Run my ensemble of 64 simulations with RHAPSODY on this machine and collect the results."
- "Port this script to run with RHAPSODY's Dask backend on 8 workers."
- "Run these 200 independent parameter cases on 8 workers and report which ones failed."
- "Pin each of my simulation processes to its own core on the Dragon allocation."
- "My RHAPSODY tasks fail with exit code 127. Find out why."
- "Turn on telemetry for my RHAPSODY run and alert me when a task fails."
- "My run on 4 nodes took twice as long as expected. Use its telemetry file to find out why."
- "Are my GPUs actually busy during this RHAPSODY run?"

In Claude Code you can also invoke a skill directly, for example `/rhapsody-execution` or `/rhapsody-telemetry`.

## Versioning and maintenance

**Versioning**
- Each skill records the RHAPSODY version it was validated against: `metadata.rhapsody-version` in `SKILL.md`.
- Skills tell agents to prefer the installed code over prose, and to check signatures with `scripts/rhapsody_env.py --api`.

**Checks after changing RHAPSODY or a skill**

```bash
python skills/tools/check_skills.py          # Agent Skills spec + links + $RHAPSODY_REPO paths exist
pre-commit run --files $(find skills -type f)
```

**What `check_skills.py` covers**
- **Agent Skills spec:** frontmatter keys, the `name` and `description` rules, size limits.
- **Links:** every link stays inside the skill.
- **Repo paths:** every `$RHAPSODY_REPO/...` path still exists. When docs or examples move, the check fails and names the file to update.

## Validation (RHAPSODY 0.7.0)

**Environment:** Linux, single node. Python 3.12.3 with `rhapsody-py` 0.7.0 installed editable from this checkout, plus `[dask,telemetry,dev,dragon]` (dragonhpc 0.15.0). There were no GPUs.

**Executed and passing**

- **Workload template** (`assets/workload_template.py`):
  - Concurrent with threads;
  - Concurrent with processes, plus `--telemetry` (wrote a JSONL file) and `--out`;
  - Concurrent with `--gpus-per-task 1 --gpu-ids 0,1`: executables received `CUDA_VISIBLE_DEVICES` 0/1 round-robin;
  - Dask LocalCluster with `--fail-task 2`: the failure was retried as a new task, reported, and the run exited with code 2 as designed;
  - Dragon single-node runtime: executables, functions and a 4-rank job;
  - Dragon with `--pin-cpus`: every pinned process reported exactly its assigned core, including both rank groups of the job;
  - Dragon with `--fail-task` (failure, retry, report);
  - Dragon with `--gpus-per-task 1` on a GPU-less node: refused cleanly, without inventing GPU ids.
  After every Dragon run, no processes or shared-memory segments were left behind.
- **Every Python snippet** in `SKILL.md` and `references/` was run verbatim through a harness on Concurrent and Dask. All 24 checks passed:
  - wait modes and exception types;
  - the retry helper;
  - `capture_stdio` paths;
  - cancellation;
  - Dask `client=` ownership, unsatisfiable resources, and `cwd`/`env`;
  - multi-backend routing;
  - the troubleshooting rows: not awaited, no backend, unknown backend, validation errors, timeout message, missing executable, and the missing `__main__` guard with process-based workers.
- **Dragon affinity snippet** (`SKILL.md`, "CPU and GPU affinity") was run under the Dragon runtime. The process-template policy pinned the process to cores `[0, 1]`; the per-group policies pinned the job's rank groups to `[0, 1]` and `[2, 3]`.
- **Dragon snippet and task-mode table** were run under the Dragon runtime. All 4 passed:
  - a native function returns the Python value;
  - a function with `process_template` returns its exit code;
  - per-task `cwd`;
  - a 2-rank `process_templates` job with `pmi="none"`.
- **`scripts/rhapsody_env.py`** in text, `--api` and `--json` modes, on Python 3.12 and 3.9.
- **`tools/check_skills.py`** passes. A negative test confirmed it catches a bad name, a broken link and missing `$RHAPSODY_REPO` paths.
- **Repository pre-commit hooks** pass on `skills/`: ruff, ruff-format, docformatter, typos, detect-secrets.

**Executed later on RHAPSODY `main` at `a8117d1`** (reporting 0.7.0; a non-Cray Slurm cluster, dragonhpc 0.15.0, Python 3.12.15, batch jobs)
- **Two nodes, `assets/workload_template.py --backend dragon --pin-cpus`:**
  - Executables, functions and the 4-rank job ran on both nodes, alternating between them.
  - Every pinned function process and both rank groups reported exactly their assigned core (`[placement ok]`).
  - The same run with `--telemetry` also passed.
  - The launch followed the machine's guide in `docs/hpc-machines/` (step 2 of "Launching on a specific machine"), with the TCP transport.
- **One node with 2 NVIDIA GPUs, `--backend dragon --gpus-per-task 1`:**
  - Executables received GPU 0 and 1 round-robin, and every function and the job was bound to its GPU (`[placement ok]`).
  - The job could use 16 cores of the node, so Dragon sized its pool to 16 workers and logged the partial-node warning.
- **Clean exits:** after every run, no Dragon processes or shared-memory segments were left.

**Static only** (checked against code and installed signatures, not run)
- **The generic multi-node steps** (`references/multi-node.md`). They are distilled from the machine guides in `docs/hpc-machines/` and from field notes on a non-Cray Slurm cluster. Every `dragon`, `dragon-network-config` and `dragon-config` flag was checked against the dragonhpc 0.15.0 `--help`, and the interface-check command was run locally. The two-node run above followed a machine guide instead.
- MPI jobs with `pmi="pmix"`/`"cray"`.
- Dask GPU scheduling (`resources={"GPU": n}`), and the "CPU and GPU affinity" snippet of `SKILL.md` on a GPU node (the template's GPU placement above uses the same `Policy(gpu_affinity=...)`).
- Dask on a batch-scheduler cluster.
- Orbit, which was not installed.

## Validation: `rhapsody-telemetry` (RHAPSODY `main` at `a8117d1`, reporting 0.7.0)

**Environment:** a Slurm cluster without Cray PE, Linux. Python 3.12.15 with `rhapsody-py` installed editable from this checkout, plus `[dask,telemetry,dev,dragon]` (dragonhpc 0.15.0, opentelemetry-sdk 1.45.2), `opentelemetry-exporter-otlp-proto-http` 1.45.2, matplotlib and numpy. Three batch jobs: one CPU node; two CPU nodes; one GPU node with 2 NVIDIA GPUs. The re-run below used two more: one CPU node and one GPU node with 2 NVIDIA GPUs. The harness extracts every Python block from `SKILL.md` and `references/diagnosis.md` and runs it unchanged inside a workload that includes a failing executable and a failing function. It is not part of the skill.

**Executed and passing**

- **Snippets** (166 checks, 161 passed, on Concurrent, Dask, `dragon` and `dragon_native`; the 5 failures are explained under "Known limit and short runs"):
  - **Step 2 program:** run as its own script on all four backends; only the backend lines were swapped.
  - **Step 3 subscriber:** progress, failure alerts for both failing tasks, a raising subscriber that does not stop the session, an async subscriber.
  - **Step 4 reads:** `summary()`, `task_spans()` and the `task_duration_seconds` metric; a span covering the whole task life; `TelemetryReader.read_traces(task_id=...)`; the JSONL name and its `event`/`metric`/`span` sections.
  - **Plot scripts:** both wrote their PNG.
  - **Step 5 export:** OTLP HTTP export of spans and metrics to a local receiver; `export_as_otlp()`.
  - **Step 7:** a custom event in the file; an event emitted after close is dropped.
  - **Rules and troubleshooting:** `get_telemetry()` after close; no `checkpoint_path`, no file; `drain_on_stop=False` logs a warning and drops queued events; both `define_event` errors; the step 1 command; the logging block.
  - **Diagnosis blocks:** run as one script on every run's file, and on the files of the two runs below.
- **Two nodes:** both Dragon backends reported per-node resource events from both nodes, and tasks ran on both.
- **GPU node:** per-GPU events for both GPUs on Concurrent (nvidia-ml-py) and `dragon`, with utilization up to 100 % under a CUDA stress task. The "idle GPUs" snippet read them correctly: busy under stress, 0 % for tasks that do not use the GPU. `examples/telemetry/00-telemetry.py` ran.
- **Composition with `rhapsody-execution`:** its template, run with `--telemetry` on two nodes and on the GPU node, gave files that the diagnosis blocks read.
- **Clean exits:** no Dragon processes or shared-memory segments were left after any Dragon run.
- **Checks:** `skills/tools/check_skills.py` passes. The repository pre-commit hooks pass on `skills/`.

**Static only** (checked against the code and docs, not run)
- **Experimental parts:** inference telemetry (`DragonVllmInferenceBackend`) and backend emitters and instrumentations.
- **Exporters:** the Prometheus reader and the gRPC exporter. The OTLP HTTP export went to a local test receiver, not to Jaeger or another real collector.
- **Not exercised:** `span_scope()` and `resource=`/`OTEL_SERVICE_NAME`; Concurrent with a process pool; Dask on a multi-node cluster; GPUs from vendors other than NVIDIA.
- **Never triggered:** the memory-pressure reading and the growing execution-time reading in `references/diagnosis.md` were computed, but no run produced those conditions.

**Re-run after the B-05 changes and the B-12 and B-18 fixes** (2026-11-29, the skill files of this commit)
- **Snippets:** the host section on Concurrent and Dask, on `a8117d1` code, with the changed diagnosis blocks: 64 checks, 64 passed. Both diagnosis blocks print the start-time warning. The "running at once" peak was 116 with 2 workers, recorded as the stated limit.
- **Checkpoint file** (B-12, merged in #176): during a 10 s run with default settings, the file grew 10 times, at most 1.01 s apart. On `a8117d1` it grew once, at 0.03 s, then not again for the rest of the run. `tests/performance/session_floor.py` with a file, medians of 3: 67.7 → 66.0 µs per task, 103.5 → 103.3 µs per chained step.
- **GPU node** (B-18, merged in #177), 2 GPUs, one loaded: `summary()["resources"]` had the node's CPU and memory and the busiest GPU (100 %), and so did `node_gpu_utilization`. On `a8117d1`, CPU and memory were `None`, and both showed the idle GPU's 0 %.
- **Checks:** `skills/tools/check_skills.py` and the pre-commit hooks pass.

**Known limit and short runs** (details in the maintainers' bug log)
- **B-05, not fixed:** `TaskStarted` marks when the backend accepted a task, not when a worker started it. The skill states this in Limits, and its wait and concurrency readings print a warning. 3 of the 5 failed checks above were this limit: a "running at once" peak above the worker count.
- **Short runs:** the other 2 failed checks came from one `dragon_native` run of 2.9 s on two nodes, which ended before the first resource sample (stated in the skill's Limits).
