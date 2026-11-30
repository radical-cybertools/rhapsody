# Resource Specification Guide

RHAPSODY uses a **per-backend** model for resource requirements.
Resource requirements are expressed through `task_backend_specific_kwargs`, which is forwarded directly to the backend that executes the task during the creation and submission of the task.

This design keeps the task API thin and makes resource semantics explicit per backend.

---

## Quick Reference

| Backend | Resource key | cwd | env | shell |
|---------|-------------|-----|-----|-------|
| `ConcurrentExecutionBackend` | not supported | `task_backend_specific_kwargs={"cwd": "..."}` | `task_backend_specific_kwargs={"env": {...}}` | `task_backend_specific_kwargs={"shell": True}` |
| `DaskExecutionBackend` | `task_backend_specific_kwargs={"resources": {"GPU": 1}}` | `task_backend_specific_kwargs={"cwd": "..."}` | `task_backend_specific_kwargs={"env": {...}}` | `task_backend_specific_kwargs={"shell": True}` |
| `DragonExecutionBackend` | `task_backend_specific_kwargs={"process_template": {"policy": ...}}` | `task_backend_specific_kwargs={"process_template": {"cwd": "..."}}` | `task_backend_specific_kwargs={"process_template": {"env": {...}}}` | not applicable |

---

## Concurrent Backend

`ConcurrentExecutionBackend` runs tasks in a local `ThreadPoolExecutor` or `ProcessPoolExecutor`.
There is no slot or resource scheduler — all processes share the same host.

**Supported `task_backend_specific_kwargs`:**

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `cwd` | `str` | `None` (inherits process cwd) | Working directory for the subprocess |
| `env` | `dict` | `None` (inherits parent environment) | Environment variables |
| `shell` | `bool` | `False` | Execute via shell (`create_subprocess_shell`) |

```python
from rhapsody.api import ComputeTask

# Working directory
task = ComputeTask(
    executable="/bin/pwd",
    task_backend_specific_kwargs={"cwd": "/data"},
)

# Custom environment
task = ComputeTask(
    executable="/bin/printenv",
    task_backend_specific_kwargs={
        "env": {"MY_VAR": "hello", "CUDA_VISIBLE_DEVICES": "0"},
    },
)

# Shell execution
task = ComputeTask(
    executable="echo $HOSTNAME && date",
    task_backend_specific_kwargs={"shell": True, "cwd": "/tmp"},
)
```

!!! note "CPU / GPU pinning"
    The Concurrent backend has no resource scheduler. To pin threads or GPUs, do it
    inside your task function — for example, call `torch.cuda.set_device(gpu_id)` at
    the start of your callable, or use `os.sched_setaffinity` for CPU pinning.

---

## Dask Backend

`DaskExecutionBackend` submits tasks to a Dask cluster. Resource scheduling uses Dask's
native [resource system](https://distributed.dask.org/en/stable/resources.html).

**Supported `task_backend_specific_kwargs`:**

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `resources` | `dict` | `{}` | Dask resource constraints forwarded to `client.submit(..., resources=...)` |
| `cwd` | `str` | `None` | Working directory for executable tasks |
| `env` | `dict` | `None` | Environment variables for executable tasks |
| `shell` | `bool` | `False` | Execute executable via shell |

`cwd` and `env` apply to executable tasks only (they are passed to `subprocess.run` inside the Dask worker). For function tasks, set the working directory or environment from within the function itself.

```python
from rhapsody.api import ComputeTask

# GPU resource constraint — worker must be started with --resources "GPU=1"
task = ComputeTask(
    function=my_gpu_fn,
    args=(data,),
    task_backend_specific_kwargs={
        "resources": {"GPU": 1},
    },
)

# Multi-resource constraint
task = ComputeTask(
    function=large_model_fn,
    args=(data,),
    task_backend_specific_kwargs={
        "resources": {"GPU": 2, "memory": 32e9},
    },
)

# Executable with cwd, env, and shell
task = ComputeTask(
    executable="./simulate.sh",
    arguments=["--config", "run.yaml"],
    task_backend_specific_kwargs={
        "cwd": "/scratch/run-001",
        "env": {"OMP_NUM_THREADS": "4"},
        "shell": True,
    },
)
```

Workers must be started advertising the resources you request:

```bash
# Start a worker with GPU and custom memory resources
dask worker tcp://scheduler:8786 --resources "GPU=1,memory=32e9"
```

!!! warning "Unsatisfiable resources"
    If no worker can satisfy the requested resources, the task fails immediately with
    a `TaskValidationError`-like message instead of hanging indefinitely. This is caught
    by `DaskExecutionBackend._check_resources_satisfiable()` at submit time.

### Cluster injection

The `resources=` init parameter configures `LocalCluster`. For any other cluster,
pass it via `cluster=` or `client=` — the task code is unchanged:

```python
from dask_jobqueue import SLURMCluster
from rhapsody.backends import DaskExecutionBackend

async with SLURMCluster(
    cores=4, memory="8GB", walltime="01:00:00", asynchronous=True
) as cluster:
    await cluster.scale(jobs=4)
    backend = await DaskExecutionBackend(cluster=cluster)
```

!!! warning "asynchronous=True is required"
    Construct `SLURMCluster` (and other non-`LocalCluster` cluster managers) with
    `asynchronous=True` and enter it via `async with`, as above — otherwise it runs
    its own background-thread event loop, the `Client` built around it inherits the
    mismatched loop, and task results / shutdown fail with confusing
    `TypeError`/`AttributeError` errors. See
    [Cluster injection](advanced-usage.md#cluster-injection) for details and
    `examples/07-dask-backend-slrum-cluster.py` for a full working example.

---

## Dragon Backend (V3)

`DragonExecutionBackend` submits tasks to the Dragon runtime. All per-task resource
and placement settings flow through Dragon's [ProcessTemplate](https://dragonhpc.github.io/dragon/doc/_build/html/ref/native/dragon.native.process.html#dragon.native.process.ProcessTemplate).

There is **no backend-level `working_directory`** in V3. Every process
configuration must be set per-task via `task_backend_specific_kwargs`.

### Backend-level configuration (`batch_kwargs`)

Pass a `batch_kwargs` dict when constructing the backend to tune the underlying
`dragon.workflows.batch.Batch` instance:

```python
backend = await DragonExecutionBackend(batch_kwargs={
    "num_nodes": 8,
    "results_ddict_mem": 4 * 1024**3,  # 4 GiB results DDict
    "scheduler_workers": 16,
})
```

All accepted keys and their defaults are documented in the
[Dragon Batch API](https://dragonhpc.github.io/dragon/doc/_build/html/ref/workflows/dragon.workflows.batch.Batch.html#dragon.workflows.batch.Batch).

!!! note "Dragon 0.14.0"
    `pool_nodes` is accepted for backwards compatibility but has no effect in
    Dragon 0.14.0 — it is silently forced to `1` internally.

**Supported `task_backend_specific_kwargs`:**

| Key | Type | Description |
|-----|------|-------------|
| `process_template` | `dict` | `ProcessTemplate` kwargs for a single-process task |
| `process_templates` | `list[tuple[int, dict]]` | List of `(n_procs, template_dict)` for multi-rank jobs |
| `pmi` | `str` or `PMIBackend` | PMI for a `process_templates` job: `"pmix"`, `"cray"` or `"none"`; overrides the backend's `pmi` (see [MPI jobs](#mpi-jobs-pmi-and-timeout)) |
| `timeout` | `float` | Seconds before Dragon cancels the task (default `1e9`, also for `None`) |

**`ProcessTemplate` kwargs** (passed inside `process_template` or each entry of `process_templates`):

| Parameter | Type | Description |
|-----------|------|-------------|
| `cwd` | `str` | Working directory for the process (default: `"."`) |
| `env` | `dict` | Environment variables |
| `stdout` | `int` | stdout handling (`PIPE`, `STDOUT`, `None`) |
| `stderr` | `int` | stderr handling (`PIPE`, `STDOUT`, `None`) |
| `policy` | `Policy` | Placement and GPU/NUMA affinity |
| `options` | `ProcessOptions` | Dragon process options |

!!! warning "Managed parameters"
    `target`, `args`, and `kwargs` are managed by RHAPSODY internally via
    `ComputeTask.executable`, `ComputeTask.arguments`, and `ComputeTask.function`.
    Do not set them inside `process_template`.

    `stdout` defaults to `Popen.PIPE` for all process tasks (Dragon 0.14.0
    requires this to be set explicitly for output capture). You can override
    it by passing `stdout=None` in your template if you want to suppress
    capture, or `stdout=Popen.STDOUT` to merge with stderr.

### Single-process task

```python
from rhapsody.api import ComputeTask

# Executable with cwd and env
task = ComputeTask(
    executable="/bin/bash",
    arguments=["-c", "echo $HOSTNAME"],
    task_backend_specific_kwargs={
        "process_template": {
            "cwd": "/scratch/run-001",
            "env": {"OMP_NUM_THREADS": "8"},
        }
    },
)

# Function task with cwd
task = ComputeTask(
    function=my_simulation,
    args=(config,),
    task_backend_specific_kwargs={
        "process_template": {"cwd": "/scratch/run-001"},
    },
)
```

### Multi-rank (parallel) job

Use `process_templates` (plural) to launch a task as a parallel job. Each entry is
`(n_procs, template_dict)`:

```python
# 2 groups × 2 processes = 4 processes total
task = ComputeTask(
    executable="/bin/bash",
    arguments=["-c", "echo $HOSTNAME"],
    task_backend_specific_kwargs={
        "process_templates": [
            (2, {"cwd": "/data", "env": {"RANK": "0"}}),
            (2, {"cwd": "/data", "env": {"RANK": "2"}}),
        ]
    },
)
```

### MPI jobs: PMI and timeout

Dragon launches a `process_templates` job with a PMI, and Batch's default is
`PMIBackend.CRAY`. That is right for Cray MPICH. With Open MPI it is wrong, often
silently: each rank may run as a job of one rank, or every rank may fail. Choose the PMI
for every job on the backend, or per task (the task's choice wins):

```python
backend = await DragonExecutionBackend(pmi="pmix")  # Open MPI and other PMIx-based MPIs

task = ComputeTask(
    executable="./mpi_app",
    task_backend_specific_kwargs={
        "process_templates": [(16, {})],
        "pmi": "pmix",     # or "cray", or "none" for jobs of non-MPI processes
        "timeout": 600,    # seconds
    },
)
```

When neither sets one, Batch's default applies, and a warning is logged once for each
kind of job it can break: an executable with several ranks, and a Python function with
one rank or with several. Under Cray MPICH (`CRAY_MPICH_DIR` or `CRAY_MPICH_VERSION`
set), where that default is right, a debug line takes its place. That check reads only
the environment of the process running the backend, so an Open MPI binary run with
`cray-mpich` loaded gets no warning, and still needs `pmi="pmix"`.

A task's `"pmi": None` is the same as no `pmi` key: the task takes the backend's PMI.
Batch's default is `"cray"`, so a task on a backend with another PMI asks for it by that
name.

Tasks with `process_template`, or with no template, run without a PMI: a `pmi` has no
effect on them, but an unknown name still fails the task.

Give MPI jobs a `timeout` too. When a rank dies, Dragon does not end the job: the other
ranks can wait for it until the timeout, `1e9` s by default. The first multi-rank job
without one, or with `None`, logs a warning.

RHAPSODY can't tell whether a job's processes use MPI, so set `"pmi": "none"` for jobs
that don't, such as several copies of a script or a Python function. They then run
without a PMI, and log neither warning. Batch's default can break such jobs too: on a
non-Cray node, every rank of a 4-rank Python function job crashed with it ("double free
or corruption", exit code -6), and the same job ran with `"none"`. A one-rank function
job gets Batch's default too.

!!! note "PMIx needs `libpmix.so`"
    Dragon loads PMIx with `dlopen("libpmix.so")`, so a directory holding `libpmix.so`
    must be on `LD_LIBRARY_PATH`. Some distributions ship that name only in their PMIx
    development package (`libpmix-dev` on Ubuntu). When it can't be loaded, the whole
    Dragon runtime aborts with "Unable to initialize PMIx server".

### GPU affinity with `Policy`

Use Dragon's `Policy` to pin processes to specific GPUs across nodes:

```python
from dragon.infrastructure.policy import Policy
from dragon.native.machine import System, Node
from rhapsody.api import ComputeTask

def make_gpu_policies(nprocs: int):
    """Round-robin GPU assignment across all Dragon nodes."""
    all_gpus = [
        (node.hostname, gpu_id)
        for huid in System().nodes
        for node in [Node(huid)]
        for gpu_id in node.gpus
    ]
    return [
        Policy(
            placement=Policy.Placement.HOST_NAME,
            host_name=all_gpus[i % len(all_gpus)][0],
            gpu_affinity=[all_gpus[i % len(all_gpus)][1]],
        )
        for i in range(nprocs)
    ]

policies = make_gpu_policies(nprocs=4)

# Single process pinned to GPU 0
task = ComputeTask(
    function=gpu_work,
    task_backend_specific_kwargs={
        "process_template": {"policy": policies[0]},
    },
)

# Parallel job: 2 groups of 2 processes each, each group on its own GPU
task = ComputeTask(
    function=gpu_work,
    task_backend_specific_kwargs={
        "process_templates": [
            (2, {"policy": policies[0]}),
            (2, {"policy": policies[1]}),
        ]
    },
)
```

### Placement from AsyncFlow (`placement`)

AsyncFlow's `ResourcePolicy` in `node` mode picks the node and GPUs for each task
and writes them into the task description:

```python
task["placement"] = {"node_id": "gpua001", "host": "gpua001", "cores": 1, "gpu_ids": [2]}
```

These are the keys RHAPSODY's telemetry reads for where a task ran (`node_id`, `cores`,
`gpu_ids`), plus `host`. When `placement` has a `host` (else a `node_id`),
`DragonExecutionBackend` runs the task on that host and pins it to the `gpu_ids` GPUs
with `Policy(placement=Policy.Placement.HOST_NAME, host_name=host, gpu_affinity=gpu_ids)`.
`cores` is not used: Dragon places a process on a host, not on cores. A placement
without a host name (AsyncFlow writes None for a node it has no name for) leaves the
choice to Dragon:

- **Process and job tasks** (executables, or any task with `process_template` /
  `process_templates`): the policy goes on every process template.
- **Function tasks without templates**: `Batch.function()` takes no policy, so the
  function runs as one placed Dragon process. Its return value or exception still
  comes back as for a native function task, through a `<uid>.result` file in the
  backend work directory, which must be on a file system the nodes share.

`host` must be the name Dragon gives the node (`Node(h_uid).hostname` for
`h_uid in System().nodes`), and `gpu_ids` must be device ids of that node. In
single-node mode (`dragon -s`, or a local run) Dragon calls its node `localhost`;
started through a workload manager (`dragon -w slurm`), even on one node, it uses
the node's host name. The backend checks both before submitting:
Dragon aborts the whole runtime on an unknown host and silently drops unknown GPU
ids, so a bad placement fails only its own task, with a `ValueError`.

Dragon 0.15 lists a node's NVIDIA GPUs through the CUDA runtime: it loads
`libcudart.so` by that name, which loads the driver's `libcuda.so.1`. So it lists
only the GPUs the job can reach, and none at all when either library does not load
in the Dragon runtime's environment. Then every placement that asks for GPUs fails
with a `ValueError` that says so: request GPUs from the scheduler (Slurm `--gres` or
`--gpus`), and make `libcudart.so` loadable (a CUDA toolkit module, or a directory
on `LD_LIBRARY_PATH` with a `libcudart.so` link to the CUDA runtime).

Dragon 0.14 lists a node's GPUs from `nvidia-smi -L` or `lspci`, not from the GPUs
the job may use: in a Slurm job without `--gres` (or `--gpus`) it still lists GPU
0, and a task pinned there runs without a GPU. On the first placement that asks for
GPUs, the backend counts the GPUs its own node can reach, once, in a subprocess:
through libcuda with the backend's Python, or with `nvidia-smi -L` when that Python
cannot load libcuda (which also gets its own warning, since Python function tasks
it runs may not reach CUDA either). If fewer GPUs are reachable than Dragon lists,
it logs a warning; the tasks still run.

These warnings go to the `rhapsody` logger. Under Dragon, a handler you put on
the root logger may never see them, so call `rhapsody.enable_logging()` before
creating the backend, or attach your handler to `logging.getLogger("rhapsody")`.

A `policy` you set yourself in `process_template` or a `process_templates` entry
wins over the placement, and the backend logs a warning. Tasks without
`placement`, or with `host` set to `None`, are submitted as before.

### Coming from RADICAL-Pilot

`RadicalExecutionBackend` was removed. For HPC runs, use `DragonExecutionBackend`. The main
differences:

- **Where the program runs.** RADICAL-Pilot submitted a pilot job from your workstation or a
  login node. With Dragon, you request the allocation from the batch scheduler yourself and
  start your application inside it with `dragon app.py`. The pilot description
  (`resource`, `runtime`, `cores`, ...) is gone; size the backend with
  `batch_kwargs={"num_nodes": N}`.
- **Per-task keys.** `task_backend_specific_kwargs` no longer becomes a
  `radical.pilot.TaskDescription`. Use a `process_template` or `process_templates` instead:

| RADICAL-Pilot `TaskDescription` key | Dragon equivalent |
|---|---|
| `ranks: N` | `"process_templates": [(N, {})]`, plus `"pmi"` for MPI jobs (see [MPI jobs](#mpi-jobs-pmi-and-timeout)) |
| `cores_per_rank` | `Policy(cpu_affinity=[...])` in each template's `"policy"` |
| `gpus_per_rank` | `Policy(gpu_affinity=[...])` in each template's `"policy"` (see [GPU affinity](#gpu-affinity-with-policy)) |
| `pre_exec` | No separate key: put the setup in the command, e.g. `executable="/bin/bash"`, `arguments=["-c", "module load x && ./app"]`, or set variables with the template's `"env"` |
| Task sandbox | The template's `"cwd"` |
| `raptor_config` for function tasks | Not needed: Dragon runs `ComputeTask(function=...)` directly |

- **Data staging.** RADICAL-Pilot gave each task its own sandbox and linked or staged files
  between them. Dragon tasks share the filesystem, so a task reads another task's output
  from its path. No built-in backend declares the data-linking capabilities.
