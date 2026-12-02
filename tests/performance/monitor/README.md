# Monitor-loop baseline (Phase 1)

How many completions per second can RHAPSODY's Dragon backend deliver, and what does each one cost? This harness measures today's code, unchanged, before anything is tuned. It also runs raw Dragon Batch as a control, so that a ceiling can be attributed to RHAPSODY or to Batch.

## What runs

`load.py` is one arm per Dragon runtime. Each arm submits null function tasks at a fixed rate per step, raising the rate step by step (open-loop load).

| Arm | Path measured | A result counts as delivered when |
|---|---|---|
| `rhapsody` | `Session` + `DragonExecutionBackend`, as on `main` | its future resolves on the event loop |
| `raw` | `Batch.function()`, plus one `poll()`/`get()` thread | `get()` returns |
| `fake` | no Dragon: a stand-in with a known capacity | checks the harness itself |

`--task-logs on|off` sets Batch's `task_logs` in both Dragon arms, so the two arms differ only by RHAPSODY. `rhapsody` with logs on is today's default.

The phases of a run:
1. **Retention:** `--retain-n` tasks after a warm-up. It gives memory per finished task (f) and the sizes of the containers known to keep finished tasks.
2. **Ramp:** one step per rate. A step stops early when the backlog passes `--backlog-factor` × the rate, or RSS passes `--rss-limit-gb`.
3. **Drain:** every task still in flight must arrive. A run is `ok` only if no task failed and none is left undelivered.

With `--profile S`, py-spy samples this process (all threads) during the first step; with `--profile-gil` as well, only the thread holding the interpreter lock. Profiled runs are kept apart from measured runs. In the `raw` arm, each `get()` is timed (`fetch_p50_s`, `fetch_p99_s`, `fetch_busy_fraction`), to tell whether one fetch at a time is the cap.

### Fence benchmarks

With `RDA_FENCE=1`, `jobs/baseline.sh` also runs two existing benchmarks, on 1 node and on all nodes of the job:
- Dragon's `examples/benchmarks/batch/perf/task_throughput.py` (raw Batch);
- RHAPSODY's `tests/integration/test-hpc/benchmarks/dragon_throughput.py --with-rhapsody`.

Both submit N tasks and time them to `batch.fence()`. That is how fast Batch completes tasks; no result is fetched or delivered to the caller inside the timed span. The measured arms above time delivery instead, so the two rates answer different questions, and both are reported side by side. The fence benchmarks keep their own Batch settings (each script's default pool size, and task logs off), not the harness's `--workers-per-node 40` and results DDict size.

## Outputs

`report.py RUN_DIR` writes:
- `steps.csv`;
- `envelope.json` and `envelope.md`, per arm:
  - **C plateau**, the highest delivered rate, which equals capacity once saturated;
  - **C sustained**, the highest step that kept within 5% of the offered rate, with under one second of backlog;
  - CPU µs per completion, p99 latency and f;
- `delivered.svg`, `latency_p99.svg` and `cpu_per_completion.svg`;
- `pyspy-*.txt`;
- `fence.csv` and `fence.md`, when the run has fence benchmark logs.

It uses only the standard library.

## Running

The jobs read their settings from a `site.env` kept outside the repository; see `../site.env.example`. On StellarAI:

```bash
$RDA_ROOT/jobs/submit.sh cpu tests/performance/monitor/jobs/baseline.sh \
    --nodes=1 --ntasks-per-node=1 --exclusive --mem=350G --time=01:30:00 --job-name=j1-baseline-1n
```

The script's options are environment variables, passed with `--export=ALL,...`:
- **Measured arms:** `RDA_LOAD_ARGS` (extra `load.py` options) and `RDA_ARM_DEADLINE`.
- **Fence benchmarks:** `RDA_FENCE`, `RDA_FENCE_ARGS` and `RDA_FENCE_DEADLINE`.
- **Profiles:** `RDA_PROFILE_GIL`, `RDA_PROFILE_CPU` and `RDA_PROFILE_DEADLINE`.
- **`RDA_JOB_BUDGET`:** an optional run whose deadline would pass this many seconds from the job's start is skipped, and the skip is logged, so a short job ends with its report instead of being killed.

The header of `jobs/baseline.sh` lists the defaults.

To check the harness without Dragon, in a few seconds:

```bash
python tests/performance/monitor/load.py --arm fake --task-logs off --fake-capacity 3000 \
    --rates 500,1000,2000,4000,8000 --step-seconds 2 --retain-n 2000 --out /tmp/fake.json
```

Delivery should follow the offered rate up to about 3,000/s and then plateau there. On 2026-11-29 it delivered 497, 994 and 1,990/s at 500–2,000/s offered, then 3,056/s and 2,998/s at 4,000 and 8,000/s offered, with all 34,948 tasks delivered.

## Notes

- **Every run directory is on the shared filesystem (GPFS).** With task logs on, Batch writes `runinfo/` there from every node, so a node-local directory would break multi-node runs. GPFS is also what users get.
- **Batch's results DDict is never freed during a run,** because reading a result doesn't delete it. Its use is recorded per step (`ddict_used_bytes`, `ddict_keys`).
- **The harness reads some private attributes** (`Session._tasks`, `Batch._task_log_tasks`, `Batch._results_ddict_lock`, …) only to report retention and to read DDict statistics safely. It changes none of them.
