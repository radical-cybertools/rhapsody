#!/usr/bin/env python3
"""Open-loop load on RHAPSODY's Dragon monitor loop, with raw Batch as the control.

This is the Phase 1 baseline harness of the RHAPSODY x dragon.ai.agent.batch work. It is a
standalone benchmark (not collected by pytest) and runs under the Dragon launcher. Each
invocation is one *arm* in its own Dragon runtime:

``--arm rhapsody``
    ``Session`` + ``DragonExecutionBackend``, exactly as on ``main``: tasks go through
    ``Session.submit_tasks``, and a result counts as delivered when its future resolves on the
    event loop.
``--arm raw``
    ``dragon.workflows.batch.Batch`` used directly: ``function()`` to submit, and one thread
    doing ``poll()`` + ``get()``, like RHAPSODY's monitor without RHAPSODY. A result counts as
    delivered when ``get()`` returns.

``--task-logs on|off`` sets Batch's ``task_logs`` in both arms, so the arms differ only by
RHAPSODY. Every task is a null Python function, so the run measures the path, not the work.

Phases, in order:

1. **Retention:** ``--retain-n`` tasks at ``--retain-rate``, waited for. Reports RSS growth per
   finished task (f) and the size of the containers known to keep finished tasks.
2. **Ramp:** one step per ``--rates`` value, ``--step-seconds`` each, submitting at that rate in
   small chunks. Per step: offered and delivered rate, backlog, submit-to-delivery latency
   (p50, p99), CPU of this process per completion, RSS, and the results DDict's bytes and keys.
   The ramp stops early when the backlog passes ``--backlog-factor`` x rate or RSS passes
   ``--rss-limit-gb``: past that point the run measures queueing, not capacity.
3. **Drain:** waits up to ``--drain-seconds`` for every task still in flight. Tasks never
   delivered are reported; a correct run has none.

``--profile SECONDS`` makes this a profiling run instead: py-spy attaches to this process
(``--pid``, all threads) during the first step only. Profiled runs are kept apart from
measured runs, because sampling perturbs the numbers.

Output: one JSON file (``--out``) with the configuration, provenance, per-phase records and an
``ok`` flag (no failed task, no undelivered task).

Usage::

    python load.py --arm rhapsody --task-logs on --nodes 1 --out rhapsody-on.json
    python load.py --arm raw --task-logs off --nodes 2 --rates 1000,2000,4000 --out raw-off.json
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import os
import platform
import resource
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

DEFAULT_RATES = "250,500,1000,2000,4000,8000,16000,32000"
TICK_S = 0.01  # submission tick: each tick submits what the rate owes so far
MAX_CHUNK = 2000  # at most this many tasks per submission call


def null_task() -> None:
    """The work of every task: nothing."""
    return None


# --------------------------------------------------------------------------- measurement


def rss_bytes() -> int:
    with open("/proc/self/statm") as f:
        return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")


def cpu_seconds() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


def percentile(sorted_values: list[float], q: float) -> float | None:
    if not sorted_values:
        return None
    index = min(len(sorted_values) - 1, max(0, int(round(q * (len(sorted_values) - 1)))))
    return sorted_values[index]


class Recorder:
    """Counts submissions and deliveries and keeps the latencies of the current window.

    ``submit`` and ``deliver`` may run on different threads (raw arm), so both take a lock.
    In-flight entries are dropped at delivery, so memory is bounded by the backlog.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sent_at: dict[Any, float] = {}
        self.submitted = 0
        self.delivered = 0
        self.failed = 0
        self.latencies: list[float] = []

    def submit(self, key: Any) -> None:
        with self._lock:
            self._sent_at[key] = time.monotonic()
            self.submitted += 1

    def deliver(self, key: Any, failed: bool = False) -> None:
        now = time.monotonic()
        with self._lock:
            sent = self._sent_at.pop(key, None)
            if sent is None:  # delivered twice, or never submitted: a correctness error
                self.failed += 1
                return
            self.delivered += 1
            if failed:
                self.failed += 1
            self.latencies.append(now - sent)

    @property
    def backlog(self) -> int:
        with self._lock:
            return len(self._sent_at)

    def take_latencies(self) -> list[float]:
        with self._lock:
            values, self.latencies = self.latencies, []
        values.sort()
        return values


def ddict_usage(batch: Any) -> dict[str, int | None]:
    """Bytes used and keys in Batch's results DDict, summed over its managers.

    Batch's DDict client is single-threaded by design: every result fetch takes
    ``Batch._results_ddict_lock`` (lux batch.py:1101). The monitor thread fetches results
    concurrently, so the stats call holds the same lock. In lux-integration ``DDict.stats`` is a
    property that returns the list (``ddict.py:4139``); a callable is called, for other versions.
    """

    def read_stats() -> list:
        stats = batch.results_ddict.stats
        return stats() if callable(stats) else stats

    lock = getattr(batch, "_results_ddict_lock", None)
    try:
        if lock is not None:
            with lock:
                stats = read_stats()
        else:
            stats = read_stats()
    except Exception as exc:  # best effort: never stop a run over a statistic
        return {"ddict_used_bytes": None, "ddict_keys": None, "ddict_error": repr(exc)}
    return {
        "ddict_used_bytes": sum(s.total_used_bytes for s in stats),
        "ddict_total_bytes": sum(s.total_bytes for s in stats),
        "ddict_keys": sum(s.num_keys for s in stats),
    }


def retained(objects: dict[str, Any]) -> dict[str, int | None]:
    """Sizes of containers known to keep finished tasks (by name; None if absent)."""
    sizes: dict[str, int | None] = {}
    for label, (owner, attr) in objects.items():
        value = getattr(owner, attr, None) if owner is not None else None
        sizes[label] = len(value) if value is not None and hasattr(value, "__len__") else None
    return sizes


def start_profiler(seconds: float, out_path: str, gil: bool = False) -> subprocess.Popen | None:
    """Attach py-spy to this process (all threads) for ``seconds``.

    CPU-active samples by default; with ``gil``, only the thread holding the interpreter lock.
    """
    command = [
        "py-spy",
        "record",
        "--pid",
        str(os.getpid()),
        "--threads",
        "--nonblocking",
        "--format",
        "raw",
        "--rate",
        "100",
        "--duration",
        str(int(seconds)),
        "--output",
        out_path,
    ]
    if gil:
        command.append("--gil")
    try:
        return subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    except OSError as exc:
        print(f"py-spy not started: {exc}", file=sys.stderr)
        return None


# --------------------------------------------------------------------------- the two arms


class Arm:
    """What the load loop needs from an arm: submit n tasks now, and report its state."""

    batch: Any
    retained_objects: dict[str, Any]

    def submit(self, n: int) -> None:
        raise NotImplementedError

    def pump(self, seconds: float) -> None:
        """Let deliveries happen for ``seconds`` (the raw arm's poll thread runs on its own)."""
        raise NotImplementedError


class RawArm(Arm):
    """Batch directly: function() + one poll()/get() thread."""

    def __init__(self, args: argparse.Namespace, recorder: Recorder) -> None:
        from dragon.workflows.batch import Batch

        self.batch = Batch(**batch_kwargs(args))
        self.recorder = recorder
        self._tasks: dict[str, Any] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._unregistered: dict[str, float] = {}  # polled before registration: retried
        # Seconds each get() took, for the current step: is one fetch at a time the cap?
        self._fetch_lock = threading.Lock()
        self._fetch_times: list[float] = []
        self._thread = threading.Thread(target=self._poll_loop, name="raw-poll", daemon=True)
        self._thread.start()
        self.retained_objects = {
            "batch._task_log_tasks": (self.batch, "_task_log_tasks"),
            "batch._task_log_metadata": (self.batch, "_task_log_metadata"),
            "batch.tuid_to_manager_q": (self.batch, "tuid_to_manager_q"),
        }

    def submit(self, n: int) -> None:
        for _ in range(n):
            task = self.batch.function(null_task)
            with self._lock:
                self._tasks[task.uid] = task
            self.recorder.submit(task.uid)

    def pump(self, seconds: float) -> None:
        time.sleep(seconds)

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            tuid = self.batch.poll(timeout=0.05)
            tuids = list(self._unregistered) + ([tuid] if tuid is not None else [])
            while tuid is not None:
                tuid = self.batch.poll(timeout=0)
                if tuid is not None:
                    tuids.append(tuid)
            for t in tuids:
                with self._lock:
                    task = self._tasks.pop(t, None)
                if task is None:
                    self._unregistered.setdefault(t, time.monotonic())
                    continue
                self._unregistered.pop(t, None)
                fetch_start = time.perf_counter()
                try:
                    task.get(block=True)
                    failed = False
                except Exception:
                    failed = True
                fetched = time.perf_counter() - fetch_start
                with self._fetch_lock:
                    self._fetch_times.append(fetched)
                self.recorder.deliver(t, failed=failed)

    def take_fetch_times(self) -> list[float]:
        """The get() durations since the last call, sorted."""
        with self._fetch_lock:
            values, self._fetch_times = self._fetch_times, []
        values.sort()
        return values

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)
        self.batch.join(timeout=120)


class FakeArm(Arm):
    """No Dragon: one thread completes tasks at most ``capacity`` per second.

    Used to check the harness itself: the ramp must report a saturation point near the known
    capacity, stop on the backlog rule, and deliver every task.
    """

    def __init__(self, args: argparse.Namespace, recorder: Recorder) -> None:
        self.batch = None
        self.recorder = recorder
        self.capacity = args.fake_capacity
        self._queue: list[int] = []
        self._lock = threading.Lock()
        self._next = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._work, name="fake-worker", daemon=True)
        self._thread.start()
        self.retained_objects = {"fake._queue": (self, "_queue")}

    def submit(self, n: int) -> None:
        with self._lock:
            for _ in range(n):
                self._next += 1
                self._queue.append(self._next)
                self.recorder.submit(self._next)

    def pump(self, seconds: float) -> None:
        time.sleep(seconds)

    def _work(self) -> None:
        budget, last = 0.0, time.monotonic()
        while not self._stop.is_set():
            time.sleep(0.005)
            now = time.monotonic()
            budget = min(budget + self.capacity * (now - last), self.capacity * 0.05)
            last = now
            with self._lock:
                n = min(int(budget), len(self._queue))
                done, self._queue = self._queue[:n], self._queue[n:]
            budget -= n
            for key in done:
                self.recorder.deliver(key)

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)


class RhapsodyArm(Arm):
    """Session + DragonExecutionBackend, as on main; delivery = the future resolves."""

    def __init__(
        self, args: argparse.Namespace, recorder: Recorder, loop: asyncio.AbstractEventLoop
    ) -> None:
        self.args = args
        self.recorder = recorder
        self.loop = loop
        self.session = None
        self.backend = None
        self.batch = None
        self.retained_objects: dict[str, Any] = {}

    async def start(self) -> None:
        from rhapsody.api import Session
        from rhapsody.backends.execution.dragon import DragonExecutionBackend

        self.backend = await DragonExecutionBackend(
            name="hpc", batch_kwargs=batch_kwargs(self.args), size_pool_to_affinity=False
        )
        self.session = Session(backends=[self.backend])
        self.batch = self.backend.batch
        self.retained_objects = {
            "session._tasks": (self.session, "_tasks"),
            "session.state_manager._task_futures": (
                getattr(self.session, "_state_manager", None),
                "_task_futures",
            ),
            "backend._task_registry": (self.backend, "_task_registry"),
            "backend._monitored_batches": (self.backend, "_monitored_batches"),
            "batch._task_log_tasks": (self.batch, "_task_log_tasks"),
            "batch._task_log_metadata": (self.batch, "_task_log_metadata"),
            "batch.tuid_to_manager_q": (self.batch, "tuid_to_manager_q"),
        }

    async def submit_async(self, n: int) -> None:
        from rhapsody.api import ComputeTask

        tasks = [ComputeTask(function=null_task, backend="hpc") for _ in range(n)]
        for task in tasks:
            self.recorder.submit(task["uid"])
        futures = await self.session.submit_tasks(tasks)
        for task, future in zip(tasks, futures):
            future.add_done_callback(self._make_done(task["uid"]))

    def _make_done(self, uid: str) -> Callable[[asyncio.Future], None]:
        def done(future: asyncio.Future) -> None:
            failed = future.cancelled() or future.exception() is not None
            self.recorder.deliver(uid, failed=failed)

        return done

    async def close(self) -> None:
        await self.session.close()


def batch_kwargs(args: argparse.Namespace) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "task_logs": args.task_logs == "on",
        "workers_per_node": args.workers_per_node,
    }
    if args.nodes:
        kwargs["num_nodes"] = args.nodes
    if args.results_ddict_gb:
        kwargs["results_ddict_mem"] = int(args.results_ddict_gb * 1024**3) * max(1, args.nodes or 1)
    return kwargs


# --------------------------------------------------------------------------- load loop


class Load:
    """Drives an arm: fixed-rate submission per step, records, stop rule, drain."""

    def __init__(
        self, args: argparse.Namespace, arm: Arm, recorder: Recorder, submit, pump
    ) -> None:
        self.args = args
        self.arm = arm
        self.recorder = recorder
        self.submit = submit  # submit(n): sync for raw, async for rhapsody (wrapped by the caller)
        self.pump = pump  # pump(seconds): sleep while deliveries happen
        self.rss_limit = int(args.rss_limit_gb * 1024**3)

    async def step(self, rate: float, seconds: float, stop_rule: bool) -> dict[str, Any]:
        rec = self.recorder
        submitted0, delivered0, failed0 = rec.submitted, rec.delivered, rec.failed
        cpu0, t0 = cpu_seconds(), time.monotonic()
        rec.take_latencies()
        take_fetch_times = getattr(self.arm, "take_fetch_times", None)
        if take_fetch_times is not None:
            take_fetch_times()
        sent = 0
        reason = None
        while True:
            elapsed = time.monotonic() - t0
            if elapsed >= seconds:
                break
            owed = int(rate * elapsed) - sent
            if owed > 0:
                n = min(owed, MAX_CHUNK)
                await self.submit(n)
                sent += n
            if stop_rule:
                if rec.backlog > self.args.backlog_factor * rate:
                    reason = "backlog"
                    break
                if rss_bytes() > self.rss_limit:
                    reason = "rss"
                    break
            await self.pump(TICK_S)
        wall = time.monotonic() - t0
        cpu = cpu_seconds() - cpu0
        latencies = rec.take_latencies()
        delivered = rec.delivered - delivered0
        record = {
            "target_rate": rate,
            "seconds": round(wall, 3),
            "submitted": rec.submitted - submitted0,
            "offered_rate": round((rec.submitted - submitted0) / wall, 1),
            "delivered": delivered,
            "delivered_rate": round(delivered / wall, 1),
            "failed": rec.failed - failed0,
            "backlog_end": rec.backlog,
            "latency_p50_s": percentile(latencies, 0.50),
            "latency_p99_s": percentile(latencies, 0.99),
            "latency_max_s": latencies[-1] if latencies else None,
            "cpu_s": round(cpu, 3),
            "cpu_us_per_completion": round(1e6 * cpu / delivered, 1) if delivered else None,
            "rss_bytes": rss_bytes(),
            "stopped": reason,
        }
        if take_fetch_times is not None:
            # The raw arm's get() times: a busy fraction near 1 at the plateau means one
            # fetch at a time is the cap.
            fetches = take_fetch_times()
            record.update(
                {
                    "fetch_p50_s": percentile(fetches, 0.50),
                    "fetch_p99_s": percentile(fetches, 0.99),
                    "fetch_busy_fraction": round(sum(fetches) / wall, 3) if wall else None,
                }
            )
        record.update(ddict_usage(self.arm.batch))
        return record

    async def wait_empty(self, deadline_s: float) -> float:
        t0 = time.monotonic()
        while self.recorder.backlog and time.monotonic() - t0 < deadline_s:
            await self.pump(0.05)
        return time.monotonic() - t0

    async def retention(self) -> dict[str, Any]:
        args = self.args
        # Warm-up: the first tasks allocate caches and pools once; they are not retention.
        await self.step(
            args.retain_rate, min(2.0, args.retain_n / args.retain_rate), stop_rule=False
        )
        await self.wait_empty(args.drain_seconds)
        gc.collect()
        rss0 = rss_bytes()
        sizes0 = retained(self.arm.retained_objects)
        seconds = args.retain_n / args.retain_rate
        record = await self.step(args.retain_rate, seconds, stop_rule=False)
        waited = await self.wait_empty(args.drain_seconds)
        gc.collect()
        rss1 = rss_bytes()
        finished = record["submitted"] - self.recorder.backlog
        record.update(
            {
                "phase": "retention",
                "waited_s": round(waited, 3),
                "rss_before": rss0,
                "rss_after": rss1,
                "rss_bytes_per_finished_task": round((rss1 - rss0) / finished, 1)
                if finished
                else None,
                "retained_before": sizes0,
                "retained_after": retained(self.arm.retained_objects),
            }
        )
        return record

    async def run(self) -> dict[str, Any]:
        args = self.args
        result: dict[str, Any] = {"steps": []}
        if args.profile:
            rate = float(args.rates.split(",")[0])
            profiler = start_profiler(args.profile, args.out + ".pyspy.txt", gil=args.profile_gil)
            step = await self.step(rate, args.step_seconds, stop_rule=True)
            step["phase"] = "profiled"
            result["steps"].append(step)
            if profiler is not None:
                _, err = profiler.communicate(timeout=args.profile + 60)
                result["profiler_returncode"] = profiler.returncode
                result["profiler_stderr_tail"] = err.decode(errors="replace")[-500:]
        else:
            if args.retain_n:
                result["retention"] = await self.retention()
            for rate in [float(r) for r in args.rates.split(",")]:
                step = await self.step(rate, args.step_seconds, stop_rule=True)
                step["phase"] = "ramp"
                result["steps"].append(step)
                print(
                    json.dumps(
                        {
                            k: step[k]
                            for k in (
                                "target_rate",
                                "delivered_rate",
                                "backlog_end",
                                "latency_p99_s",
                                "cpu_us_per_completion",
                                "stopped",
                            )
                        }
                    ),
                    flush=True,
                )
                if step["stopped"]:
                    break
        waited = await self.wait_empty(args.drain_seconds)
        result["drain"] = {"waited_s": round(waited, 3), "undelivered": self.recorder.backlog}
        result["totals"] = {
            "submitted": self.recorder.submitted,
            "delivered": self.recorder.delivered,
            "failed": self.recorder.failed,
        }
        result["ok"] = self.recorder.failed == 0 and self.recorder.backlog == 0
        return result


# --------------------------------------------------------------------------- main


def provenance(args: argparse.Namespace) -> dict[str, Any]:
    info: dict[str, Any] = {
        "host": socket.gethostname(),
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
        "slurm_job": os.environ.get("SLURM_JOB_ID"),
        "slurm_nodes": os.environ.get("SLURM_JOB_NUM_NODES"),
        "rhapsody_commit": os.environ.get("RDA_RHAPSODY_COMMIT"),
        "rhapsody_dirty": os.environ.get("RDA_RHAPSODY_DIRTY"),
        "dragon_ref": os.environ.get("RDA_DRAGON_REF"),
        "argv": sys.argv,
    }
    try:
        import dragon

        info["dragon_version"] = getattr(dragon, "__version__", None)
    except ImportError:
        pass
    return info


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--arm",
        choices=("rhapsody", "raw", "fake"),
        required=True,
        help="fake: no Dragon, a stand-in with --fake-capacity, to check the harness",
    )
    p.add_argument("--fake-capacity", type=float, default=3000.0, help="fake arm: completions/s")
    p.add_argument("--task-logs", choices=("on", "off"), required=True)
    p.add_argument("--nodes", type=int, default=1, help="Batch num_nodes")
    p.add_argument(
        "--workers-per-node",
        type=int,
        default=40,
        help="Batch workers per node; leave cores for the client",
    )
    p.add_argument(
        "--results-ddict-gb", type=float, default=8.0, help="results DDict size per node, GiB"
    )
    p.add_argument("--rates", default=DEFAULT_RATES, help="comma-separated tasks/s, one step each")
    p.add_argument("--step-seconds", type=float, default=20.0)
    p.add_argument(
        "--backlog-factor", type=float, default=10.0, help="stop when backlog > factor x rate"
    )
    p.add_argument(
        "--rss-limit-gb", type=float, default=200.0, help="stop when this process's RSS passes it"
    )
    p.add_argument(
        "--retain-n", type=int, default=50_000, help="tasks in the retention phase (0 skips it)"
    )
    p.add_argument("--retain-rate", type=float, default=1000.0)
    p.add_argument("--drain-seconds", type=float, default=120.0)
    p.add_argument(
        "--profile",
        type=float,
        default=0.0,
        help="profiling run: py-spy seconds during the first step",
    )
    p.add_argument(
        "--profile-gil",
        action="store_true",
        help="with --profile: sample only the thread holding the interpreter lock",
    )
    p.add_argument("--out", required=True)
    args = p.parse_args(argv)
    if args.profile and args.profile > args.step_seconds:
        p.error("--profile must not exceed --step-seconds")
    return args


async def run_rhapsody(args: argparse.Namespace) -> dict[str, Any]:
    recorder = Recorder()
    arm = RhapsodyArm(args, recorder, asyncio.get_running_loop())
    await arm.start()

    async def submit(n: int) -> None:
        await arm.submit_async(n)

    async def pump(seconds: float) -> None:
        await asyncio.sleep(seconds)

    try:
        return await Load(args, arm, recorder, submit, pump).run()
    finally:
        await arm.close()


async def run_raw(args: argparse.Namespace) -> dict[str, Any]:
    recorder = Recorder()
    arm = RawArm(args, recorder)

    async def submit(n: int) -> None:
        arm.submit(n)

    async def pump(seconds: float) -> None:
        arm.pump(seconds)  # blocking sleep: there is nothing else on this loop

    try:
        return await Load(args, arm, recorder, submit, pump).run()
    finally:
        arm.close()


async def run_fake(args: argparse.Namespace) -> dict[str, Any]:
    recorder = Recorder()
    arm = FakeArm(args, recorder)

    async def submit(n: int) -> None:
        arm.submit(n)

    async def pump(seconds: float) -> None:
        arm.pump(seconds)

    try:
        return await Load(args, arm, recorder, submit, pump).run()
    finally:
        arm.close()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    started = time.time()
    try:
        runner = {"rhapsody": run_rhapsody, "raw": run_raw, "fake": run_fake}[args.arm]
        result = asyncio.run(runner(args))
    except Exception as exc:
        import traceback

        result = {"ok": False, "error": repr(exc), "traceback": traceback.format_exc()}
    result["config"] = dict(vars(args))
    result["provenance"] = provenance(args)
    result["started"] = started
    result["finished"] = time.time()
    with open(args.out, "w") as f:
        json.dump(result, f, indent=2)
    print(f"ok={result.get('ok')} -> {args.out}", flush=True)
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
