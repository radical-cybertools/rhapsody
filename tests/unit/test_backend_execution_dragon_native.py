"""DragonNativeExecutionBackend against a fake Dragon, so these tests run without a Dragon runtime.

The fake keeps the parts of Dragon's native API the backend uses: ``Process`` (a thread for a
Python target, a real ``/bin/sh`` subprocess for an executable), ``ProcessGroup``, ``Queue``,
``Policy``, ``Node``/``System`` and Global Services' ``multi_join``/``kill``. Pool workers run the
real worker loop of ``_dragon_native_worker`` in threads, with inline output capture off, since
that redirects the process's own file descriptors.

Real-runtime tests are at the end of the module; they need ``dragon python -m pytest``.
"""

import asyncio
import contextlib
import ctypes
import enum
import gc
import itertools
import logging
import os
import queue
import signal
import subprocess
import sys
import threading
import time
import types
import weakref
from dataclasses import dataclass
from dataclasses import field

import pytest

cloudpickle = pytest.importorskip("cloudpickle")

from rhapsody.api import Session  # noqa: E402
from rhapsody.api.errors import TaskExecutionError  # noqa: E402
from rhapsody.backends.discovery import BackendRegistry  # noqa: E402
from rhapsody.backends.execution import _dragon_native_worker as worker_module  # noqa: E402
from rhapsody.backends.execution import dragon_native  # noqa: E402
from rhapsody.backends.execution.dragon_native import DragonNativeExecutionBackend  # noqa: E402
from rhapsody.backends.execution.dragon_native import _group_by_core  # noqa: E402
from rhapsody.backends.execution.dragon_native import _split_cpus  # noqa: E402

# ============================================================================
# Fake Dragon
# ============================================================================


class FakePlacement(enum.IntEnum):
    LOCAL = -5
    ANYWHERE = -4
    HOST_NAME = -3
    HOST_ID = -2
    DEFAULT = -1


@dataclass
class FakePolicy:
    Placement = FakePlacement

    placement: int = FakePlacement.DEFAULT
    host_name: str = ""
    host_id: int = -1
    cpu_affinity: list = field(default_factory=list)
    gpu_affinity: list = field(default_factory=list)


class FakePMI(enum.Enum):
    CRAY = "cray"
    PMIX = "pmix"


HOSTS = {
    "n0": {"h_uid": 10, "cpus": [0, 1, 2, 3], "gpus": [0, 1]},
    "n1": {"h_uid": 11, "cpus": [4, 5, 6, 7], "gpus": []},
}

# Every fake queue, by id, so that one pickles as a handle to itself.
QUEUES: dict = {}


def queue_by_id(key):
    return QUEUES[key]


class FakeDragon:
    """One fake runtime: its processes, and classes bound to it."""

    def __init__(self):
        self.procs = {}
        self.started = []
        self.reaped = []
        self.groups = []
        self.puids = itertools.count(1000)
        self.lock = threading.Lock()
        # Requests to Global Services in flight from the client, the most at once, and the seconds
        # each one takes.
        self.in_flight = 0
        self.peak = 0
        self.latency = 0.0
        # Cleared, an executable that ended reports its exit only once it is set again.
        self.exits = threading.Event()
        self.exits.set()
        dragon = self

        @contextlib.contextmanager
        def request():
            with dragon.lock:
                dragon.in_flight += 1
                dragon.peak = max(dragon.peak, dragon.in_flight)
            try:
                if dragon.latency:
                    time.sleep(dragon.latency)
                yield
            finally:
                with dragon.lock:
                    dragon.in_flight -= 1

        class FakeNode:
            def __init__(self, ident):
                host = (
                    ident
                    if isinstance(ident, str)
                    else next(h for h, info in HOSTS.items() if info["h_uid"] == ident)
                )
                info = HOSTS[host]
                self.hostname = host
                self.h_uid = info["h_uid"]
                self.cpus = list(info["cpus"])
                self.gpus = list(info["gpus"]) or None
                self.num_cpus = info.get("num_cpus", len(info["cpus"]))

        class FakeSystem:
            nodes = [info["h_uid"] for info in HOSTS.values()]

        class FakeProcess:
            def __init__(
                self,
                target,
                args=None,
                kwargs=None,
                cwd=".",
                env=None,
                ident=None,
                stdin=None,
                stdout=None,
                stderr=None,
                policy=None,
                options=None,
            ):
                if ident is not None:
                    self.__dict__ = dragon.procs[ident].__dict__
                    return
                self.target, self.args, self.kwargs = target, tuple(args or ()), dict(kwargs or {})
                self.cwd, self.env, self.policy = cwd, env, policy
                self.stdout, self.stderr = stdout, stderr
                self.done = threading.Event()
                self.code = None
                self.popen = None
                self.puid = None

            @property
            def h_uid(self):
                host = getattr(self.policy, "host_name", "") or "n0"
                return HOSTS[host]["h_uid"]

            @property
            def host(self):
                return getattr(self.policy, "host_name", "") or "n0"

            def start(self):
                with request():
                    self._start()

            def _start(self):
                self.puid = next(dragon.puids)
                with dragon.lock:
                    dragon.procs[self.puid] = self
                    dragon.started.append(self)
                if callable(self.target):
                    threading.Thread(target=self._run_python, daemon=True).start()
                elif self.target == "/bin/sh" and self.args[1] in (
                    worker_module.REAP_SCRIPT,
                    worker_module.REAP_ALL_SCRIPT,
                ):
                    dragon.reaped.append((self.host, self.args[3], self.args[4]))
                    self._exit(0)
                else:
                    env = {**os.environ, **(self.env or {})}
                    out = subprocess.DEVNULL if self.stdout is not None else None
                    self.popen = subprocess.Popen(
                        [self.target, *self.args], env=env, cwd=self.cwd, stdout=out, stderr=out
                    )
                    threading.Thread(target=self._wait_exit, daemon=True).start()

            def _wait_exit(self):
                code = self.popen.wait()
                dragon.exits.wait()
                self._exit(code)

            def _run_python(self):
                try:
                    self.target(*self.args, **self.kwargs)
                    code = 0
                except BaseException:  # noqa: BLE001
                    code = 1
                self._exit(code)

            def _exit(self, code):
                if not self.done.is_set():
                    self.code = code
                    self.exited_at = time.monotonic()
                    self.done.set()

            def signal(self, sig):
                if self.popen is not None:
                    with_suppress(lambda: self.popen.send_signal(sig))
                else:
                    if self.target is worker_module.worker_main:
                        try:
                            self.args[1].put(None)  # let the worker thread end after its task
                        except Exception:  # noqa: BLE001 - a test broke the inbox; a kill still kills
                            pass
                    self._exit(-sig)

            def join(self, timeout=None):
                with request():
                    return self.code if self.done.wait(timeout) else None

            def kill(self):
                self.signal(signal.SIGKILL)

            def terminate(self):
                self.signal(signal.SIGTERM)

        class FakeProcessTemplate:
            DEVNULL = "DEVNULL"

            def __init__(self, target, **kwargs):
                self.target = target
                self.kwargs = kwargs

        class FakeProcessGroup:
            # Dragon raises either on a timeout, and its manager error at once when it fails.
            timeout_error: type = TimeoutError
            join_error: Exception | None = None

            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.templates = []
                self.members = []
                dragon.groups.append(self)

            def add_process(self, nproc, template):
                self.templates.append((nproc, template))

            def init(self):
                pass

            def start(self):
                for nproc, tmpl in self.templates:
                    for _ in range(nproc):
                        p = FakeProcess(tmpl.target, **tmpl.kwargs)
                        p.start()
                        self.members.append(p)

            @property
            def puids(self):
                return [p.puid for p in self.members]

            def join(self, timeout=None):
                if self.join_error is not None:
                    raise self.join_error
                deadline = None if timeout is None else time.monotonic() + timeout
                for p in self.members:
                    left = None if deadline is None else max(0.0, deadline - time.monotonic())
                    if p.join(left) is None:
                        raise self.timeout_error("timed out")

            @property
            def exit_status(self):
                return [(p.puid, p.code) for p in self.members]

            def close(self):
                pass

        class FakeQueue:
            def __init__(self, maxsize=100, block_size=None, policy=None):
                self.q = queue.Queue(maxsize)
                self.policy = policy
                self.destroyed = False
                QUEUES[id(self)] = self

            def __reduce__(self):
                # A Dragon queue pickles as a handle to the same queue, as the relay receives it.
                return (queue_by_id, (id(self),))

            def put(self, obj, block=True, timeout=None, flush=False):
                self.q.put(obj, block, timeout)

            def get(self, block=True, timeout=None):
                if not block:
                    return self.q.get_nowait()
                return self.q.get(timeout=timeout)

            def destroy(self):
                with request():
                    self.destroyed = True

        def multi_join(puids, timeout=None, join_all=False):
            # As in Dragon, None waits for good and 0 checks once.
            deadline = None if timeout is None else time.monotonic() + timeout
            with request():
                while True:
                    exited = [
                        (p, dragon.procs[p].code) for p in puids if dragon.procs[p].done.is_set()
                    ]
                    if (len(exited) == len(puids)) if join_all else exited:
                        return exited, {}
                    if deadline is not None and time.monotonic() >= deadline:
                        return None, {}
                    time.sleep(0.01)

        def process_kill(puid, sig=signal.SIGKILL, hide_stderr=False):
            with request():
                dragon.procs[puid].signal(sig)

        self.Node, self.System, self.Process = FakeNode, FakeSystem, FakeProcess
        self.ProcessTemplate, self.ProcessGroup, self.Queue = (
            FakeProcessTemplate,
            FakeProcessGroup,
            FakeQueue,
        )
        self.multi_join, self.process_kill = multi_join, process_kill

    def workers(self):
        return [p for p in self.started if p.target is worker_module.worker_main]


def with_suppress(fn):
    try:
        fn()
    except OSError:
        pass


@pytest.fixture
def dragon(monkeypatch):
    fake = FakeDragon()
    for name in ("Node", "System", "Process", "ProcessTemplate", "ProcessGroup", "Queue"):
        monkeypatch.setattr(dragon_native, name, getattr(fake, name))
    monkeypatch.setattr(dragon_native, "Policy", FakePolicy)
    facts = types.ModuleType("dragon.infrastructure.facts")
    facts.PMIBackend = FakePMI
    monkeypatch.setitem(sys.modules, "dragon.infrastructure.facts", facts)
    monkeypatch.setattr(dragon_native, "multi_join", fake.multi_join)
    monkeypatch.setattr(dragon_native, "process_kill", fake.process_kill)
    monkeypatch.setattr(dragon_native, "current_node", lambda: fake.Node("n0"))
    monkeypatch.setattr(dragon_native, "_WATCH_INTERVAL", 0.05)
    monkeypatch.setattr(dragon_native, "_read_siblings", lambda cpu: "")
    return fake


@pytest.fixture
async def backend(dragon, tmp_path):
    """A started backend with 2 workers per node and inline capture off."""
    be = DragonNativeExecutionBackend(workers_per_node=2, inline_stdio=False, kill_grace=0.5)
    be._work_dir = str(tmp_path)
    await be
    yield be
    await be.shutdown()


class Recorder:
    """Callback that records (uid, state, thread) and lets a test await a terminal state."""

    terminal = {"DONE", "FAILED", "CANCELED"}

    def __init__(self, backend):
        self.records = []
        self.events = {}
        backend.register_callback(self)

    def __call__(self, task, state):
        self.records.append((task["uid"], state, threading.current_thread()))
        if state in self.terminal:
            self.events.setdefault(task["uid"], asyncio.Event()).set()

    async def wait(self, uid, timeout=10.0):
        await asyncio.wait_for(self.events.setdefault(uid, asyncio.Event()).wait(), timeout)
        return [s for u, s, _ in self.records if u == uid and s in self.terminal]


_uids = itertools.count()


def fn_task(fn, *args, **extra):
    return {"uid": f"task.{next(_uids):06d}", "function": fn, "args": args, "kwargs": {}, **extra}


def exe_task(exe, *arguments, **extra):
    return {
        "uid": f"task.{next(_uids):06d}",
        "function": None,
        "executable": exe,
        "arguments": list(arguments),
        **extra,
    }


def on(host, **kw):
    return {
        "process_template": {
            "policy": FakePolicy(placement=FakePlacement.HOST_NAME, host_name=host, **kw)
        }
    }


GATE = threading.Event()


def blocked(_=None):
    """A task body that holds its worker until the test opens GATE."""
    GATE.wait(30)
    return "released"


@pytest.fixture(autouse=True)
def _gate():
    GATE.clear()
    yield
    GATE.set()


async def until(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


# ============================================================================
# Construction and the pool
# ============================================================================


def test_registered_under_its_own_name():
    """The backend is discovered as ``dragon_native``, beside ``dragon``."""
    assert BackendRegistry.get_backend_class("dragon_native") is DragonNativeExecutionBackend
    assert "dragon" in BackendRegistry.list_backends()


def test_constructor_without_dragon_raises(monkeypatch):
    monkeypatch.setattr(dragon_native, "Process", None)
    with pytest.raises(RuntimeError):
        DragonNativeExecutionBackend()


@pytest.mark.parametrize(
    "cores, n, expected",
    [
        ([(0,), (1,), (2,), (3,)], 2, [(0, 1), (2, 3)]),
        ([(0,), (1,), (2,), (3,), (4,)], 2, [(0, 1, 2), (3, 4)]),
        ([(0,), (1,)], 4, [(0,), (1,), (0,), (1,)]),
        ([], 2, [(), ()]),
        ([(0,), (1,)], 0, []),
        # Whole cores while there are enough: no two workers share one.
        ([(0, 4), (1, 5), (2, 6), (3, 7)], 4, [(0, 4), (1, 5), (2, 6), (3, 7)]),
        ([(0, 4), (1, 5), (2, 6), (3, 7)], 2, [(0, 4, 1, 5), (2, 6, 3, 7)]),
        ([(0, 4), (1, 5), (2, 6)], 2, [(0, 4, 1, 5), (2, 6)]),
        # More workers than cores: hardware threads, then one CPU each.
        ([(0, 2), (1, 3)], 3, [(0, 2), (1,), (3,)]),
        ([(0, 2), (1, 3)], 4, [(0,), (2,), (1,), (3,)]),
        ([(0, 2)], 3, [(0,), (2,), (0,)]),
    ],
)
def test_split_cpus(cores, n, expected):
    assert _split_cpus(cores, n) == expected


def test_group_by_core_pairs_hardware_threads_listed_apart(monkeypatch):
    """CPUs 0-3 and 256-259 are four cores twice over, so two workers get two cores each."""
    siblings = {c: f"{c},{c + 256}" for c in range(4)}
    siblings.update({c + 256: f"{c},{c + 256}" for c in range(4)})
    monkeypatch.setattr(dragon_native, "_read_siblings", siblings.__getitem__)
    cpus = [0, 1, 2, 3, 256, 257, 258, 259]
    cores = _group_by_core(cpus)
    assert cores == [(0, 256), (1, 257), (2, 258), (3, 259)]
    assert _split_cpus(cores, 2) == [(0, 256, 1, 257), (2, 258, 3, 259)]


def test_group_by_core_sorts_and_keeps_cpus_with_no_known_siblings_apart(monkeypatch):
    """Node.cpus comes from a set, so its order means nothing."""
    monkeypatch.setattr(dragon_native, "_read_siblings", lambda cpu: "")
    assert _group_by_core([3, 1, 2]) == [(1,), (2,), (3,)]


def test_read_siblings_of_a_cpu_the_node_does_not_have():
    assert dragon_native._read_siblings(10**6) == ""


def _smt_siblings(cpu: int) -> str:
    """Two-way SMT on the fake nodes: each core is a CPU and the same CPU plus 2."""
    low = cpu - 2 if cpu % 4 > 1 else cpu
    return f"{low},{low + 2}"


async def test_pool_is_sized_from_node_cpus_not_cpu_count(dragon, monkeypatch, tmp_path):
    """Without workers_per_node, each node gets one worker per core of the job, pinned to it."""
    monkeypatch.setattr(os, "cpu_count", lambda: 512)
    be = DragonNativeExecutionBackend(inline_stdio=False)
    await be
    try:
        assert be.num_workers == 8
        placed = sorted(
            (w.policy.host_name, tuple(w.policy.cpu_affinity)) for w in dragon.workers()
        )
        assert placed == [("n0", (c,)) for c in range(4)] + [("n1", (c,)) for c in range(4, 8)]
        assert be.topology() == [
            {"id": "n0", "cores": 4, "gpus": 2},
            {"id": "n1", "cores": 4, "gpus": 0},
        ]
    finally:
        await be.shutdown()


async def test_default_pool_is_one_worker_per_physical_core(dragon, monkeypatch):
    """A node of 4 CPUs on 2 cores gets 2 workers, and the process limit stays on CPUs."""
    monkeypatch.setattr(dragon_native, "_read_siblings", _smt_siblings)
    be = DragonNativeExecutionBackend(inline_stdio=False)
    await be
    try:
        assert be.num_workers == 4
        placed = sorted(
            (w.policy.host_name, tuple(w.policy.cpu_affinity)) for w in dragon.workers()
        )
        assert placed == [("n0", (0, 2)), ("n0", (1, 3)), ("n1", (4, 6)), ("n1", (5, 7))]
        assert be._max_process_ranks == 8
        assert be.topology()[0]["cores"] == 4
    finally:
        await be.shutdown()


async def test_default_pool_follows_the_jobs_cpus_not_the_machine(dragon, monkeypatch):
    """Sysfs lists the whole machine: only the job's CPUs of each core count."""
    monkeypatch.setitem(HOSTS, "n1", {"h_uid": 11, "cpus": [4, 5], "gpus": []})
    monkeypatch.setattr(dragon_native, "_read_siblings", _smt_siblings)
    be = DragonNativeExecutionBackend(inline_stdio=False)
    await be
    try:
        placed = sorted(
            (w.policy.host_name, tuple(w.policy.cpu_affinity)) for w in dragon.workers()
        )
        assert placed == [("n0", (0, 2)), ("n0", (1, 3)), ("n1", (4,)), ("n1", (5,))]
    finally:
        await be.shutdown()


@pytest.mark.parametrize(
    "workers, expected",
    [
        (1, [(0, 2, 1, 3)]),
        (3, [(0, 2), (1,), (3,)]),
        (4, [(0,), (2,), (1,), (3,)]),
    ],
)
async def test_workers_per_node_wins_over_the_core_count(dragon, monkeypatch, workers, expected):
    """An explicit pool may be smaller or larger than the core count, here 2 cores on n0."""
    monkeypatch.setattr(dragon_native, "_read_siblings", _smt_siblings)
    be = DragonNativeExecutionBackend(workers_per_node=workers, inline_stdio=False)
    await be
    try:
        placed = [
            tuple(w.policy.cpu_affinity) for w in dragon.workers() if w.policy.host_name == "n0"
        ]
        assert sorted(placed) == sorted(expected)
    finally:
        await be.shutdown()


async def test_default_pool_on_a_node_with_no_cpu_list(dragon, monkeypatch):
    """With no CPU list there are no cores to count: one unpinned worker per reported CPU."""
    monkeypatch.setitem(HOSTS, "n1", {"h_uid": 11, "cpus": [], "num_cpus": 3, "gpus": []})
    be = DragonNativeExecutionBackend(inline_stdio=False)
    await be
    try:
        on_n1 = [w for w in dragon.workers() if w.policy.host_name == "n1"]
        assert len(on_n1) == 3
        assert not any(w.policy.cpu_affinity for w in on_n1)
    finally:
        await be.shutdown()


async def test_hosts_keep_the_pool_and_unplaced_tasks_on_those_nodes(dragon, tmp_path):
    """A client on n0 that passes hosts=["n1"] starts workers on n1 only, and runs there."""
    be = DragonNativeExecutionBackend(workers_per_node=2, inline_stdio=False, hosts=["n1"])
    be._work_dir = str(tmp_path)
    await be
    try:
        assert {w.policy.host_name for w in dragon.workers()} == {"n1"}
        assert be.num_workers == 2
        assert [t["id"] for t in be.topology()] == ["n1"]
        assert be._results.policy.host_name == "n0"  # results still come back to the client
        rec = Recorder(be)
        held = [fn_task(blocked) for _ in range(2)]
        await be.submit_tasks(held)
        assert [be._tasks[t["uid"]].worker.host for t in held] == ["n1", "n1"]
        GATE.set()
        tasks = [fn_task(square, i) for i in range(3)]
        await be.submit_tasks(tasks)
        for task in held + tasks:
            assert await rec.wait(task["uid"]) == ["DONE"]
        assert [t["return_value"] for t in tasks] == [0, 1, 4]
    finally:
        await be.shutdown()


async def test_hosts_local_keep_the_pool_on_the_clients_node(dragon, tmp_path):
    """A client on n0 with hosts="local" starts workers on n0 only: "local" is its node."""
    be = DragonNativeExecutionBackend(workers_per_node=2, inline_stdio=False, hosts="local")
    be._work_dir = str(tmp_path)
    await be
    try:
        assert {w.policy.host_name for w in dragon.workers()} == {"n0"}
        assert be.num_workers == 2
        assert [t["id"] for t in be.topology()] == ["n0"]
        assert be.build_task(exe_task("true")).proc.policy.host_name == "n0"
    finally:
        await be.shutdown()


async def test_an_unknown_host_gets_dragons_name_for_it(dragon, monkeypatch):
    """The client's own hostname, as the OS spells it, and a node's long name point to the names
    Dragon uses, and to hosts="local"."""
    monkeypatch.setattr(dragon_native.socket, "gethostname", lambda: "laptop.example.org")
    be = DragonNativeExecutionBackend(inline_stdio=False, hosts=["laptop", "n1.cluster", "n9"])
    with pytest.raises(ValueError) as error:
        await be
    message = str(error.value)
    assert "hosts ['laptop', 'n1.cluster', 'n9'] are not Dragon nodes; nodes: ['n0', 'n1']" in (
        message
    )
    assert "{'laptop': 'n0', 'n1.cluster': 'n1'}" in message
    assert 'hosts="local"' in message
    assert not dragon.workers()


async def test_hosts_with_the_clients_node_put_it_first(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1", "n0"])
    be._work_dir = str(tmp_path)
    await be
    try:
        assert be._host_order == ["n0", "n1"]
    finally:
        await be.shutdown()


async def test_a_placement_outside_hosts_fails_only_its_task(dragon, tmp_path):
    """With hosts=["n0"], n1 is not one of the backend's nodes: a task placed there fails."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n0"])
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        bad = fn_task(square, 3, task_backend_specific_kwargs=on("n1"))
        good = fn_task(square, 2)
        await be.submit_tasks([bad, good])
        assert [s for u, s, _ in rec.records if u == bad["uid"]] == ["FAILED"]
        assert "not one of this backend's hosts" in str(bad["exception"])
        assert await rec.wait(good["uid"]) == ["DONE"]
    finally:
        await be.shutdown()


async def test_hosts_keep_unplaced_process_tasks_on_those_nodes(dragon, tmp_path):
    """Process and group tasks with no placement go to the backend's hosts in turn, the client's
    first; a placed one keeps its own host."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1", "n0"])
    be._work_dir = str(tmp_path)
    await be
    try:
        process = {"process_template": {}}
        recs = [
            be.build_task(fn_task(square, 2, task_backend_specific_kwargs=process)),
            be.build_task(exe_task("true")),
            be.build_task(
                fn_task(
                    square, 3, task_backend_specific_kwargs={"process_template": {"cwd": "/tmp"}}
                )
            ),
        ]
        assert [r.kind for r in recs] == ["process"] * 3
        assert [r.proc.policy.host_name for r in recs] == ["n0", "n1", "n0"]
        group = be.build_task(
            exe_task("true", task_backend_specific_kwargs={"process_templates": [(2, {}), (1, {})]})
        )
        # the 2-rank template in blocks over both hosts, from the next one; the 1-rank one whole
        assert [(n, t.kwargs["policy"].host_name) for n, t in group.templates] == [
            (1, "n1"),
            (1, "n0"),
            (1, "n0"),
        ]
        assert group.ranks == 3
        placed = {"process_template": {"cwd": "/tmp", **on("n1")["process_template"]}}
        rec = be.build_task(fn_task(square, 4, task_backend_specific_kwargs=placed))
        assert rec.proc.policy.host_name == "n1"
    finally:
        await be.shutdown()


async def test_hosts_of_one_node_keep_every_process_task_there(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1"])
    be._work_dir = str(tmp_path)
    await be
    try:
        assert be.build_task(exe_task("true")).proc.policy.host_name == "n1"
        rec = Recorder(be)
        task = exe_task("true")
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        # the relay stays on the client's node; the workers and the task's process run on n1
        assert {p.host for p in dragon.started if p.target is not worker_module.relay_main} == {
            "n1"
        }
    finally:
        await be.shutdown()


async def test_without_hosts_an_unplaced_process_task_is_dragons_to_place(backend):
    rec = backend.build_task(exe_task("true"))
    assert rec.proc.policy is None


async def test_an_unknown_host_fails_the_start(dragon):
    be = DragonNativeExecutionBackend(inline_stdio=False, hosts=["n0", "nowhere"])
    with pytest.raises(ValueError, match="nowhere"):
        await be
    assert not dragon.workers()


@pytest.mark.parametrize("hosts", ["n0", [], (h for h in []), [""], ["n0", 1]])
def test_hosts_must_be_a_non_empty_list(dragon, hosts):
    with pytest.raises(ValueError, match="hosts"):
        DragonNativeExecutionBackend(hosts=hosts)


def test_hosts_drop_repeats_and_take_any_iterable(dragon):
    assert DragonNativeExecutionBackend(hosts=("n1", "n0", "n1"))._hosts == ["n1", "n0"]


async def test_hosts_give_a_node_to_a_policy_that_names_none(dragon, tmp_path):
    """With hosts=["n1"], a policy with only CPU affinity, or LOCAL or ANYWHERE placement, which
    Dragon would place anywhere, goes to n1 and keeps its CPU affinity."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1"])
    be._work_dir = str(tmp_path)
    await be
    try:
        for policy in (
            FakePolicy(cpu_affinity=[4]),
            FakePolicy(placement=FakePlacement.LOCAL, cpu_affinity=[5]),
            FakePolicy(placement=FakePlacement.ANYWHERE),
        ):
            given = be.build_task(
                exe_task(
                    "true", task_backend_specific_kwargs={"process_template": {"policy": policy}}
                )
            ).proc.policy
            assert (given.placement, given.host_name) == (FakePlacement.HOST_NAME, "n1")
            assert given.cpu_affinity == policy.cpu_affinity
        assert policy.placement == FakePlacement.ANYWHERE  # the task's own policy is not changed
        rec = Recorder(be)
        task = fn_task(
            square,
            5,
            task_backend_specific_kwargs={
                "process_template": {"policy": FakePolicy(cpu_affinity=[4])}
            },
        )
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        assert task["return_value"] == 25
        assert {p.host for p in dragon.started if p.target is not worker_module.relay_main} == {
            "n1"
        }
    finally:
        await be.shutdown()


async def test_hosts_send_a_gpu_policy_that_names_no_node_to_a_host_with_those_gpus(
    dragon, tmp_path
):
    """Only n0 has GPUs: with hosts=["n0", "n1"], GPU tasks go to n0 every time, in turn or not."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n0", "n1"])
    be._work_dir = str(tmp_path)
    await be
    try:
        gpu = {"process_template": {"policy": FakePolicy(gpu_affinity=[1])}}
        given = [
            be.build_task(exe_task("true", task_backend_specific_kwargs=gpu)) for _ in range(2)
        ]
        assert [(r.proc.policy.host_name, r.proc.policy.gpu_affinity) for r in given] == [
            ("n0", [1]),
            ("n0", [1]),
        ]
        group = be.build_task(
            exe_task(
                "true",
                task_backend_specific_kwargs={"process_templates": [(2, gpu["process_template"])]},
            )
        )
        assert [(n, t.kwargs["policy"].host_name) for n, t in group.templates] == [(2, "n0")]
    finally:
        await be.shutdown()


async def test_hosts_refuse_gpus_found_only_on_another_node(dragon, tmp_path):
    """With hosts=["n1"], n0's GPUs are not the backend's: a task that asks for them fails."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1"])
    be._work_dir = str(tmp_path)
    await be
    try:
        gpu = {"process_template": {"policy": FakePolicy(gpu_affinity=[0])}}
        with pytest.raises(ValueError, match="GPUs"):
            be.build_task(fn_task(square, 1, task_backend_specific_kwargs=gpu))
        with pytest.raises(ValueError, match="GPUs"):
            be.build_task(exe_task("true", task_backend_specific_kwargs=gpu))
    finally:
        await be.shutdown()


async def test_hosts_check_placements_by_host_id_and_name(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1"])
    be._work_dir = str(tmp_path)
    await be
    try:

        def by_id(h_uid):
            policy = FakePolicy(placement=FakePlacement.HOST_ID, host_id=h_uid)
            return exe_task(
                "true", task_backend_specific_kwargs={"process_template": {"policy": policy}}
            )

        assert be.build_task(by_id(11)).proc.policy.host_id == 11
        with pytest.raises(ValueError, match="host id 10 is not one of this backend's hosts"):
            be.build_task(by_id(10))
        with pytest.raises(ValueError, match="host id 99 is not a Dragon node"):
            be.build_task(by_id(99))
        with pytest.raises(ValueError, match="'n0' is not one of this backend's hosts"):
            be.build_task(exe_task("true", task_backend_specific_kwargs=on("n0")))
        with pytest.raises(ValueError, match="'nowhere' is not a Dragon node"):
            be.build_task(exe_task("true", task_backend_specific_kwargs=on("nowhere")))
    finally:
        await be.shutdown()


async def test_hosts_spread_a_group_templates_ranks_in_blocks(dragon, tmp_path):
    """8 ranks over 2 hosts are 4 on each; 5 are 3 and 2, from the next host; a placed template
    stays whole; CPU affinity is kept; max_process_ranks counts the hosts' CPUs only."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n0", "n1"])
    be._work_dir = str(tmp_path)
    await be
    try:

        def group(*templates):
            rec = be.build_task(
                exe_task(
                    "true", task_backend_specific_kwargs={"process_templates": list(templates)}
                )
            )
            return [(n, t.kwargs["policy"].host_name) for n, t in rec.templates], rec

        assert group((8, {}))[0] == [(4, "n0"), (4, "n1")]
        assert group((5, {}))[0] == [(3, "n1"), (2, "n0")]
        assert group((3, on("n1")["process_template"]))[0] == [(3, "n1")]  # takes no turn
        blocks, rec = group((2, {"policy": FakePolicy(cpu_affinity=[0])}))
        assert blocks == [(1, "n0"), (1, "n1")]
        assert [t.kwargs["policy"].cpu_affinity for _, t in rec.templates] == [[0], [0]]
        assert rec.ranks == 2
    finally:
        await be.shutdown()
    one = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, hosts=["n1"])
    await one
    try:
        assert one._max_process_ranks == 4
    finally:
        await one.shutdown()


async def test_each_inbox_is_on_its_workers_node_and_results_on_the_clients(backend):
    """Inbox queues sit on their worker's node; the result queue sits on the client's node."""
    for w in backend._workers.values():
        assert w.inbox.policy.host_name == w.host
    assert backend._results.policy.host_name == "n0"


# ============================================================================
# Function tasks in the pool
# ============================================================================


def square(x):
    return x * x


async def asquare(x):
    await asyncio.sleep(0)
    return x * x


def boom():
    raise ValueError("boom-from-task")


async def test_sync_and_async_functions_return_their_values(backend):
    rec = Recorder(backend)
    tasks = [fn_task(square, 7), fn_task(asquare, 8)]
    await backend.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [t["return_value"] for t in tasks] == [49, 64]


async def test_states_are_delivered_on_the_event_loop_thread(backend):
    """RUNNING and DONE both reach the callback on the loop's thread, never a backend thread."""
    rec = Recorder(backend)
    task = fn_task(square, 3)
    await backend.submit_tasks([task])
    await rec.wait(task["uid"])
    assert [s for _, s, _ in rec.records] == ["RUNNING", "DONE"]
    assert {t for _, _, t in rec.records} == {threading.current_thread()}


async def test_failing_function_reports_exception_and_traceback(backend):
    rec = Recorder(backend)
    task = fn_task(boom)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert isinstance(task["exception"], ValueError)
    assert "boom-from-task" in task["stderr"] and "Traceback" in task["stderr"]


def record_states(backend):
    """Register a callback that records (task, state) in order, keeping the task itself."""
    seen = []
    backend.register_callback(lambda task, state: seen.append((task, state)))
    return seen


async def test_a_repeat_of_an_unfinished_uid_joins_the_task(backend):
    """A repeat neither runs nor fails: it gets the first task's states and result.

    It used to fail with "has not finished", once replacing the first was fixed. Through a Session,
    which keeps one future per uid, that failed the first task's future.
    """
    seen = record_states(backend)
    first = fn_task(blocked)
    second = dict(fn_task(square, 2), uid=first["uid"])
    third = dict(fn_task(square, 3), uid=first["uid"])
    await backend.submit_tasks([first, second])
    await backend.submit_tasks([third, first])  # the same description again adds nothing
    assert len(backend._tasks) == 1
    GATE.set()
    await until(lambda: len(seen) == 6)
    tasks = (first, second, third)
    order = [(next(i for i, t in enumerate(tasks) if t is task), s) for task, s in seen]
    assert order[:3] == [(0, "RUNNING"), (1, "RUNNING"), (2, "RUNNING")]
    assert order[3:] == [(0, "DONE"), (1, "DONE"), (2, "DONE")]  # the first task's future first
    assert [t["return_value"] for t in tasks] == ["released"] * 3
    again = dict(fn_task(square, 4), uid=first["uid"])
    await backend.submit_tasks([again])
    await until(lambda: "return_value" in again)
    assert again["return_value"] == 16  # once the task has ended, its uid runs again


async def test_cancelling_a_task_cancels_its_repeats(backend):
    seen = record_states(backend)
    first = fn_task(blocked)
    repeat = dict(fn_task(square, 2), uid=first["uid"])
    await backend.submit_tasks([first, repeat])
    assert await backend.cancel_task(first["uid"]) is True
    assert [(t is first, s) for t, s in seen] == [
        (True, "RUNNING"),
        (False, "RUNNING"),
        (True, "CANCELED"),
        (False, "CANCELED"),
    ]


async def test_in_a_session_a_repeat_leaves_the_first_tasks_future_alone(backend, tmp_path):
    """A repeat while the first task runs, as an agent's tool call sent again on resume."""
    session = Session(backends=[backend], work_dir=str(tmp_path))
    first = fn_task(blocked)
    (future,) = await session.submit_tasks([first])
    await session.submit_tasks([dict(fn_task(square, 2), uid=first["uid"])])
    await asyncio.sleep(0.1)
    assert not future.done()
    GATE.set()
    assert await asyncio.wait_for(future, 10) is first
    assert first["return_value"] == "released"


async def test_a_function_whose_pickle_is_over_a_megabyte_runs(backend):
    """Its message is pickled another way, through a file: pickle.dumps copied it slowly."""
    rec = Recorder(backend)
    blob = b"x" * (2 << 20)

    def size(n):
        return len(blob) + n

    tasks = [fn_task(size, n) for n in range(3)]
    await backend.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [t["return_value"] for t in tasks] == [len(blob) + n for n in range(3)]


async def test_unpicklable_result_fails_only_its_task(backend):
    rec = Recorder(backend)
    bad, good = fn_task(lambda: threading.Lock()), fn_task(square, 2)
    await backend.submit_tasks([bad, good])
    assert await rec.wait(bad["uid"]) == ["FAILED"]
    assert await rec.wait(good["uid"]) == ["DONE"]
    assert "cannot pickle" in str(bad["exception"])


class TwoArgError(Exception):
    """Pickles fine, then raises on load: unpickling calls it with one argument."""

    def __init__(self, path, code):
        super().__init__(f"{path}: {code}")


def raises_two_arg_error():
    raise TwoArgError("/tmp/x", 3)


def _cannot_rebuild():
    raise RuntimeError("cannot rebuild on the client")


class NoLoad:
    def __reduce__(self):
        return (_cannot_rebuild, ())


def returns_no_load():
    return NoLoad()


async def test_result_the_client_cannot_load_fails_only_its_task(backend):
    """Each such task used to hang and strand its worker, until the whole pool was gone."""
    rec = Recorder(backend)
    bad = [fn_task(raises_two_arg_error) for _ in range(2)] + [fn_task(returns_no_load)]
    bad += [fn_task(raises_two_arg_error)]
    good = fn_task(square, 2)
    await backend.submit_tasks([*bad, good])
    for task in bad:
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert "cannot unpickle the task's result" in str(task["exception"])
    assert await rec.wait(good["uid"]) == ["DONE"]
    assert "TwoArgError" in bad[0]["stderr"]


async def test_process_function_result_the_client_cannot_load_fails_at_once(backend):
    rec = Recorder(backend)
    task = fn_task(raises_two_arg_error, task_backend_specific_kwargs={"process_template": {}})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert "cannot unpickle the task's result" in str(task["exception"])


async def test_function_a_worker_cannot_load_fails_only_its_task(backend):
    rec = Recorder(backend)
    bad, good = fn_task(NoLoad()), fn_task(square, 2)
    await backend.submit_tasks([bad, good])
    assert await rec.wait(bad["uid"]) == ["FAILED"]
    assert "cannot rebuild" in str(bad["exception"])
    assert await rec.wait(good["uid"]) == ["DONE"]


def make_scaler(factor):
    def scale(x):
        return x * factor[0]

    return scale


def dumps_of(monkeypatch, fn):
    """Record the objects cloudpickle pickles that are ``fn`` or hold it at their top level."""
    found = []
    dump = cloudpickle.CloudPickler.dump

    def recording_dump(self, obj):
        if obj is fn or (isinstance(obj, tuple) and any(item is fn for item in obj)):
            found.append(obj)
        return dump(self, obj)

    monkeypatch.setattr(cloudpickle.CloudPickler, "dump", recording_dump)
    return found


async def test_a_function_shared_by_many_tasks_is_pickled_once(backend, monkeypatch):
    """Each task pickled its function by value again: for a closure, cloudpickle scans every loaded
    module, about a millisecond a task in a process with a few thousand of them. Now twice: a pickle
    is kept once the next one comes out the same."""
    rec = Recorder(backend)
    scale = make_scaler([3])
    pickled = dumps_of(monkeypatch, scale)
    tasks = [fn_task(scale, i) for i in range(20)]
    await backend.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [t["return_value"] for t in tasks] == [3 * i for i in range(20)]
    assert len(pickled) == 2


async def test_a_task_runs_its_function_as_it_was_when_submitted(backend):
    rec = Recorder(backend)
    factor = [2]
    scale = make_scaler(factor)
    first = fn_task(scale, 5)
    await backend.submit_tasks([first])
    factor[0] = 3
    second = fn_task(scale, 5)
    await backend.submit_tasks([second])
    for task in (first, second):
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert (first["return_value"], second["return_value"]) == (10, 15)


def make_box_writer():
    box = []

    def put(given, x):
        box.append(x)
        return given is box, list(box)

    return put, box


async def test_an_argument_the_function_also_holds_stays_one_object(backend):
    """The function and its arguments still unpickle as from one pickle."""
    rec = Recorder(backend)
    put, box = make_box_writer()
    tasks = [fn_task(put, box, 1), fn_task(put, box, 2)]  # the second from the kept pickle
    await backend.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [t["return_value"] for t in tasks] == [(True, [1]), (True, [2])]


def slow_builds(monkeypatch, backend, seconds=0.002):
    """Make each task take ``seconds`` to build; return the uids built so far."""
    built = []
    build = backend.build_task

    def slow_build(task):
        time.sleep(seconds)
        built.append(task["uid"])
        return build(task)

    monkeypatch.setattr(backend, "build_task", slow_build)
    return built


async def test_a_long_submit_lets_the_event_loop_run(backend, monkeypatch):
    """A batch was built in one go: a generation of a few thousand tasks held the loop for
    seconds, and every other coroutine of the process with it."""
    rec = Recorder(backend)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(100)]
    seen = []

    async def watch():
        while len(built) < len(tasks):
            seen.append(len(built))
            await asyncio.sleep(0)

    watcher = asyncio.create_task(watch())
    await backend.submit_tasks(tasks)
    await watcher
    assert any(0 < n < len(tasks) for n in seen)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]


async def test_cancelling_a_task_a_submit_has_not_reached_yet(backend, monkeypatch):
    seen = record_states(backend)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(100)]
    last = tasks[-1]
    repeat = dict(fn_task(square, 0), uid=last["uid"])
    submit = asyncio.create_task(backend.submit_tasks([*tasks, repeat]))
    await until(lambda: 0 < len(built) < len(tasks))
    assert await backend.cancel_task(last["uid"]) is True
    await submit
    assert last["uid"] not in built
    assert [s for t, s in seen if t is last] == ["CANCELED"]
    assert [s for t, s in seen if t is repeat] == ["CANCELED"]
    await until(lambda: sum(s == "DONE" for _, s in seen) == len(tasks) - 1)
    assert await backend.cancel_task(last["uid"]) is False


async def test_shutdown_during_a_long_submit_cancels_what_it_has_not_built(backend, monkeypatch):
    seen = record_states(backend)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(blocked) for _ in range(100)]
    submit = asyncio.create_task(backend.submit_tasks(tasks))
    await until(lambda: 0 < len(built) < len(tasks))
    await backend.shutdown()
    await submit
    GATE.set()
    assert len(built) < len(tasks)
    for task in tasks:
        states = [s for t, s in seen if t is task]
        if task["uid"] in built:
            assert states[0] == "RUNNING" and states[-1] in ("CANCELED", "DONE")
        else:
            assert states == ["CANCELED"]


async def test_cancelling_a_task_not_reached_runs_the_callback_without_the_lock(
    backend, monkeypatch
):
    """The backend's threads wait on that lock: a callback must never run while it is held."""
    held = []
    backend.register_callback(lambda task, state: held.append((state, backend._lock._is_owned())))
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(100)]
    submit = asyncio.create_task(backend.submit_tasks(tasks))
    await until(lambda: 0 < len(built) < len(tasks))
    assert await backend.cancel_task(tasks[-1]["uid"]) is True
    await submit
    assert ("CANCELED", False) in held
    assert all(not owned for _, owned in held)


async def test_a_submit_that_fails_midway_reports_no_state_for_what_it_did_not_reach(
    backend, monkeypatch
):
    """As before the batch let the loop run: the caller fails the batch's tasks with the error
    (AsyncFlow does); a CANCELED of its own would give those tasks a second final state."""
    seen = record_states(backend)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(100)]
    submit_one = backend._submit_one

    def failing(task):
        if task is tasks[60]:
            raise RuntimeError("routing failed")
        submit_one(task)

    monkeypatch.setattr(backend, "_submit_one", failing)
    with pytest.raises(RuntimeError, match="routing failed"):
        await backend.submit_tasks(tasks)
    assert 0 < len(built) < len(tasks)
    assert not [s for t, s in seen if s == "CANCELED"]
    assert backend._unbuilt == []


async def test_a_long_submit_takes_any_iterable(backend, monkeypatch):
    rec = Recorder(backend)
    slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(30)]
    await backend.submit_tasks(task for task in tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]


async def test_cancelling_a_long_submit_cancels_what_it_has_not_built(backend, monkeypatch):
    seen = record_states(backend)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(100)]
    submit = asyncio.create_task(backend.submit_tasks(tasks))
    await until(lambda: 0 < len(built) < len(tasks))
    submit.cancel()
    with pytest.raises(asyncio.CancelledError):
        await submit
    for task in tasks:
        states = [s for t, s in seen if t is task]
        if task["uid"] in built:
            await until(lambda task=task: [s for t, s in seen if t is task][-1] == "DONE")
        else:
            assert states == ["CANCELED"]


async def test_a_task_listed_twice_and_cancelled_before_it_is_built_is_cancelled_once(
    backend, monkeypatch
):
    """As before the batch let the loop run, the second listing of one task adds nothing."""
    seen = record_states(backend)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(square, i) for i in range(100)]
    twice = tasks[-1]
    submit = asyncio.create_task(backend.submit_tasks([*tasks, twice]))
    await until(lambda: 0 < len(built) < len(tasks))
    assert await backend.cancel_task(twice["uid"]) is True
    await submit
    assert [s for t, s in seen if t is twice] == ["CANCELED"]


async def test_a_callback_that_raises_does_not_stop_the_other_cancels(backend, monkeypatch):
    """At shutdown, the tasks a submit has not reached are cancelled one by one: a callback that
    raised skipped the rest, and replaced how the submit ended."""
    seen = []

    def raising_once(task, state):
        seen.append((task, state))
        if state == "CANCELED" and sum(s == "CANCELED" for _, s in seen) == 1:
            raise RuntimeError("callback failed")

    backend.register_callback(raising_once)
    built = slow_builds(monkeypatch, backend)
    tasks = [fn_task(blocked) for _ in range(100)]
    submit = asyncio.create_task(backend.submit_tasks(tasks))
    await until(lambda: 0 < len(built) < len(tasks))
    await backend.shutdown()
    await submit  # ends as it would have: no error of the callback's
    GATE.set()
    unbuilt = [t for t in tasks if t["uid"] not in built]
    assert unbuilt
    for task in unbuilt:
        assert [s for t, s in seen if t is task] == ["CANCELED"]


async def test_a_large_batch_of_results_is_delivered_in_slices(backend, monkeypatch):
    """Every result the relay had sent was handed to the callback in one loop callback."""
    delivered = []

    def slow_callback(task, state):
        time.sleep(0.002)
        delivered.append(task["uid"])

    backend.register_callback(slow_callback)
    tasks = [fn_task(square, i) for i in range(100)]
    changes = []
    for task in tasks:
        rec = types.SimpleNamespace(uid=task["uid"], desc=task, repeats=[])
        changes.append((rec, "DONE", {"return_value": 0}))
    backend._emit_all(changes)
    backend._flush_outbox()
    assert 0 < len(delivered) < len(tasks)
    await until(lambda: len(delivered) == len(tasks))
    assert delivered == [t["uid"] for t in tasks]


class CallbackExit(BaseException):
    """Not an Exception, as a CancelledError is not: the loop reports it and goes on."""


async def test_a_callback_that_raises_a_base_exception_does_not_hold_later_results(backend):
    """The flush stayed marked as scheduled when none was: no later state reached the callback
    until shutdown."""
    loop = asyncio.get_running_loop()
    errors = []
    loop.set_exception_handler(lambda loop, context: errors.append(context.get("exception")))
    tasks = [fn_task(square, i) for i in range(4)]
    delivered = []

    def callback(task, state):
        if task is tasks[0]:
            raise CallbackExit()
        delivered.append(task["uid"])

    backend.register_callback(callback)
    changes = [
        (types.SimpleNamespace(uid=t["uid"], desc=t, repeats=[]), "DONE", {"return_value": 0})
        for t in tasks
    ]
    try:
        backend._emit_all(changes[:2])
        await until(lambda: errors)
        backend._emit_all(changes[2:])
        await until(lambda: len(delivered) == 3)
    finally:
        loop.set_exception_handler(None)
    assert delivered == [t["uid"] for t in tasks[1:]]
    assert isinstance(errors[0], CallbackExit)


def calls_sys_exit():
    sys.exit(3)


async def test_sys_exit_comes_back_as_an_error_that_cannot_end_the_client(backend):
    """A SystemExit set on the task would be raised in the client when it awaits the task."""
    rec = Recorder(backend)
    task = fn_task(calls_sys_exit)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert type(task["exception"]) is RuntimeError
    assert "SystemExit(3)" in str(task["exception"])


async def test_bad_message_does_not_end_delivery(backend):
    rec = Recorder(backend)
    backend._results.put(cloudpickle.dumps((worker_module.DONE, "too short")))
    backend._results.put(b"not a pickle")
    task = fn_task(square, 2)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]


async def test_placed_function_runs_on_a_worker_of_that_host(backend, dragon):
    """A placement, or a policy-only process template, sends a function to that host's pool."""
    rec = Recorder(backend)
    placement = {"node_id": "n1", "host": "n1", "cores": 1, "gpu_ids": []}
    by_placement = fn_task(blocked, placement=placement)
    by_policy = fn_task(blocked, task_backend_specific_kwargs=on("n1"))
    await backend.submit_tasks([by_placement, by_policy])
    hosts = {backend._tasks[t["uid"]].worker.host for t in (by_placement, by_policy)}
    assert hosts == {"n1"}
    pool = (worker_module.worker_main, worker_module.relay_main)
    assert all(p.target in pool for p in dragon.started)
    GATE.set()
    for task in (by_placement, by_policy):
        assert await rec.wait(task["uid"]) == ["DONE"]


async def test_unplaced_functions_fill_the_clients_node_first(backend):
    rec = Recorder(backend)
    tasks = [fn_task(blocked) for _ in range(3)]
    await backend.submit_tasks(tasks)
    hosts = [backend._tasks[t["uid"]].worker.host for t in tasks]
    assert hosts == ["n0", "n0", "n1"]
    GATE.set()
    for task in tasks:
        await rec.wait(task["uid"])


async def test_tasks_wait_for_a_free_worker_of_their_host(backend):
    """With both n1 workers busy, a third n1 task waits instead of going to n0."""
    rec = Recorder(backend)
    tasks = [fn_task(blocked, placement={"host": "n1"}) for _ in range(3)]
    await backend.submit_tasks(tasks)
    assert backend._tasks[tasks[2]["uid"]].state == "queued"
    GATE.set()
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]


@pytest.mark.parametrize(
    "placement, host",
    [
        ({"node_id": "n1", "host": "n1", "cores": 1, "gpu_ids": []}, "n1"),
        ({"node_id": "n1", "host": None, "cores": 1, "gpu_ids": []}, "n1"),
        ({"node_id": None, "host": None, "cores": 1, "gpu_ids": []}, None),
    ],
    ids=["host", "node_id-only", "unnamed-node"],
)
async def test_placement_names_its_host_by_host_else_node_id(backend, placement, host):
    """ResourcePolicy's keys: a node without a name leaves the task unplaced."""
    rec = Recorder(backend)
    task = fn_task(square, 3, placement=placement)
    record = backend.build_task(task)
    assert record.key == (host, ())
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    assert task["return_value"] == 9


async def test_gpu_task_starts_a_worker_for_its_gpu_set(backend, dragon):
    rec = Recorder(backend)
    placement = {"node_id": "n0", "host": "n0", "cores": 1, "gpu_ids": [1]}
    task = fn_task(square, 4, placement=placement)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    gpu_workers = [w for w in dragon.workers() if w.policy.gpu_affinity]
    assert [(w.policy.host_name, w.policy.gpu_affinity) for w in gpu_workers] == [("n0", [1])]
    again = fn_task(square, 5, placement=placement)
    await backend.submit_tasks([again])
    assert await rec.wait(again["uid"]) == ["DONE"]
    assert len([w for w in dragon.workers() if w.policy.gpu_affinity]) == 1


@pytest.mark.parametrize(
    "extra, match",
    [
        ({"placement": {"host": "no-such-host"}}, "not a Dragon node"),
        ({"placement": {"node_id": "n1", "host": "n1", "cores": 1, "gpu_ids": [0]}}, "GPUs"),
        ({"task_backend_specific_kwargs": on("nowhere")}, "not a Dragon node"),
        (
            {
                "task_backend_specific_kwargs": {
                    "process_template": {
                        "policy": FakePolicy(placement=FakePlacement.HOST_NAME, host_name="nowhere")
                    },
                    "timeout": 5,
                }
            },
            "not a Dragon node",
        ),
        ({"task_backend_specific_kwargs": {"timeout": 0}}, "timeout"),
        ({"task_backend_specific_kwargs": {"process_templates": []}}, "no processes"),
        ({"task_backend_specific_kwargs": {"process_templates": [(0, {})]}}, "asks for 0"),
        (
            {"task_backend_specific_kwargs": {"process_templates": [(2, {}), (-1, {})]}},
            "asks for -1",
        ),
    ],
)
async def test_bad_placement_fails_only_its_task_before_dragon_sees_it(
    backend, dragon, extra, match
):
    """Dragon aborts the whole runtime on an unknown host, so the backend must check first."""
    rec = Recorder(backend)
    bad, good = fn_task(square, 1, **extra), fn_task(square, 2)
    started = len(dragon.started)
    await backend.submit_tasks([bad, good])
    assert [s for u, s, _ in rec.records if u == bad["uid"]] == ["FAILED"]
    assert match in str(bad["exception"])
    assert await rec.wait(good["uid"]) == ["DONE"]
    assert len(dragon.started) == started


def broken_put(obj, block=True, timeout=None):
    raise RuntimeError("inbox is gone")


async def test_failed_send_replaces_the_worker_and_moves_the_task_to_another_host(
    backend, dragon, monkeypatch
):
    """The task does not wait for the replacement while a worker on another node is idle."""
    rec = Recorder(backend)
    n0 = [w for w in backend._workers.values() if w.host == "n0"]
    for w in n0:
        monkeypatch.setattr(w.inbox, "put", broken_put)
    first = backend._idle[("n0", ())][0]
    task = fn_task(square, 3)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    assert task["return_value"] == 9
    assert first.state == "dead" and [w.state for w in n0 if w is not first] == ["idle"]
    await until(lambda: len(dragon.workers()) == 5)


async def test_failed_send_goes_to_an_idle_worker_when_the_replacement_cannot_start(
    backend, dragon, monkeypatch
):
    """A task used to wait for its broken worker's replacement while another worker sat idle.

    When that replacement failed to start, nothing was left to run the task, and it never ended.
    """
    rec = Recorder(backend)
    broken, healthy = backend._idle[("n0", ())]
    monkeypatch.setattr(broken.inbox, "put", broken_put)

    def no_inbox(*args, **kwargs):
        raise RuntimeError("cannot make a channel on n0")

    monkeypatch.setattr(dragon_native, "Queue", no_inbox)
    task = fn_task(square, 4, placement={"host": "n0"})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    assert task["return_value"] == 16
    assert (broken.state, healthy.state) == ("dead", "idle")


async def test_a_stalled_send_times_out_and_the_task_runs_elsewhere(dragon, tmp_path, monkeypatch):
    """A put that never returned used to hold the backend's lock, and so the backend, for good."""
    monkeypatch.setattr(dragon_native, "_SEND_TIMEOUT", 0.2)  # before the relay starts with it
    backend = DragonNativeExecutionBackend(workers_per_node=2, inline_stdio=False, kill_grace=0.5)
    backend._work_dir = str(tmp_path)
    await backend
    rec = Recorder(backend)
    stalled, healthy = backend._idle[("n0", ())]
    timeouts = []

    def stalled_put(obj, block=True, timeout=None):
        if obj is not None:  # not the fake kill's stop message
            timeouts.append(timeout)
            threading.Event().wait(5.0 if timeout is None else timeout)
        raise queue.Full

    monkeypatch.setattr(stalled.inbox, "put", stalled_put)
    task = fn_task(square, 5, placement={"host": "n0"})
    t0 = time.monotonic()
    try:
        await backend.submit_tasks([task])
        assert time.monotonic() - t0 < 2.0
        assert await rec.wait(task["uid"]) == ["DONE"]
        assert timeouts == [worker_module.RELAY_FAST_PUT, 0.2]  # its node is the relay's
        assert (stalled.state, healthy.state) == ("dead", "idle")
    finally:
        await backend.shutdown()


async def test_a_task_whose_send_fails_on_two_hosts_fails(backend, dragon, monkeypatch):
    """Each of the two workers is replaced, and the task tries no third."""
    rec = Recorder(backend)
    for w in backend._workers.values():
        monkeypatch.setattr(w.inbox, "put", broken_put)
    task = fn_task(square, 3)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert "inbox is gone" in task["stderr"]
    await until(lambda: len(dragon.workers()) == 6)
    assert sorted(w.host for w in dragon.workers()[4:]) == ["n0", "n1"]


async def test_broken_inbox_with_a_long_queue_behind_it(dragon, tmp_path, monkeypatch):
    """A failed send used to fail its task and send the next one, recursively.

    Past about 490 tasks that raised RecursionError: the worker stayed busy for good and the
    rest of the queue got no state. Now the queue waits for the worker's replacement.
    """
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        first = fn_task(blocked, placement={"host": "n0"})
        await be.submit_tasks([first])
        waiting = [fn_task(square, i, placement={"host": "n0"}) for i in range(700)]
        await be.submit_tasks(waiting)
        w = be._tasks[first["uid"]].worker
        monkeypatch.setattr(w.inbox, "put", broken_put)
        GATE.set()
        for task in [first, *waiting]:
            assert await rec.wait(task["uid"]) == ["DONE"]
        assert [t["return_value"] for t in waiting] == [i * i for i in range(700)]
        assert not be._tasks and w.state == "dead" and w.wid not in be._workers
        await until(lambda: [x.state for x in be._workers.values() if x.host == "n0"] == ["idle"])
    finally:
        await be.shutdown()


async def test_task_no_inbox_takes_fails_after_two_workers(backend, dragon, monkeypatch):
    """The task itself cannot be sent: it fails, and the tasks after it in the list still run."""
    rec = Recorder(backend)
    bad, good = fn_task(square, 1), [fn_task(square, i) for i in range(2, 7)]
    put = dragon.Queue.put

    def put_all_but_bad(self, obj, block=True, timeout=None, flush=False):
        if isinstance(obj, bytes) and cloudpickle.loads(obj)[0] == bad["uid"]:
            raise RuntimeError("cannot send this one")
        put(self, obj, block, timeout, flush)

    monkeypatch.setattr(dragon.Queue, "put", put_all_but_bad)
    await backend.submit_tasks([bad, *good])
    assert await rec.wait(bad["uid"]) == ["FAILED"]
    assert "cannot send this one" in bad["stderr"]
    for task in good:
        assert await rec.wait(task["uid"]) == ["DONE"]
    await until(lambda: len(dragon.workers()) == 6)


@pytest.fixture
async def one_worker(dragon, tmp_path):
    """A started backend with one worker per node, and the inbox of n0's."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    yield be, next(w for w in be._workers.values() if w.host == "n0")
    await be.shutdown()


def full_until(inbox, full):
    """A put that raises the full-pool error while ``full()`` is true."""
    put = inbox.put

    def full_put(obj, block=True, timeout=None):
        if full():
            raise PoolFullError("pool is full")
        put(obj, block, timeout)

    return full_put


async def test_full_pool_holds_tasks_and_sends_them_in_order(one_worker, pool_full, monkeypatch):
    be, w = one_worker
    rec = Recorder(be)
    failures = iter(range(3))
    monkeypatch.setattr(
        w.inbox, "put", full_until(w.inbox, lambda: next(failures, None) is not None)
    )
    tasks = [fn_task(square, i, placement={"host": "n0"}) for i in range(20)]
    await be.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [u for u, s, _ in rec.records if s == "DONE"] == [t["uid"] for t in tasks]
    assert w.state == "idle"


async def test_task_fails_once_the_pool_stays_full_for_put_patience(
    one_worker, pool_full, monkeypatch
):
    """The worker is kept: when the pool has room again, the tasks after it run."""
    be, w = one_worker
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 0.3)
    rec = Recorder(be)
    full = [True]
    monkeypatch.setattr(w.inbox, "put", full_until(w.inbox, lambda: full[0]))
    tasks = [fn_task(square, i, placement={"host": "n0"}) for i in range(3)]
    t0 = time.monotonic()
    await be.submit_tasks(tasks)
    assert await rec.wait(tasks[0]["uid"]) == ["FAILED"]
    assert time.monotonic() - t0 >= 0.3 and "pool is full" in tasks[0]["stderr"]
    full[0] = False
    for task in tasks[1:]:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert w.wid in be._workers


async def test_a_task_that_waited_out_the_full_pool_is_reported_once_its_worker_is_free(
    one_worker, pool_full, monkeypatch
):
    """The task's FAILED used to go out first, so its callback could find the worker still busy."""
    be, w = one_worker
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 0.2)
    monkeypatch.setattr(w.inbox, "put", full_until(w.inbox, lambda: True))
    seen = []
    emit = be._emit

    def noting(rec, state, fields):
        if state == "FAILED":
            seen.append((w.state, w in be._idle[w.key]))
        emit(rec, state, fields)

    monkeypatch.setattr(be, "_emit", noting)
    rec = Recorder(be)
    task = fn_task(square, 2, placement={"host": "n0"})
    await be.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert seen == [("idle", True)]


class TooLargeError(Exception):
    """As Dragon raises for a message larger than its memory pool can ever hold."""

    def __init__(self):
        code = "DRAGON_DYNHEAP_REQUESTED_SIZE_TOO_LARGE"
        super().__init__("Could not perform allocation", 63, "", code)
        self._lib_err_str = code


def pool_of(q, limit):
    """A put on ``q`` as if its memory pool could never hold more than ``limit`` bytes."""
    put = q.put

    def small_pool_put(obj, block=True, timeout=None, flush=False):
        if isinstance(obj, (bytes, bytearray)) and len(obj) > limit:
            raise TooLargeError()
        put(obj, block, timeout)

    return small_pool_put


def test_too_large_tells_a_message_the_pool_can_never_hold_from_a_full_pool():
    assert worker_module.too_large(TooLargeError())
    try:
        try:
            raise TooLargeError()
        except TooLargeError as exc:
            raise RuntimeError("could not send") from exc
    except RuntimeError as exc:
        assert worker_module.too_large(exc)
    assert not worker_module.too_large(PoolFullError("pool is full"))
    assert not worker_module.too_large(RuntimeError("broken inbox"))


async def test_a_task_too_large_for_the_pool_fails_alone_and_keeps_the_relay(backend, dragon):
    """Its batch to the relay was too large for the pool: the client took the relay for lost, and
    every pool task failed, then and after."""
    rec = Recorder(backend)
    workers = len(dragon.workers())
    backend._control.put = pool_of(backend._control, 1 << 20)
    before = [fn_task(square, i) for i in range(3)]
    big = fn_task(len, b"x" * (2 << 20))
    after = [fn_task(square, i) for i in range(6)]
    await backend.submit_tasks(before + [big] + after)
    assert await rec.wait(big["uid"]) == ["FAILED"]
    assert "larger than Dragon's memory pool can hold" in str(big["exception"])
    for task in before + after:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [t["return_value"] for t in after] == [i * i for i in range(6)]
    assert backend._relay_error is None and len(dragon.workers()) == workers


async def test_a_batch_too_large_for_the_pool_goes_one_task_at_a_time(backend, dragon):
    rec = Recorder(backend)
    workers = len(dragon.workers())
    backend._control.put = pool_of(backend._control, 1 << 20)
    tasks = [fn_task(len, b"x" * (400 << 10)) for _ in range(4)]  # 1.6 MiB in one batch
    await backend.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert backend._relay_error is None and len(dragon.workers()) == workers


async def test_a_task_too_large_for_its_inbox_fails_at_once_and_keeps_its_worker(
    one_worker, dragon
):
    """The relay took it for a broken inbox: two healthy workers were replaced before it failed."""
    be, w = one_worker
    rec = Recorder(be)
    proc, workers = w.proc, len(dragon.workers())
    w.inbox.put = pool_of(w.inbox, 1 << 20)
    big = fn_task(len, b"x" * (2 << 20), placement={"host": "n0"})
    after = fn_task(square, 5, placement={"host": "n0"})
    t0 = time.monotonic()
    await be.submit_tasks([big, after])
    assert await rec.wait(big["uid"]) == ["FAILED"]
    assert time.monotonic() - t0 < 2.0  # no wait for room that will never come
    assert "larger than Dragon's memory pool can hold" in str(big["exception"])
    assert "bytes pickled" in str(big["exception"])  # how large it was
    assert await rec.wait(after["uid"]) == ["DONE"] and after["return_value"] == 25
    assert be._workers.get(w.wid) is w and w.proc is proc and proc.code is None
    assert len(dragon.workers()) == workers


class Blob:
    """A value a test can hold a weak reference to."""


HELD = []


def keeps_track(blob):
    """Note weak references to this task's argument and result, as its worker holds them."""
    out = Blob()
    HELD[:] = [weakref.ref(blob), weakref.ref(out)]
    return out


async def test_an_idle_worker_keeps_nothing_of_its_last_task(one_worker):
    """It held the last task's function, arguments and result until the next task came: a large
    result stayed on its node, in no task's measurement."""
    be, _ = one_worker
    rec = Recorder(be)
    task = fn_task(keeps_track, Blob(), placement={"host": "n0"})
    await be.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    assert len(HELD) == 2

    def released():
        gc.collect()
        return all(ref() is None for ref in HELD)

    await until(released)


async def test_function_with_no_pool_fails_at_once(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=0, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        task = fn_task(square, 2)
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert "no pool worker" in str(task["exception"])
    finally:
        await be.shutdown()


# ============================================================================
# Routing
# ============================================================================


@pytest.mark.parametrize(
    "backend_kwargs, kind",
    [
        ({}, "pool"),
        ({"process_template": {"policy": None}}, "pool"),
        ("on-n1", "pool"),
        ({"process_template": {}}, "process"),
        ({"process_template": {"cwd": "/tmp"}}, "process"),
        ("cpu-affinity", "process"),
        ({"process_templates": [(2, {})]}, "group"),
    ],
)
async def test_function_routing(backend, backend_kwargs, kind):
    if backend_kwargs == "on-n1":
        backend_kwargs = on("n1")
    elif backend_kwargs == "cpu-affinity":
        backend_kwargs = on("n1", cpu_affinity=[4])
    rec = backend.build_task(fn_task(square, 2, task_backend_specific_kwargs=backend_kwargs))
    assert rec.kind == kind


async def test_executable_runs_through_sh_exec_with_its_token(backend):
    """The executable's output goes to files, never to Local Services' pipes."""
    rec = backend.build_task(exe_task("/bin/echo", "hi", capture_stdio=True))
    proc = rec.proc
    assert proc.target == "/bin/sh"
    assert proc.args[:3] == ("-c", worker_module.EXEC_SCRIPT, "sh")
    assert proc.args[3:5] == rec.stdio
    assert proc.args[5:] == ("/bin/echo", "hi")
    assert proc.stdout == proc.stderr == "DEVNULL"
    assert proc.env[worker_module.TOKEN_ENV] == rec.token


async def test_user_stdout_in_template_is_passed_through(backend):
    rec = backend.build_task(
        exe_task(
            "/bin/echo",
            "hi",
            task_backend_specific_kwargs={
                "process_template": {"stdout": "DEVNULL", "env": {"A": "1"}}
            },
        )
    )
    assert rec.proc.target == "/bin/echo" and rec.proc.stdout == "DEVNULL"
    assert rec.proc.env == {"A": "1", worker_module.TOKEN_ENV: rec.token}


async def test_placement_by_host_id(backend):
    known = FakePolicy(placement=FakePlacement.HOST_ID, host_id=11)
    task = fn_task(square, 1, task_backend_specific_kwargs={"process_template": {"policy": known}})
    assert backend.build_task(task).key == ("n1", ())
    unknown = FakePolicy(placement=FakePlacement.HOST_ID, host_id=99)
    task = fn_task(
        square, 1, task_backend_specific_kwargs={"process_template": {"policy": unknown}}
    )
    with pytest.raises(ValueError, match="host id 99"):
        backend.build_task(task)


async def test_template_policy_wins_over_placement(backend):
    rec = backend.build_task(
        fn_task(square, 1, placement={"host": "n0"}, task_backend_specific_kwargs=on("n1"))
    )
    assert rec.key == ("n1", ())


async def test_process_templates_build_one_template_per_entry(backend):
    templates = [
        (2, {}),
        (1, {"policy": FakePolicy(placement=FakePlacement.HOST_NAME, host_name="n1")}),
    ]
    rec = backend.build_task(
        exe_task("true", task_backend_specific_kwargs={"process_templates": templates})
    )
    assert rec.ranks == 3
    assert [n for n, _ in rec.templates] == [2, 1]
    assert rec.templates[1][1].kwargs["policy"].host_name == "n1"


# ============================================================================
# Process and group tasks
# ============================================================================


async def test_executable_exit_code_and_inline_output(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, kill_grace=0.5)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        ok = exe_task("/bin/echo", "hello")
        bad = exe_task("/bin/sh", "-c", "echo out; echo err >&2; exit 3")
        missing = exe_task("no-such-executable-here")
        await be.submit_tasks([ok, bad, missing])
        assert await rec.wait(ok["uid"]) == ["DONE"]
        assert (ok["stdout"], ok["exit_code"], ok["return_value"]) == ("hello\n", 0, 0)
        assert await rec.wait(bad["uid"]) == ["FAILED"]
        assert (bad["stdout"], bad["stderr"], bad["exit_code"]) == ("out\n", "err\n", 3)
        # AsyncFlow reads only exception and stderr: the exit code must be in the exception.
        assert isinstance(bad["exception"], TaskExecutionError)
        assert bad["exception"].exit_code == 3 and "err" in str(bad["exception"])
        assert await rec.wait(missing["uid"]) == ["FAILED"]
        assert missing["exit_code"] == 127 and "not found" in missing["stderr"]
        inline_dir = os.path.join(str(tmp_path), f".dragon_native.{be._id}")
        assert os.listdir(inline_dir) == []
    finally:
        await be.shutdown()
    assert not os.path.exists(inline_dir)


async def test_executable_capture_stdio_returns_paths(backend, tmp_path):
    rec = Recorder(backend)
    task = exe_task("/bin/echo", "captured", capture_stdio=True)
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    assert task["stdout"] == os.path.join(str(tmp_path), f"{task['uid']}.stdout")
    assert open(task["stdout"]).read() == "captured\n"


async def test_function_process_that_exits_non_zero_after_its_result_fails(backend):
    """A Session would raise on the exit code, so DONE would be DONE and failed at once.

    This is a process that exited before its result came; one whose result came first is reported on
    it, and its exit code is only logged.
    """
    rec = backend.build_task(
        fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    )
    rec.result = (True, 4, None)
    rec.result_event.set()
    rec.exit_code = 139
    state, fields = backend._process_outcome(rec)
    assert (state, fields["return_value"], fields["exit_code"]) == ("FAILED", 4, 139)
    assert fields["exception"].exit_code == 139


def lingering(monkeypatch, uids=None):
    """Make function processes send their result and then not exit, as one stuck at interpreter exit
    in a Dragon queue's ``__del__``; return the event that lets them go, and their start times.

    With ``uids``, only those tasks' processes linger.
    """
    original = worker_module.run_function_process
    gate = threading.Event()
    started = {}

    def send_then_linger(results, uid, *args):
        started[uid] = time.monotonic()
        original(results, uid, *args)
        if uids is None or uid in uids:
            gate.wait(30)

    monkeypatch.setattr(worker_module, "run_function_process", send_then_linger)
    return gate, started


def process_of(dragon, uid):
    return next(p for p in dragon.started if callable(p.target) and uid in p.args)


async def test_a_function_process_that_outlives_its_result_is_reported_then_killed(
    backend, dragon, monkeypatch, caplog
):
    """The task completed only once its process exited: a process stuck at exit held the task, and
    its caller's await, for good. Now the result reports it, and the process gets ``kill_grace`` to
    exit before it is killed. Its ranks stay taken until then."""
    gate, _ = lingering(monkeypatch)
    rec = Recorder(backend)
    task = fn_task(square, 7, task_backend_specific_kwargs={"process_template": {}})
    try:
        with caplog.at_level(logging.WARNING):
            t0 = time.monotonic()
            await backend.submit_tasks([task])
            assert await rec.wait(task["uid"]) == ["DONE"]
            assert time.monotonic() - t0 < backend._kill_grace
            assert task["return_value"] == 49 and task.get("exception") is None
            proc = process_of(dragon, task["uid"])
            assert not proc.done.is_set() and backend._running_ranks == 1
            await until(proc.done.is_set)
            assert proc.code in (-signal.SIGTERM, -signal.SIGKILL)
            await until(lambda: backend._running_ranks == 0)
        assert "did not exit" in caplog.text and task["uid"] in caplog.text
    finally:
        gate.set()


async def test_the_next_process_task_waits_for_the_ranks_of_one_still_running(
    dragon, tmp_path, monkeypatch
):
    """Reported on its result, a process still holds its ranks: the next task does not share
    them."""
    be = DragonNativeExecutionBackend(
        workers_per_node=1, inline_stdio=False, kill_grace=0.5, max_process_ranks=1
    )
    be._work_dir = str(tmp_path)
    await be
    first = fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    second = fn_task(square, 3, task_backend_specific_kwargs={"process_template": {}})
    gate, started = lingering(monkeypatch, uids={first["uid"]})
    rec = Recorder(be)
    try:
        await be.submit_tasks([first, second])
        assert await rec.wait(first["uid"]) == ["DONE"]
        assert await rec.wait(second["uid"]) == ["DONE"]
        assert started[second["uid"]] >= process_of(dragon, first["uid"]).exited_at
    finally:
        gate.set()
        await be.shutdown()


async def test_a_function_process_that_exits_on_its_own_after_its_result_is_not_killed(
    backend, dragon, monkeypatch, caplog
):
    gate, _ = lingering(monkeypatch)
    rec = Recorder(backend)
    task = fn_task(square, 5, task_backend_specific_kwargs={"process_template": {}})
    with caplog.at_level(logging.WARNING):
        await backend.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        gate.set()  # it exits within its grace
        proc = process_of(dragon, task["uid"])
        await until(proc.done.is_set)
        await until(lambda: backend._running_ranks == 0)
        await asyncio.sleep(backend._kill_grace + 0.2)
    assert proc.code == 0 and "did not exit" not in caplog.text


async def test_a_function_process_that_fails_after_its_result_stays_done_with_a_warning(
    backend, dragon, monkeypatch, caplog
):
    """Once reported on its result, a later exit code does not change the task: it is logged.

    The process exits only once its task is DONE: a sleep was not always long enough, and a process
    whose exit the watcher finds before its result is reported on its exit code. The watcher frees
    the ranks before it logs the exit code, so the test waits for the warning itself.
    """
    original = worker_module.run_function_process
    reported = threading.Event()

    def crash_at_exit(*args):
        original(*args)
        reported.wait(10)
        raise SystemExit(3)

    monkeypatch.setattr(worker_module, "run_function_process", crash_at_exit)
    rec = Recorder(backend)
    task = fn_task(square, 4, task_backend_specific_kwargs={"process_template": {}})
    try:
        with caplog.at_level(logging.WARNING):
            await backend.submit_tasks([task])
            assert await rec.wait(task["uid"]) == ["DONE"]
            reported.set()
            assert task["return_value"] == 16
            await until(lambda: "exited with code 1 after its result" in caplog.text)
            await until(lambda: backend._running_ranks == 0)
    finally:
        reported.set()


async def test_shutdown_lets_a_process_that_reported_its_result_exit_on_its_own(
    dragon, tmp_path, monkeypatch
):
    """Shutdown used to kill at once a process that had reported its result but was still exiting,
    and then reap what it left.

    A process killed while it waited on processes of its own left
    Global Services joins it could not answer, and Dragon 0.15.0 ended the runtime when those
    processes exited. Now the process gets ``kill_grace`` to exit on its own, and one that does is
    neither killed nor reaped.
    """
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, kill_grace=5.0)
    be._work_dir = str(tmp_path)
    await be
    gate, _ = lingering(monkeypatch)
    kills = []
    kill = dragon_native.process_kill
    monkeypatch.setattr(
        dragon_native, "process_kill", lambda puid, **kw: (kills.append(puid), kill(puid, **kw))
    )
    rec = Recorder(be)
    task = fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    try:
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        proc = process_of(dragon, task["uid"])
        threading.Timer(0.5, gate.set).start()  # its teardown ends half a second into shutdown
        t0 = time.monotonic()
        await be.shutdown()
        took = time.monotonic() - t0
        assert proc.done.is_set() and proc.code == 0
        assert proc.puid not in kills and dragon.reaped == []
        assert 0.4 <= took < 5.0
    finally:
        gate.set()


async def test_shutdown_kills_a_process_that_outlives_its_grace(
    dragon, tmp_path, monkeypatch, caplog
):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, kill_grace=0.5)
    be._work_dir = str(tmp_path)
    await be
    gate, _ = lingering(monkeypatch)
    monkeypatch.setattr(be, "_after_result", lambda rec, timer: None)  # no kill during the run
    rec = Recorder(be)
    task = fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    try:
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        proc = process_of(dragon, task["uid"])
        with caplog.at_level(logging.WARNING):
            await be.shutdown()
        assert proc.done.is_set() and proc.code in (-signal.SIGTERM, -signal.SIGKILL)
        assert "did not exit" in caplog.text
    finally:
        gate.set()


async def test_a_process_that_exited_by_its_grace_is_not_killed(backend, dragon, monkeypatch):
    """The watcher may not have seen the exit yet when the grace ends: the process is checked
    first, since signalling one that is exiting is what Dragon handles worst."""
    gate, _ = lingering(monkeypatch)
    monkeypatch.setattr(backend, "_poll_exits", lambda puids: [])  # the watcher sees nothing
    kills = []
    monkeypatch.setattr(dragon_native, "process_kill", lambda puid, **kw: kills.append(puid))
    rec = Recorder(backend)
    task = fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    try:
        await backend.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        gate.set()  # it exits within its grace
        proc = process_of(dragon, task["uid"])
        await until(proc.done.is_set)
        await asyncio.sleep(backend._kill_grace + 0.5)
        assert kills == []
    finally:
        gate.set()


@pytest.mark.parametrize("fn, args, state", [(square, (6,), "DONE"), (boom, (), "FAILED")])
async def test_function_process_result_behind_a_backlog_is_kept(
    backend, monkeypatch, fn, args, state
):
    """The result thread takes a while to apply the batch that holds the result: the task waits.

    The wait used to end 30 s after the exit, and dropped a result that came later.
    """
    handle = backend._handle_messages

    def slow(items):
        if any(raw and cloudpickle.loads(raw)[0] == worker_module.RESULT for raw in items):
            time.sleep(1.5)
        return handle(items)

    monkeypatch.setattr(backend, "_handle_messages", slow)
    rec = Recorder(backend)
    task = fn_task(fn, *args, task_backend_specific_kwargs={"process_template": {}})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == [state]
    if state == "DONE":
        assert task["return_value"] == 36
    else:
        assert isinstance(task["exception"], ValueError)


async def test_function_process_that_sent_no_result_fails_once_the_queue_is_drained(
    backend, monkeypatch
):
    """It exited with 0 and sent nothing: it fails within seconds, and does not wait for good."""
    monkeypatch.setattr(worker_module, "send", lambda *args, **kwargs: None)
    rec = Recorder(backend)
    task = fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    t0 = time.monotonic()
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert time.monotonic() - t0 < 5.0
    assert task["exit_code"] == 0 and "without a result" in task["stderr"]


@pytest.mark.parametrize("kind", ["function", "executable", "group"])
async def test_process_task_that_times_out_fails_once_its_process_is_killed(
    dragon, tmp_path, monkeypatch, kind
):
    """A timed-out function process used to wait for the result it would never send.

    The wait ended only when the result thread next found its queue empty, which an idle client does
    once a relay interval (one second; five here). Executables and groups never waited.
    """
    monkeypatch.setattr(dragon_native, "_WATCH_INTERVAL", 5.0)
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, kill_grace=0.5)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        if kind == "function":
            task = fn_task(blocked, task_backend_specific_kwargs={"process_template": {}})
        elif kind == "executable":
            task = exe_task("/bin/sleep", "30")
        else:
            task = exe_task("/bin/sleep", "30")
            task["task_backend_specific_kwargs"] = {"process_templates": [(2, {})]}
        task.setdefault("task_backend_specific_kwargs", {})["timeout"] = 0.3
        t0 = time.monotonic()
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert isinstance(task["exception"], TimeoutError)
        assert time.monotonic() - t0 < 3.0
    finally:
        GATE.set()
        await be.shutdown()


async def test_function_with_process_template_returns_its_value(backend):
    rec = Recorder(backend)
    ok = fn_task(square, 9, task_backend_specific_kwargs={"process_template": {}})
    bad = fn_task(boom, task_backend_specific_kwargs={"process_template": {}})
    await backend.submit_tasks([ok, bad])
    assert await rec.wait(ok["uid"]) == ["DONE"]
    assert ok["return_value"] == 81
    assert await rec.wait(bad["uid"]) == ["FAILED"]
    assert isinstance(bad["exception"], ValueError)


async def test_group_returns_exit_codes(backend):
    rec = Recorder(backend)
    ok = exe_task("true", task_backend_specific_kwargs={"process_templates": [(2, {}), (1, {})]})
    bad = exe_task(
        "/bin/sh", "-c", "exit 4", task_backend_specific_kwargs={"process_templates": [(2, {})]}
    )
    await backend.submit_tasks([ok, bad])
    assert await rec.wait(ok["uid"]) == ["DONE"], (ok.get("exception"), ok.get("stderr"))
    assert ok["return_value"] == [0, 0, 0] and ok["exit_code"] == 0
    assert await rec.wait(bad["uid"]) == ["FAILED"]
    assert bad["return_value"] == [4, 4] and bad["exit_code"] == 4
    assert bad["exception"].exit_code == 4 and "stderr not captured" in str(bad["exception"])


async def test_function_group_returns_exit_codes(backend):
    rec = Recorder(backend)
    task = fn_task(square, 2, task_backend_specific_kwargs={"process_templates": [(2, {})]})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["DONE"]
    assert task["return_value"] == [0, 0]


async def test_group_timeout_and_cancel(backend):
    rec = Recorder(backend)
    templates = {"process_templates": [(2, {})], "pmi": "none"}
    timed_out = exe_task(
        "/bin/sleep", "30", task_backend_specific_kwargs={**templates, "timeout": 0.3}
    )
    cancelled = exe_task("/bin/sleep", "30", task_backend_specific_kwargs=templates)
    await backend.submit_tasks([timed_out, cancelled])
    assert await rec.wait(timed_out["uid"]) == ["FAILED"]
    assert isinstance(timed_out["exception"], TimeoutError)
    assert timed_out["return_value"] == [-signal.SIGTERM, -signal.SIGTERM]
    await until(lambda: backend._tasks[cancelled["uid"]].puids)
    assert await backend.cancel_task(cancelled["uid"]) is True
    assert await rec.wait(cancelled["uid"]) == ["CANCELED"]


class FakeProcessGroupError(Exception):
    """Stands for Dragon's ``DragonProcessGroupError``."""


async def test_group_timeout_raised_as_a_manager_error(backend, dragon, monkeypatch):
    monkeypatch.setattr(dragon.ProcessGroup, "timeout_error", FakeProcessGroupError)
    rec = Recorder(backend)
    task = exe_task(
        "/bin/sleep",
        "30",
        task_backend_specific_kwargs={"process_templates": [(2, {})], "timeout": 0.3},
    )
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert isinstance(task["exception"], TimeoutError)
    assert task["return_value"] == [-signal.SIGTERM, -signal.SIGTERM]


async def test_group_whose_join_fails_fails_its_task_and_closes(backend, dragon, monkeypatch):
    closed = []
    monkeypatch.setattr(dragon.ProcessGroup, "join_error", FakeProcessGroupError("manager died"))
    monkeypatch.setattr(dragon.ProcessGroup, "close", lambda self: closed.append(self))
    rec = Recorder(backend)
    task = exe_task("true", task_backend_specific_kwargs={"process_templates": [(2, {})]})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert isinstance(task["exception"], FakeProcessGroupError)
    assert closed == [dragon.groups[-1]]


async def test_process_task_is_signalled_before_its_hosts_are_looked_up(
    backend, dragon, monkeypatch
):
    """Each lookup is a request to Global Services: the signal must not wait behind them."""
    calls = []
    process, kill = dragon_native.Process, dragon_native.process_kill

    def looked_up(*args, ident=None, **kwargs):
        if ident is not None:
            calls.append("lookup")
        return process(*args, ident=ident, **kwargs)

    def killed(puid, sig=signal.SIGKILL):
        calls.append(f"kill {sig}")
        kill(puid, sig=sig)

    monkeypatch.setattr(dragon_native, "Process", looked_up)
    monkeypatch.setattr(dragon_native, "process_kill", killed)
    rec = Recorder(backend)
    task = exe_task("/bin/sleep", "30", task_backend_specific_kwargs={"timeout": 0.2})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert calls[:2] == ["kill 15", "lookup"]


async def test_process_that_ignores_sigterm_gets_sigkill(backend):
    rec = Recorder(backend)
    task = exe_task(
        "/bin/sh",
        "-c",
        "trap '' TERM; exec sleep 30",
        task_backend_specific_kwargs={"timeout": 0.3},
    )
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert task["exit_code"] == -signal.SIGKILL


def group_task(nranks=4, **kwargs):
    return exe_task(
        "true", task_backend_specific_kwargs={"process_templates": [(nranks, {})], **kwargs}
    )


async def test_group_pmi_comes_from_the_task_then_the_backend(dragon, tmp_path):
    """A task's pmi takes precedence over the backend's; "none" and no choice give no PMI."""
    be = DragonNativeExecutionBackend(workers_per_node=1, pmi="pmix")
    be._work_dir = str(tmp_path)
    await be
    try:
        assert be.build_task(group_task(timeout=5)).pmi is FakePMI.PMIX
        assert be.build_task(group_task(pmi="Cray", timeout=5)).pmi is FakePMI.CRAY
        assert be.build_task(group_task(pmi=FakePMI.CRAY, timeout=5)).pmi is FakePMI.CRAY
        assert be.build_task(group_task(pmi=None, timeout=5)).pmi is FakePMI.PMIX
        assert be.build_task(group_task(pmi="none")).pmi is None
    finally:
        await be.shutdown()


async def test_group_runs_with_its_pmi(backend, dragon):
    rec = Recorder(backend)
    mpi = group_task(2, pmi="pmix", timeout=5)
    plain = group_task(2, pmi="none")
    await backend.submit_tasks([mpi, plain])
    assert await rec.wait(mpi["uid"]) == ["DONE"]
    assert await rec.wait(plain["uid"]) == ["DONE"]
    pmis = {g.kwargs["name"]: g.kwargs["pmi"] for g in dragon.groups}
    assert pmis == {f"rhapsody.{mpi['uid']}": FakePMI.PMIX, f"rhapsody.{plain['uid']}": None}


async def test_unknown_pmi_raises_before_the_backend_starts(dragon):
    with pytest.raises(ValueError, match="Unknown pmi 'mpich'"):
        DragonNativeExecutionBackend(pmi="mpich")
    assert dragon.started == []


async def test_unknown_task_pmi_fails_only_that_task(backend):
    rec = Recorder(backend)
    bad = group_task(pmi="pmi2", timeout=5)
    good = group_task(pmi="pmix", timeout=5)
    await backend.submit_tasks([bad, good])
    assert await rec.wait(bad["uid"]) == ["FAILED"]
    assert "Unknown pmi 'pmi2'" in str(bad["exception"])
    assert await rec.wait(good["uid"]) == ["DONE"]


@pytest.fixture
def no_cray_mpich(monkeypatch):
    for name in dragon_native.CRAY_MPICH_ENV:
        monkeypatch.delenv(name, raising=False)


async def test_group_warnings_are_logged_once(backend, caplog, no_cray_mpich):
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    for _ in range(2):
        backend.build_task(group_task())
    pmi = [r for r in caplog.records if "no PMI" in r.getMessage()]
    timeout = [r for r in caplog.records if "no timeout" in r.getMessage()]
    assert len(pmi) == 1 and len(timeout) == 1
    assert "4 ranks" in pmi[0].getMessage()


@pytest.mark.parametrize(
    "task",
    [
        {"nranks": 1},
        {"pmi": "none"},
        {"pmi": "cray", "timeout": 5},
    ],
    ids=["one rank", "pmi none", "pmi and timeout"],
)
async def test_group_without_reason_to_warn_logs_nothing(backend, caplog, no_cray_mpich, task):
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    backend.build_task(group_task(**task))
    assert not [r for r in caplog.records if "ranks and no" in r.getMessage()]


@pytest.mark.parametrize("nranks, ranks", [(1, "1 rank and"), (4, "4 ranks and")])
async def test_group_under_cray_mpich_warns_even_with_one_rank(
    backend, caplog, monkeypatch, no_cray_mpich, nranks, ranks
):
    """With no PMI by default, Cray MPICH makes a group's PMI matter even for a rank alone."""
    monkeypatch.setenv("CRAY_MPICH_VERSION", "8.1")
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    backend.build_task(group_task(nranks))
    pmi = [r.getMessage() for r in caplog.records if "no PMI" in r.getMessage()]
    assert len(pmi) == 1 and ranks in pmi[0]
    assert "Cray MPICH environment detected (CRAY_MPICH_VERSION)" in pmi[0]


async def test_one_rank_under_cray_mpich_with_a_pmi_logs_nothing(backend, caplog, monkeypatch):
    monkeypatch.setenv("CRAY_MPICH_DIR", "/opt/cray")
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    backend.build_task(group_task(1, pmi="cray"))
    backend.build_task(group_task(1, pmi="none"))
    assert not [r for r in caplog.records if "no PMI" in r.getMessage()]


async def test_pmi_none_does_not_use_up_the_warnings(backend, caplog, no_cray_mpich):
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    backend.build_task(group_task(pmi="none"))
    backend.build_task(group_task())
    assert len([r for r in caplog.records if "ranks and no" in r.getMessage()]) == 2


async def test_process_tasks_wait_behind_max_process_ranks(dragon, tmp_path):
    be = DragonNativeExecutionBackend(
        workers_per_node=1, inline_stdio=False, max_process_ranks=2, kill_grace=0.2
    )
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        tasks = [exe_task("/bin/sleep", "30") for _ in range(3)]
        await be.submit_tasks(tasks)
        assert [be._tasks[t["uid"]].state for t in tasks] == ["running", "running", "queued"]
        await until(lambda: be._tasks[tasks[0]["uid"]].puids)
        await be.cancel_task(tasks[0]["uid"])
        await until(lambda: be._tasks[tasks[2]["uid"]].state == "running")
    finally:
        await be.shutdown()


async def test_waiting_process_tasks_keep_their_order(dragon, tmp_path):
    """A new task cannot overtake a queued job, or small tasks could keep it waiting for good."""
    be = DragonNativeExecutionBackend(
        workers_per_node=1, inline_stdio=False, max_process_ranks=2, kill_grace=0.2
    )
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        first, second = exe_task("/bin/sleep", "30"), exe_task("/bin/sleep", "30")
        job = group_task(2, pmi="none")
        await be.submit_tasks([first, second, job])
        await until(lambda: be._tasks[first["uid"]].puids and be._tasks[second["uid"]].puids)
        await be.cancel_task(first["uid"])
        await until(lambda: be._running_ranks == 1)
        small = exe_task("/bin/sleep", "30")
        await be.submit_tasks([small])
        assert be._tasks[job["uid"]].state == "queued"
        assert be._tasks[small["uid"]].state == "queued"
        await be.cancel_task(second["uid"])
        assert await rec.wait(job["uid"]) == ["DONE"]
        await until(lambda: be._tasks[small["uid"]].state == "running")
    finally:
        await be.shutdown()


async def test_group_that_cannot_get_a_thread_fails_alone(backend, monkeypatch):
    """At the node's thread limit, the group fails, the rest of the list runs, and shutdown
    works."""
    rec = Recorder(backend)
    start = threading.Thread.start

    def limited(thread):
        if thread.name.startswith("dragon_native_task"):
            raise RuntimeError("can't start new thread")
        start(thread)

    one_rank = {"process_templates": [(1, {})], "pmi": "none"}
    tasks = [exe_task("true", task_backend_specific_kwargs=one_rank) for _ in range(2)]
    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", limited)
        await backend.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert "can't start new thread" in task["stderr"]
    assert backend._running_ranks == 0 and backend._tasks == {}
    after = exe_task("true", task_backend_specific_kwargs=one_rank)
    await backend.submit_tasks([after])
    assert await rec.wait(after["uid"]) == ["DONE"]


async def test_process_tasks_keep_requests_to_global_services_few(dragon, tmp_path):
    """A thread per task, blocked in ``Process.join``, made a request each: 512 stalled Dragon.

    Process tasks start on a few threads, and one poll finds all their exits.
    """
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, max_process_ranks=128)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        dragon.peak = 0
        # All 128 run before any ends: on a busy machine, starting 128 processes takes longer than
        # a short one runs, and the first ones would be gone before the last ones were watched.
        dragon.exits.clear()
        tasks = [exe_task("true") for _ in range(128)]
        await be.submit_tasks(tasks)
        await until(lambda: len(be._watched) == 128, 20)
        dragon.exits.set()
        for task in tasks:
            assert await rec.wait(task["uid"], 30) == ["DONE"]
        assert 0 < dragon.peak <= dragon_native._PROC_THREADS + 2
        assert be._running_ranks == 0 and be._watched == {}
    finally:
        dragon.exits.set()
        await be.shutdown()


async def test_process_that_global_services_cannot_join_fails_and_is_killed(
    backend, dragon, monkeypatch
):
    """With a timeout of 0, Global Services reports an unknown process and nothing else about it."""
    poll = dragon_native.multi_join

    def unknown(puids, timeout=None, join_all=False):
        exited, status = poll(puids, timeout, join_all)
        lost = {str(p): [1, "unknown"] for p in puids if dragon.procs[p].target == "/bin/sleep"}
        return exited, {**status, **lost}

    monkeypatch.setattr(dragon_native, "multi_join", unknown)
    rec = Recorder(backend)
    task = exe_task("/bin/sleep", "30")
    other = exe_task("true")
    await backend.submit_tasks([task, other])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert "cannot join" in task["stderr"]
    assert await rec.wait(other["uid"]) == ["DONE"]
    proc = next(p for p in dragon.started if p.target == "/bin/sleep")
    await until(lambda: proc.popen.poll() is not None)


async def test_timed_out_process_that_outlives_its_kill_ends_without_an_exit_code(
    backend, dragon, monkeypatch
):
    monkeypatch.setattr(dragon_native, "_KILL_WAIT", 0.3)
    monkeypatch.setattr(dragon_native, "process_kill", lambda puid, sig=9, hide_stderr=False: None)
    rec = Recorder(backend)
    task = exe_task("/bin/sleep", "30", task_backend_specific_kwargs={"timeout": 0.2})
    t0 = time.monotonic()
    await backend.submit_tasks([task])
    try:
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert isinstance(task["exception"], TimeoutError) and task["exit_code"] is None
        assert time.monotonic() - t0 < 3
        assert backend._running_ranks == 0 and backend._watched == {}
    finally:
        next(p for p in dragon.started if p.target == "/bin/sleep").popen.kill()


# ============================================================================
# Short tasks and the busy cap
# ============================================================================


def nap(seconds):
    time.sleep(seconds)
    return seconds


@pytest.fixture
async def capped(dragon, tmp_path, monkeypatch):
    """4 workers per node, at most 2 busy per node while its tasks are short; a window of 4."""
    monkeypatch.setattr(dragon_native, "_TASK_WINDOW", 4)
    monkeypatch.setattr(dragon_native, "_STALL", 30.0)
    be = DragonNativeExecutionBackend(
        workers_per_node=4, short_task_workers=2, inline_stdio=False, kill_grace=0.5
    )
    be._work_dir = str(tmp_path)
    await be
    yield be
    await be.shutdown()


def make_short(backend, host):
    with backend._lock:
        for _ in range(dragon_native._TASK_WINDOW):
            backend._record(host, 0.0)


def running_on(backend, host):
    return sum(1 for w in backend._workers.values() if w.host == host and w.state == "busy")


async def test_short_task_workers_must_be_positive(dragon):
    with pytest.raises(ValueError, match="short_task_workers"):
        DragonNativeExecutionBackend(short_task_workers=0)


def test_a_host_is_full_while_more_than_half_its_window_is_short(capped):
    capped._busy["n1"] = 2
    assert not capped._full("n1")  # no tasks yet: every worker may run
    with capped._lock:
        for seconds in (1.0, 1.0, 0.0, 0.0):
            capped._record("n1", seconds)
    assert not capped._full("n1")  # half short is not enough
    with capped._lock:
        capped._record("n1", 0.0)  # pushes out a long one: three short of four
    assert capped._full("n1")
    capped._busy["n1"] = 1
    assert not capped._full("n1")


async def test_workers_report_how_long_their_tasks_ran(capped, monkeypatch):
    monkeypatch.setattr(dragon_native, "_SHORT_TASK", 0.05)
    rec = Recorder(capped)
    tasks = [
        fn_task(nap, 0.0, placement={"host": "n1"}),
        fn_task(nap, 0.2, placement={"host": "n1"}),
    ]
    await capped.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert sorted(capped._recent["n1"]) == [False, True]


async def test_short_tasks_run_on_at_most_short_task_workers_of_a_node(capped):
    rec = Recorder(capped)
    make_short(capped, "n1")
    tasks = [fn_task(blocked, placement={"host": "n1"}) for _ in range(4)]
    await capped.submit_tasks(tasks)
    assert running_on(capped, "n1") == 2
    assert [capped._tasks[t["uid"]].state for t in tasks].count("queued") == 2
    GATE.set()
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert capped._busy["n1"] == 0


async def test_unplaced_short_tasks_go_to_a_node_with_room(capped):
    """The client's node is filled first, up to its cap, and then the next node."""
    rec = Recorder(capped)
    make_short(capped, "n0")
    tasks = [fn_task(blocked) for _ in range(4)]
    await capped.submit_tasks(tasks)
    hosts = sorted(capped._tasks[t["uid"]].worker.host for t in tasks)
    assert hosts == ["n0", "n0", "n1", "n1"]
    GATE.set()
    for task in tasks:
        await rec.wait(task["uid"])


async def test_long_tasks_lift_the_cap(capped, monkeypatch):
    """Once a node's tasks run long, the waiting tasks go to its idle workers too."""
    monkeypatch.setattr(dragon_native, "_SHORT_TASK", 0.05)
    rec = Recorder(capped)
    make_short(capped, "n1")
    tasks = [fn_task(nap, 0.3, placement={"host": "n1"}) for _ in range(8)]
    await capped.submit_tasks(tasks)
    assert running_on(capped, "n1") == 2
    await until(lambda: running_on(capped, "n1") == 4)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert capped._busy["n1"] == 0


async def test_a_node_whose_running_tasks_all_wait_lifts_its_limit(capped, monkeypatch):
    """Tasks that wait on tasks held back behind them would otherwise wait for good."""
    monkeypatch.setattr(dragon_native, "_STALL", 0.2)
    rec = Recorder(capped)
    make_short(capped, "n1")
    tasks = [fn_task(blocked, placement={"host": "n1"}) for _ in range(4)]
    await capped.submit_tasks(tasks)
    assert running_on(capped, "n1") == 2
    await until(lambda: running_on(capped, "n1") == 4)
    GATE.set()
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert capped._busy["n1"] == 0


async def test_no_cap_runs_every_worker(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=4, short_task_workers=None)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        make_short(be, "n1")
        tasks = [fn_task(blocked, placement={"host": "n1"}) for _ in range(4)]
        await be.submit_tasks(tasks)
        assert running_on(be, "n1") == 4
        GATE.set()
        for task in tasks:
            await rec.wait(task["uid"])
    finally:
        await be.shutdown()


async def test_cancel_timeout_and_death_make_room_under_the_cap(capped, dragon):
    """Each frees its worker's place at once, and the count of busy workers stays exact."""
    rec = Recorder(capped)
    make_short(capped, "n1")
    cancelled = fn_task(blocked, placement={"host": "n1"})
    timed_out = fn_task(
        blocked, task_backend_specific_kwargs={"timeout": 0.3}, placement={"host": "n1"}
    )
    waiting = [fn_task(blocked, placement={"host": "n1"}) for _ in range(2)]
    await capped.submit_tasks([cancelled, timed_out, *waiting])
    assert [capped._tasks[t["uid"]].state for t in waiting] == ["queued", "queued"]

    assert await capped.cancel_task(cancelled["uid"]) is True
    assert capped._tasks[waiting[0]["uid"]].state == "running"
    assert await rec.wait(timed_out["uid"]) == ["FAILED"]
    await until(lambda: capped._tasks[waiting[1]["uid"]].state == "running")
    assert capped._busy["n1"] == running_on(capped, "n1") == 2

    capped._tasks[waiting[0]["uid"]].worker.proc._exit(-11)
    assert await rec.wait(waiting[0]["uid"]) == ["FAILED"]
    assert capped._busy["n1"] == running_on(capped, "n1") == 1
    GATE.set()
    assert await rec.wait(waiting[1]["uid"]) == ["DONE"]
    assert capped._busy["n1"] == 0


STARTED = threading.Event()


def note_start():
    STARTED.set()


@pytest.mark.parametrize("how", ["cancel", "timeout", "stall"])
async def test_room_made_outside_the_result_thread_is_used_at_once(
    dragon, tmp_path, monkeypatch, how
):
    """A cancel, a timeout or a lifted limit gives a waiting task to the relay at once.

    Those hand-outs used to wait for the relay's next batch, which an idle client gets once a second
    (five here), so the room went unused until then, or until a message came in, say a replacement
    worker's READY: replacements start slowly here, as on a real runtime.
    """
    STARTED.clear()
    monkeypatch.setattr(dragon_native, "_TASK_WINDOW", 4)
    monkeypatch.setattr(dragon_native, "_STALL", 30.0)
    monkeypatch.setattr(dragon_native, "_WATCH_INTERVAL", 5.0)
    be = DragonNativeExecutionBackend(
        workers_per_node=4, short_task_workers=2, inline_stdio=False, kill_grace=0.5
    )
    be._work_dir = str(tmp_path)
    await be
    launch = be._launch_worker

    def slow_launch(w):
        time.sleep(3.0)
        launch(w)

    monkeypatch.setattr(be, "_launch_worker", slow_launch)
    try:
        rec = Recorder(be)
        make_short(be, "n1")
        timeout = {"task_backend_specific_kwargs": {"timeout": 0.3}} if how == "timeout" else {}
        first = fn_task(blocked, placement={"host": "n1"}, **timeout)
        second = fn_task(blocked, placement={"host": "n1"})
        waiting = fn_task(note_start, placement={"host": "n1"})
        await be.submit_tasks([first, second, waiting])
        await asyncio.sleep(0.2)
        assert not STARTED.is_set()  # held back by the limit of 2
        if how == "cancel":
            assert await be.cancel_task(first["uid"]) is True
        elif how == "stall":
            monkeypatch.setattr(dragon_native, "_STALL", 0.0)
            be._check_stalls()  # notes the stall
            be._check_stalls()  # lifts the limit
        assert await asyncio.to_thread(STARTED.wait, 2.0)
        assert await rec.wait(waiting["uid"]) == ["DONE"]
    finally:
        GATE.set()
        await be.shutdown()


async def test_workers_paused_by_a_full_pool_do_not_count_as_busy(capped, pool_full, monkeypatch):
    rec = Recorder(capped)
    make_short(capped, "n1")
    failures = iter(range(8))
    for w in [w for w in capped._workers.values() if w.host == "n1"]:
        monkeypatch.setattr(
            w.inbox, "put", full_until(w.inbox, lambda: next(failures, None) is not None)
        )
    tasks = [fn_task(square, i, placement={"host": "n1"}) for i in range(6)]
    await capped.submit_tasks(tasks)
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert capped._busy["n1"] == 0
    assert all(w.state == "idle" for w in capped._workers.values() if w.host == "n1")


async def test_fill_keeps_a_worker_whose_task_failed_to_send(capped, pool_full, monkeypatch):
    """The task waited out the full pool at the relay; its worker stays idle for the next one."""
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 0.2)
    rec = Recorder(capped)
    task = fn_task(square, 2, placement={"host": "n1"})
    record = capped.build_task(task)
    idle = capped._idle[("n1", ())]
    w = idle[0]
    monkeypatch.setattr(w.inbox, "put", full_until(w.inbox, lambda: True))
    with capped._lock:
        capped._tasks[record.uid] = record
        capped._pending[record.key].append(record)
        capped._fill("n1")
    assert await rec.wait(task["uid"]) == ["FAILED"]
    # The result thread frees the worker just after it reports the task, so the callback can come
    # first: wait for the worker rather than read it at once.
    await until(lambda: w in idle and w.state == "idle")


# ============================================================================
# Cancel, timeout, dead workers, shutdown
# ============================================================================


async def test_cancel_queued_pool_task_never_runs(backend):
    rec = Recorder(backend)
    busy = [fn_task(blocked) for _ in range(4)]
    queued = fn_task(square, 3)
    await backend.submit_tasks(busy + [queued])
    assert backend._tasks[queued["uid"]].state == "queued"
    assert await backend.cancel_task(queued["uid"]) is True
    assert await rec.wait(queued["uid"]) == ["CANCELED"]
    GATE.set()
    for task in busy:
        await rec.wait(task["uid"])
    assert "return_value" not in queued
    assert await backend.cancel_task(queued["uid"]) is False


async def test_cancel_running_pool_task_kills_and_replaces_its_worker(backend, dragon):
    """The worker gets SIGKILL, the task's children are reaped, and a new worker takes its place.

    The killed worker's late result must not reach the callback.
    """
    rec = Recorder(backend)
    task = fn_task(blocked)
    await backend.submit_tasks([task])
    w = backend._tasks[task["uid"]].worker
    proc = w.proc
    assert await backend.cancel_task(task["uid"]) is True
    assert await rec.wait(task["uid"]) == ["CANCELED"]
    await until(lambda: proc.code == -signal.SIGKILL)
    await until(lambda: len(dragon.workers()) == 5 and backend._live_by_key[w.key] == 2)
    assert dragon.reaped[-1] == (
        w.host,
        f"{worker_module.TOKEN_ENV}={backend._id}.{task['uid']}",
        "KILL",
    )
    GATE.set()
    await asyncio.sleep(0.2)
    assert [s for u, s, _ in rec.records if u == task["uid"]] == ["RUNNING", "CANCELED"]
    after = fn_task(square, 6, placement={"host": w.host})
    await backend.submit_tasks([after])
    assert await rec.wait(after["uid"]) == ["DONE"]


async def test_a_cancel_whose_callback_raises_still_stops_the_task_and_cancels_its_repeat(
    backend, dragon
):
    """The CANCELED callbacks ran unguarded, before the worker was stopped.

    One that raised left the repeat with no final state, and the task running on a worker marked
    dead and never replaced.
    """
    seen = []

    def raising_once(task, state):
        seen.append((task, state))
        if state == "CANCELED" and sum(s == "CANCELED" for _, s in seen) == 1:
            raise RuntimeError("callback failed")

    backend.register_callback(raising_once)
    first = fn_task(blocked)
    repeat = dict(fn_task(square, 2), uid=first["uid"])
    await backend.submit_tasks([first, repeat])
    w = backend._tasks[first["uid"]].worker
    proc = w.proc
    assert await backend.cancel_task(first["uid"]) is True
    assert [s for t, s in seen if t is repeat] == ["RUNNING", "CANCELED"]
    await until(lambda: proc.code == -signal.SIGKILL)
    await until(lambda: len(dragon.workers()) == 5 and backend._live_by_key[w.key] == 2)


async def test_a_cancel_whose_callback_raises_a_base_exception_still_stops_the_task(
    backend, dragon
):
    """The worker is marked dead before the callbacks run: one that raised a BaseException left
    it running the task, never replaced."""

    def raising(task, state):
        if state == "CANCELED":
            raise CallbackExit()

    backend.register_callback(raising)
    task = fn_task(blocked)
    await backend.submit_tasks([task])
    w = backend._tasks[task["uid"]].worker
    proc = w.proc
    with pytest.raises(CallbackExit):
        await backend.cancel_task(task["uid"])
    await until(lambda: proc.code == -signal.SIGKILL)
    await until(lambda: len(dragon.workers()) == 5 and backend._live_by_key[w.key] == 2)


async def test_pool_timeout_fails_the_task_and_kills_its_worker(backend):
    rec = Recorder(backend)
    procs = [w.proc for w in backend._workers.values()]
    task = fn_task(blocked, task_backend_specific_kwargs={"timeout": 0.2})
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert isinstance(task["exception"], TimeoutError)
    await until(lambda: [p.code for p in procs].count(-signal.SIGKILL) == 1)


async def test_timer_heap_does_not_keep_finished_tasks(backend):
    """At 1,000 tasks/s and a 3,600 s timeout it would hold 3.6 million results."""
    rec = Recorder(backend)
    tasks = [fn_task(square, 2, task_backend_specific_kwargs={"timeout": 3600}) for _ in range(4)]
    await backend.submit_tasks(tasks)
    for task in tasks:
        await rec.wait(task["uid"])
    assert len(backend._timers) == 4
    assert all(isinstance(uid, str) for *_, uid in backend._timers)


async def test_old_timer_does_not_time_out_a_new_task_of_that_uid(backend):
    rec = Recorder(backend)
    first = fn_task(square, 2, task_backend_specific_kwargs={"timeout": 3600})
    await backend.submit_tasks([first])
    await rec.wait(first["uid"])
    _, timer, _, uid = backend._timers[0]
    await backend.submit_tasks([{**fn_task(blocked), "uid": uid}])
    backend._timeout_pool_task(uid, timer)
    assert backend._tasks[uid].state == "running"
    GATE.set()
    await until(lambda: uid not in backend._tasks)


async def test_executable_cancel_and_timeout(backend, tmp_path):
    rec = Recorder(backend)
    cancelled = exe_task("/bin/sleep", "30")
    timed_out = exe_task("/bin/sleep", "30", task_backend_specific_kwargs={"timeout": 0.3})
    t0 = time.monotonic()
    await backend.submit_tasks([cancelled, timed_out])
    await until(lambda: backend._tasks[cancelled["uid"]].puids)
    assert await backend.cancel_task(cancelled["uid"]) is True
    assert await rec.wait(cancelled["uid"]) == ["CANCELED"]
    assert await rec.wait(timed_out["uid"]) == ["FAILED"]
    assert isinstance(timed_out["exception"], TimeoutError)
    assert timed_out["exit_code"] == -signal.SIGTERM
    assert time.monotonic() - t0 < 5


async def test_worker_death_racing_a_cancel_is_handled_once(backend, dragon):
    """The watcher can find the worker dead after the cancel took it: one replacement, not two."""
    rec = Recorder(backend)
    task = fn_task(blocked)
    await backend.submit_tasks([task])
    w = backend._tasks[task["uid"]].worker
    assert await backend.cancel_task(task["uid"]) is True
    backend._worker_died(w, "exited with code -9")
    await until(lambda: len(dragon.workers()) == 5)
    await asyncio.sleep(0.3)
    assert len(dragon.workers()) == 5 and backend._live_by_key[w.key] == 2
    assert await rec.wait(task["uid"]) == ["CANCELED"]


async def test_dead_worker_fails_its_task_and_is_replaced(backend, dragon):
    rec = Recorder(backend)
    task = fn_task(blocked)
    await backend.submit_tasks([task])
    w = backend._tasks[task["uid"]].worker
    w.proc._exit(-11)  # the worker died, say of SIGSEGV
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert "exited with code -11" in str(task["exception"])
    await until(lambda: len(dragon.workers()) == 5)


async def test_unplaced_tasks_fail_when_no_worker_is_left(dragon, tmp_path, monkeypatch):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        a, b, waiting = fn_task(blocked), fn_task(blocked), fn_task(square, 2)
        await be.submit_tasks([a, b, waiting])
        assert be._tasks[waiting["uid"]].state == "queued"

        def broken_start(self):
            raise RuntimeError("no memory")

        with monkeypatch.context() as patch:
            patch.setattr(dragon.Process, "start", broken_start)
            for task in (a, b):
                be._tasks[task["uid"]].worker.proc._exit(-11)
            assert await rec.wait(waiting["uid"]) == ["FAILED"]
        assert "no Dragon worker" in str(waiting["exception"])
    finally:
        GATE.set()
        await be.shutdown()


def never_ready(wid, inbox, results):
    """A worker whose process runs but never reports ready, as on a hung node."""
    GATE.wait(30)


@pytest.mark.parametrize("gpus", [False, True], ids=["replacement", "gpu-worker"])
async def test_worker_not_ready_by_its_deadline_fails_the_tasks_waiting_for_it(
    dragon, tmp_path, monkeypatch, gpus
):
    """A replacement or GPU worker that never reported ready used to count as live for good.

    The tasks queued for it never started, so even a task with a timeout never ended.
    """
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        be._worker_start_timeout = 0.3
        if gpus:
            monkeypatch.setattr(worker_module, "worker_main", never_ready)
            placement = {"node_id": "n0", "host": "n0", "cores": 1, "gpu_ids": [1]}
        else:
            first = fn_task(blocked, placement={"host": "n0"})
            await be.submit_tasks([first])
            monkeypatch.setattr(worker_module, "worker_main", never_ready)
            assert await be.cancel_task(first["uid"]) is True  # its replacement never gets ready
            placement = {"host": "n0"}
        task = fn_task(square, 3, placement=placement, task_backend_specific_kwargs={"timeout": 5})
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert "was not ready 0.3 s after its launch" in task["stderr"]
        stuck = [p for p in dragon.started if p.target is never_ready]
        assert len(stuck) == 1
        await until(lambda: stuck[0].done.is_set())  # killed
        assert be.num_workers == (2 if gpus else 1)
    finally:
        GATE.set()
        await be.shutdown()


async def test_host_that_loses_its_last_worker_is_logged_and_not_counted(
    dragon, tmp_path, monkeypatch, caplog
):
    """``num_workers`` kept the pool's size at start, and a host's empty pool went unremarked."""
    caplog.set_level("ERROR", logger=dragon_native._get_logger().name)
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    try:
        rec = Recorder(be)
        assert be.num_workers == 2
        first = fn_task(blocked, placement={"host": "n0"})
        await be.submit_tasks([first])

        def no_inbox(*args, **kwargs):
            raise RuntimeError("cannot make a channel on n0")

        monkeypatch.setattr(dragon_native, "Queue", no_inbox)
        assert await be.cancel_task(first["uid"]) is True  # its replacement cannot start
        await until(lambda: be.num_workers == 1)
        assert any("No pool worker is left on n0" in r.getMessage() for r in caplog.records)
        placed = fn_task(square, 2, placement={"host": "n0"})
        await be.submit_tasks([placed])
        assert await rec.wait(placed["uid"]) == ["FAILED"]
    finally:
        GATE.set()
        await be.shutdown()


async def test_group_whose_join_fails_has_its_ranks_killed(backend, dragon, monkeypatch):
    """With no timeout, the error went up as is: close() sends no SIGKILL, and reaps nothing."""
    monkeypatch.setattr(dragon.ProcessGroup, "join_error", FakeProcessGroupError("manager died"))
    rec = Recorder(backend)
    task = exe_task(
        "/bin/sleep", "30", task_backend_specific_kwargs={"process_templates": [(2, {})]}
    )
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    members = dragon.groups[-1].members
    await until(lambda: all(p.popen.poll() is not None for p in members))
    token = f"{worker_module.TOKEN_ENV}={backend._id}.{task['uid']}"
    assert token in [line for _, line, _ in dragon.reaped]


async def test_process_task_whose_check_fails_has_its_process_killed(backend, dragon, monkeypatch):
    poll = dragon_native.multi_join

    def failing(puids, timeout=None, join_all=False):
        if any(dragon.procs[p].target == "/bin/sleep" for p in puids):
            raise RuntimeError("Global Services went away")
        return poll(puids, timeout, join_all)

    monkeypatch.setattr(dragon_native, "multi_join", failing)
    rec = Recorder(backend)
    task = exe_task("/bin/sleep", "30")
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert "Global Services went away" in task["stderr"]
    proc = next(p for p in dragon.started if p.target == "/bin/sleep")
    await until(lambda: proc.popen.poll() is not None)


@pytest.mark.parametrize("soft, warned", [(45, True), (4096, False)])
async def test_start_warns_when_a_node_may_run_out_of_descriptors(
    dragon, tmp_path, monkeypatch, caplog, soft, warned
):
    """Two workers and four CPUs per node take 3 * 2 + 4 descriptors, on top of Dragon's own."""
    monkeypatch.setattr(dragon_native.resource, "getrlimit", lambda which: (soft, 1 << 20))
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    be = DragonNativeExecutionBackend(workers_per_node=2, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    await be.shutdown()
    assert any("ulimit -n" in r.getMessage() for r in caplog.records) is warned


async def test_shutdown_gives_all_task_threads_one_deadline(backend, monkeypatch):
    """One after another, stuck threads would cost the deadline each: hours at scale."""
    monkeypatch.setattr(dragon_native, "_STOP_THREADS", 0.4)
    for i in range(5):
        rec = dragon_native._Task(f"task.stuck{i}", {}, "process", None, "token")
        rec.thread = threading.Thread(target=GATE.wait, args=(30,), daemon=True)
        rec.thread.start()
        backend._tasks[rec.uid] = rec
    t0 = time.monotonic()
    await backend.shutdown()
    assert time.monotonic() - t0 < 1.5


async def test_shutdown_cancels_running_and_queued_tasks_and_stops_the_pool(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, kill_grace=0.2)
    be._work_dir = str(tmp_path)
    await be
    rec = Recorder(be)
    tasks = [fn_task(blocked) for _ in range(3)] + [exe_task("/bin/sleep", "30")]
    await be.submit_tasks(tasks)
    await until(lambda: be._tasks[tasks[3]["uid"]].puids)
    t0 = time.monotonic()
    await be.shutdown()
    assert time.monotonic() - t0 < 10
    for task in tasks:
        assert [s for u, s, _ in rec.records if u == task["uid"]] == ["RUNNING", "CANCELED"]
    assert all(p.done.is_set() for p in dragon.workers())
    assert be._results.destroyed
    assert not any(t.is_alive() for t in be._threads)
    with pytest.raises(RuntimeError):
        await be.submit_tasks([fn_task(square, 1)])


async def test_shutdown_ends_a_large_pool_together(dragon, tmp_path):
    """At 20 ms a request, stopping, joining, killing and destroying one worker at a time cost
    seconds per hundred workers: with 768, the close did not end in 120 s."""
    be = DragonNativeExecutionBackend(
        workers_per_node=128, inline_stdio=False, kill_grace=0.2, max_process_ranks=16
    )
    be._work_dir = str(tmp_path)
    await be
    Recorder(be)
    busy = [fn_task(blocked) for _ in range(16)]
    exes = [exe_task("/bin/sleep", "30") for _ in range(16)]
    await be.submit_tasks(busy + exes)
    await until(lambda: len(be._watched) == 16)
    dragon.latency = 0.02
    t0 = time.monotonic()
    await be.shutdown()
    took = time.monotonic() - t0
    assert took < 2.5, be._stop_phases
    assert all(p.done.is_set() for p in dragon.workers())
    assert sum(1 for p in dragon.workers() if p.code == -signal.SIGKILL) == 16
    sleeps = [p for p in dragon.started if p.target == "/bin/sleep"]
    await until(lambda: all(p.popen.poll() == -signal.SIGTERM for p in sleeps))
    assert all(q.destroyed for q in [w.inbox for w in be._workers.values()] + [be._results])
    assert {"processes", "reap", "groups", "threads", "queues", "total"} <= set(be._stop_phases)


async def test_shutdown_reaps_what_the_tasks_left_once_per_node(backend, dragon):
    tasks = [fn_task(blocked) for _ in range(3)] + [exe_task("/bin/sleep", "30") for _ in range(3)]
    await backend.submit_tasks(tasks)
    await until(lambda: len(backend._watched) == 3)
    before = len(dragon.reaped)
    await backend.shutdown()
    prefix = f"{worker_module.TOKEN_ENV}={backend._id}."
    assert sorted(dragon.reaped[before:]) == [("n0", prefix, "KILL"), ("n1", prefix, "KILL")]


async def test_shutdown_kills_a_worker_that_does_not_stop(dragon, tmp_path, monkeypatch):
    monkeypatch.setattr(dragon_native, "_STOP_WORKERS", 0.3)
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    deaf, other = list(be._workers.values())
    put = deaf.inbox.put
    deaf.inbox.put = lambda obj, *args, **kwargs: None if obj is None else put(obj, *args, **kwargs)
    t0 = time.monotonic()
    await be.shutdown()
    assert 0.3 <= time.monotonic() - t0 < 2.0
    assert (deaf.proc.code, other.proc.code) == (-signal.SIGKILL, 0)
    put(None)  # the fake worker's thread


async def test_shutdown_lets_only_a_window_of_processes_out_at_once(dragon, tmp_path, monkeypatch):
    """768 workers told to stop at once wedged Global Services, and the close never ended."""
    monkeypatch.setattr(dragon_native, "_STOP_WINDOW", 4)
    monkeypatch.setattr(dragon_native, "_STOP_WORKERS", 0.2)
    be = DragonNativeExecutionBackend(workers_per_node=8, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    told: dict = {}
    puts = {}
    for w in be._workers.values():  # workers that ignore their stop, and get SIGKILL
        puts[w.wid] = put = w.inbox.put

        def deaf(obj, *args, _wid=w.wid, _put=put, **kwargs):
            if obj is None:
                told.setdefault(_wid, time.monotonic())
                return None
            return _put(obj, *args, **kwargs)

        w.inbox.put = deaf
    t0 = time.monotonic()
    await be.shutdown()
    took = time.monotonic() - t0
    workers = list(be._workers.values())
    assert all(w.proc.code == -signal.SIGKILL for w in workers)
    assert len(told) == 16 and took >= 16 / 4 * 0.2
    for at in told.values():
        out = [w for w in workers if told[w.wid] <= at < w.proc.exited_at]
        assert len(out) <= 4
    for put in puts.values():
        put(None)  # the fake workers' threads


async def test_shutdown_kills_a_process_that_ignores_sigterm_after_kill_grace(
    backend, dragon, tmp_path
):
    # The SIGTERM must come after the trap: a loaded machine can start the shell late.
    trapped = tmp_path / "trapped"
    task = exe_task("/bin/sh", "-c", f"trap '' TERM; : >{trapped}; exec sleep 30")
    await backend.submit_tasks([task])
    await until(trapped.exists)
    t0 = time.monotonic()
    await backend.shutdown()
    assert 0.5 <= time.monotonic() - t0 < 3.0
    proc = next(p for p in dragon.started if p.target == "/bin/sh" and "trap" in p.args[1])
    assert proc.popen.wait(5) == -signal.SIGKILL


async def test_shutdown_stops_waiting_for_a_process_that_outlives_its_sigkill(
    backend, dragon, monkeypatch, caplog
):
    monkeypatch.setattr(dragon_native, "_STOP_KILLS", 0.3)
    caplog.set_level("WARNING", logger=dragon_native._get_logger().name)
    task = exe_task("/bin/sleep", "30")
    await backend.submit_tasks([task])
    await until(lambda: len(backend._watched) == 1)
    proc = next(p for p in dragon.started if p.target == "/bin/sleep")
    signal_all = backend._signal_all
    monkeypatch.setattr(
        backend, "_signal_all", lambda pool, puids, sig: signal_all(pool, puids, 0)
    )  # every signal is lost
    t0 = time.monotonic()
    await backend.shutdown()
    try:
        assert time.monotonic() - t0 < 3.0
        assert any("did not exit" in r.getMessage() for r in caplog.records)
        assert proc.popen.poll() is None
    finally:
        proc.popen.kill()


async def test_worker_launch_after_shutdown_starts_nothing(backend, dragon):
    """A launch still queued when the pool stops must not leave a process behind."""
    await backend.shutdown()
    started = len(dragon.started)
    w = backend._new_worker("n0", (0,), (), initial=False)
    backend._launch_worker(w)
    assert len(dragon.started) == started and w.inbox is None


async def test_worker_that_never_starts_fails_the_start(dragon, monkeypatch):
    def broken_start(self):
        raise RuntimeError("no such policy")

    monkeypatch.setattr(dragon.Process, "start", broken_start)
    be = DragonNativeExecutionBackend(workers_per_node=1)
    with pytest.raises(RuntimeError, match="failed to start"):
        await be


async def test_concurrent_first_submits_start_one_pool(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    first, second = fn_task(square, 1), fn_task(square, 2)
    try:
        await asyncio.gather(be.submit_tasks([first]), be.submit_tasks([second]))
        assert len(dragon.workers()) == 2
        assert await rec.wait(first["uid"]) == ["DONE"]
        assert await rec.wait(second["uid"]) == ["DONE"]
    finally:
        await be.shutdown()


def test_backend_started_on_another_loop_delivers_on_the_submitting_one(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    asyncio.run(be._async_init())

    async def main():
        rec = Recorder(be)
        task = fn_task(square, 2)
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        await be.shutdown()

    asyncio.run(main())


def test_state_for_a_closed_loop_reaches_the_next_loop(dragon, tmp_path):
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    asyncio.run(be._async_init())
    held = fn_task(square, 1)
    be._emit(dragon_native._Task(held["uid"], held, "pool", None, "t"), "DONE", {"return_value": 1})

    async def main():
        rec = Recorder(be)
        task = fn_task(square, 2)
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        assert await rec.wait(held["uid"]) == ["DONE"]
        await be.shutdown()

    asyncio.run(main())


def test_flush_left_on_a_loop_that_closed_does_not_hold_later_states(dragon, tmp_path):
    """The flush was scheduled while the loop was open, and the loop closed before it ran."""
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False)
    be._work_dir = str(tmp_path)
    first = asyncio.new_event_loop()
    first.run_until_complete(be._async_init())
    held = fn_task(square, 1)
    be._emit(dragon_native._Task(held["uid"], held, "pool", None, "t"), "DONE", {"return_value": 1})
    first.close()

    async def main():
        rec = Recorder(be)
        task = fn_task(square, 2)
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"]) == ["DONE"]
        assert await rec.wait(held["uid"]) == ["DONE"]
        await be.shutdown()

    asyncio.run(main())


# ============================================================================
# The relay
# ============================================================================


async def test_a_slow_client_trades_tasks_with_the_relay_in_batches(dragon, tmp_path):
    """The client's queue calls are what a busy client process starves, and there are far fewer of
    them than tasks.

    Each get takes 10 ms here, as one can next to a thread that holds the GIL: one put and one get
    per task made the pool start some 50 tasks a second there.
    """
    be = DragonNativeExecutionBackend(workers_per_node=8, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    rec = Recorder(be)
    calls = {"get": 0, "put": 0}
    get, put = be._inbound.get, be._control.put

    def slow_get(*args, **kwargs):
        calls["get"] += 1
        time.sleep(0.01)
        return get(*args, **kwargs)

    def counted_put(*args, **kwargs):
        calls["put"] += 1
        return put(*args, **kwargs)

    be._inbound.get, be._control.put = slow_get, counted_put
    tasks = [fn_task(square, i) for i in range(400)]
    try:
        await be.submit_tasks(tasks)
        for task in tasks:
            assert await rec.wait(task["uid"]) == ["DONE"]
    finally:
        await be.shutdown()
    assert [t["return_value"] for t in tasks] == [i * i for i in range(400)]
    assert calls["get"] < len(tasks) / 4 and calls["put"] < len(tasks) / 4, calls


def test_relay_forwards_what_it_has_in_one_batch(dragon):
    results, control, inbound = dragon.Queue(4096), dragon.Queue(16), dragon.Queue(1)
    for i in range(5):
        results.put(cloudpickle.dumps(("message", i)))
    relay = threading.Thread(
        target=worker_module.relay_main,
        args=(control, results, inbound, 0.05, 1.0, 0.001),
        daemon=True,
    )
    relay.start()
    batch, drained_at = cloudpickle.loads(inbound.get(timeout=5))
    assert [cloudpickle.loads(raw)[1] for raw in batch] == [0, 1, 2, 3, 4]
    assert drained_at is not None
    results.put(None)
    control.put(None)
    while (raw := inbound.get(timeout=5)) is not None:
        assert cloudpickle.loads(raw)[0] == []  # idle: no messages, the time it found none
        control.put(cloudpickle.dumps([("ack",)]))
    relay.join(5)
    assert not relay.is_alive()


def test_relay_forwards_the_next_batch_once_the_client_has_handled_the_last(dragon):
    """What comes meanwhile waits, so the next batch holds all of it."""
    results, control, inbound = dragon.Queue(4096), dragon.Queue(16), dragon.Queue(1)
    relay = threading.Thread(
        target=worker_module.relay_main,
        args=(control, results, inbound, 5.0, 1.0, 0.001),
        daemon=True,
    )
    relay.start()
    results.put(cloudpickle.dumps(("message", 0)))
    assert len(cloudpickle.loads(inbound.get(timeout=5))[0]) == 1
    for i in (1, 2, 3):
        results.put(cloudpickle.dumps(("message", i)))
    with pytest.raises(queue.Empty):
        inbound.get(timeout=0.2)
    control.put(cloudpickle.dumps([("ack",)]))
    batch, _ = cloudpickle.loads(inbound.get(timeout=5))
    assert [cloudpickle.loads(raw)[1] for raw in batch] == [1, 2, 3]
    control.put(None)
    results.put(None)
    assert inbound.get(timeout=5) is None
    relay.join(5)


def no_room_on(be, room):
    """Make a put on the relay's queue raise the full-pool error until ``room()``, as on a client
    node whose memory pool is full."""
    put = be._control.put

    def full_put(obj, block=True, timeout=None, flush=False):
        if not room():
            raise PoolFullError("pool is full")
        put(obj, block, timeout)

    be._control.put = full_put


async def test_a_relay_queue_with_no_room_holds_tasks_without_blocking_the_loop(backend):
    """The client used to wait for room on the asyncio loop, for up to PUT_PATIENCE, and then took
    the relay, which was fine, for lost: every pool task failed from then on, even once the pool had
    room again."""
    rec = Recorder(backend)
    room = threading.Event()
    no_room_on(backend, room.is_set)
    tasks = [fn_task(square, i) for i in range(8)]
    t0 = time.monotonic()
    await backend.submit_tasks(tasks)
    assert time.monotonic() - t0 < 0.5
    await asyncio.sleep(0.3)
    assert not [s for _, s, _ in rec.records if s in rec.terminal]
    room.set()
    for task in tasks:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert [t["return_value"] for t in tasks] == [i * i for i in range(8)]
    assert backend._relay_error is None


async def test_tasks_that_wait_out_a_full_relay_queue_fail_and_later_ones_run(backend, monkeypatch):
    """Only the tasks that waited out PUT_PATIENCE fail; their workers take the next."""
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 0.3)
    rec = Recorder(backend)
    room = threading.Event()
    no_room_on(backend, room.is_set)
    early = [fn_task(square, i) for i in range(3)]
    await backend.submit_tasks(early)
    for task in early:
        assert await rec.wait(task["uid"]) == ["FAILED"]
        assert "had no room" in task["stderr"]
    room.set()
    late = [fn_task(square, i) for i in range(6)]
    await backend.submit_tasks(late)
    for task in late:
        assert await rec.wait(task["uid"]) == ["DONE"]
    assert backend._relay_error is None
    assert sorted(w.state for w in backend._workers.values()) == ["idle"] * 4


async def test_a_stalled_node_holds_up_neither_other_nodes_nor_results(
    dragon, tmp_path, monkeypatch
):
    """One relay thread made every put in turn and handled the client's acknowledgements: an inbox
    that took nothing held every other worker's tasks, and every result, for _SEND_TIMEOUT."""
    monkeypatch.setattr(dragon_native, "_SEND_TIMEOUT", 3.0)  # before the relay starts with it
    be = DragonNativeExecutionBackend(workers_per_node=1, inline_stdio=False, kill_grace=0.5)
    be._work_dir = str(tmp_path)
    await be
    rec = Recorder(be)
    stalled = next(w for w in be._workers.values() if w.host == "n0")
    release = threading.Event()

    def stalled_put(obj, block=True, timeout=None, flush=False):
        if obj is not None:  # not the fake kill's stop message
            release.wait(timeout)
        raise queue.Full

    monkeypatch.setattr(stalled.inbox, "put", stalled_put)
    try:
        await be.submit_tasks([fn_task(square, 1, placement={"host": "n0"})])
        fast = [fn_task(square, i, placement={"host": "n1"}) for i in range(5)]
        t0 = time.monotonic()
        await be.submit_tasks(fast)
        for task in fast:
            assert await rec.wait(task["uid"]) == ["DONE"]
        assert time.monotonic() - t0 < 1.5
    finally:
        release.set()
        await be.shutdown()


async def test_a_stalled_inbox_holds_up_no_other_worker_on_its_node(dragon, tmp_path, monkeypatch):
    """As one relay thread used to do for every node, and then one per node did for its own."""
    monkeypatch.setattr(dragon_native, "_SEND_TIMEOUT", 3.0)  # before the relay starts with it
    be = DragonNativeExecutionBackend(workers_per_node=2, inline_stdio=False, kill_grace=0.5)
    be._work_dir = str(tmp_path)
    await be
    rec = Recorder(be)
    stalled, healthy = be._idle[("n0", ())]
    release = threading.Event()

    def stalled_put(obj, block=True, timeout=None, flush=False):
        if obj is not None:  # not the fake kill's stop message
            release.wait(timeout)
        raise queue.Full

    monkeypatch.setattr(stalled.inbox, "put", stalled_put)
    try:
        held = fn_task(square, 1, placement={"host": "n0"})
        await be.submit_tasks([held])
        assert be._tasks[held["uid"]].worker is stalled
        others = [fn_task(square, i, placement={"host": "n0"}) for i in range(4)]
        t0 = time.monotonic()
        await be.submit_tasks(others)
        for task in others:
            assert await rec.wait(task["uid"]) == ["DONE"]
        assert time.monotonic() - t0 < 1.5
        assert {be._tasks.get(t["uid"]) for t in others} == {None}
    finally:
        release.set()
        await be.shutdown()


async def test_tasks_waiting_for_room_hold_no_relay_thread(
    dragon, tmp_path, monkeypatch, pool_full
):
    """A task that found the pool full held one of the node's few sender threads while it waited:

    with more workers than threads, the last tasks failed only after several PUT_PATIENCEs.
    """
    be = DragonNativeExecutionBackend(workers_per_node=8, inline_stdio=False)
    be._work_dir = str(tmp_path)
    await be
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 0.5)
    rec = Recorder(be)
    for w in be._workers.values():
        if w.host == "n0":
            monkeypatch.setattr(w.inbox, "put", full_until(w.inbox, lambda: True))
    try:
        tasks = [fn_task(square, i, placement={"host": "n0"}) for i in range(8)]
        t0 = time.monotonic()
        await be.submit_tasks(tasks)
        for task in tasks:
            assert await rec.wait(task["uid"]) == ["FAILED"]
        assert 0.5 <= time.monotonic() - t0 < 0.9
        assert worker_module.RELAY_SENDERS < len(tasks)
    finally:
        await be.shutdown()


def test_relay_forwards_without_an_acknowledgement_after_ten_idle_intervals(dragon):
    """A lost or late acknowledgement held every result for good."""
    results, control, inbound = dragon.Queue(4096), dragon.Queue(16), dragon.Queue(1)
    relay = threading.Thread(
        target=worker_module.relay_main,
        args=(control, results, inbound, 0.05, 1.0, 0.001),
        daemon=True,
    )
    relay.start()
    results.put(cloudpickle.dumps(("message", 0)))
    assert len(cloudpickle.loads(inbound.get(timeout=5))[0]) == 1
    t0 = time.monotonic()
    results.put(cloudpickle.dumps(("message", 1)))
    batch, _ = cloudpickle.loads(inbound.get(timeout=5))  # no acknowledgement was sent
    assert [cloudpickle.loads(raw)[1] for raw in batch] == [1]
    assert time.monotonic() - t0 >= 0.3
    control.put(None)
    results.put(None)
    while inbound.get(timeout=5) is not None:
        pass
    relay.join(5)
    assert not relay.is_alive()


def test_relay_waits_out_a_full_pool_for_its_results_and_stays_up(dragon, pool_full):
    """A full pool used to end the relay after PUT_PATIENCE, and with it every pool task."""
    results, control, inbound = dragon.Queue(4096), dragon.Queue(16), dragon.Queue(1)
    room = threading.Event()
    put = inbound.put

    def full_put(obj, block=True, timeout=None, flush=False):
        if not room.is_set():
            raise PoolFullError("pool is full")
        put(obj, block, timeout)

    inbound.put = full_put
    relay = threading.Thread(
        target=worker_module.relay_main,
        args=(control, results, inbound, 0.05, 1.0, 0.001, 0.1),
        daemon=True,
    )
    relay.start()
    results.put(cloudpickle.dumps(("message", 0)))
    time.sleep(0.5)  # five times its patience
    assert relay.is_alive()
    room.set()
    batch, _ = cloudpickle.loads(inbound.get(timeout=5))
    assert [cloudpickle.loads(raw)[1] for raw in batch] == [0]
    control.put(None)
    results.put(None)
    while inbound.get(timeout=5) is not None:
        control.put(cloudpickle.dumps([("ack",)]))
    relay.join(5)


async def test_a_repeat_with_other_work_joins_with_a_warning(backend, caplog):
    """The uid decides, as in a Session; a repeat that would run something else is not silent."""
    seen = record_states(backend)
    first = fn_task(blocked)
    same = dict(fn_task(blocked), uid=first["uid"])
    other = dict(fn_task(square, 3), uid=first["uid"])
    with caplog.at_level(logging.WARNING):
        await backend.submit_tasks([first, same])
        assert "another function or executable" not in caplog.text
        await backend.submit_tasks([other])
    assert "another function or executable" in caplog.text
    GATE.set()
    await until(lambda: len(seen) == 6)
    assert other["return_value"] == "released"


async def test_group_whose_join_fails_before_its_timeout_is_not_reported_as_timed_out(
    backend, dragon, monkeypatch
):
    """Any join error counted as a timeout when the task had one: the kill and second join that
    followed then succeeded, and the task failed with a TimeoutError."""
    join = dragon.ProcessGroup.join
    calls = []

    def fails_once(self, timeout=None):
        calls.append(timeout)
        if len(calls) == 1:
            raise FakeProcessGroupError("manager died")
        return join(self, timeout)

    monkeypatch.setattr(dragon.ProcessGroup, "join", fails_once)
    rec = Recorder(backend)
    task = exe_task(
        "true", task_backend_specific_kwargs={"process_templates": [(2, {})], "timeout": 30}
    )
    await backend.submit_tasks([task])
    assert await rec.wait(task["uid"]) == ["FAILED"]
    assert isinstance(task["exception"], FakeProcessGroupError)


async def test_a_relay_that_dies_fails_the_pool_tasks_and_new_ones(backend):
    """Processes do not need the relay, and still run."""
    rec = Recorder(backend)
    running = fn_task(blocked)
    await backend.submit_tasks([running])
    await until(lambda: backend._tasks[running["uid"]].state == "running")
    backend._relay._exit(-9)
    assert await rec.wait(running["uid"]) == ["FAILED"]
    assert "relay process exited with code -9" in running["stderr"]
    late, executable = fn_task(square, 2), exe_task("true")
    function_process = fn_task(square, 2, task_backend_specific_kwargs={"process_template": {}})
    await backend.submit_tasks([late, executable, function_process])
    assert await rec.wait(late["uid"]) == ["FAILED"]
    assert "relay" in late["stderr"]
    assert await rec.wait(function_process["uid"]) == ["FAILED"]  # at once: its result needs it
    assert "relay" in function_process["stderr"]
    assert await rec.wait(executable["uid"]) == ["DONE"]


async def test_a_relay_that_dies_while_the_pool_starts_fails_the_start_at_once(
    dragon, tmp_path, monkeypatch
):
    """A relay that dies while the pool starts fails the start once its death is seen.

    The pool's READY messages come through the relay: the start used to wait for them until
    ``worker_start_timeout``, 300 s by default (20 here).
    """
    monkeypatch.setattr(worker_module, "relay_main", lambda *args: None)
    be = DragonNativeExecutionBackend(
        workers_per_node=1, inline_stdio=False, worker_start_timeout=20.0
    )
    be._work_dir = str(tmp_path)
    t0 = time.monotonic()
    with pytest.raises(RuntimeError, match="relay process exited with code 0 before the pool"):
        await be
    assert time.monotonic() - t0 < 5.0


# ============================================================================
# Task callback contract
# ============================================================================


@pytest.mark.result_contract
async def test_stdout_and_stderr_are_strings_after_done_and_failed(backend):
    """On every path, with no output and when the backend itself failed the task."""
    rec = Recorder(backend)
    done = fn_task(square, 2)
    failed = fn_task(boom)
    dead = fn_task(blocked)
    invalid = fn_task(square, 2, placement={"host": "no-such-host"})
    executable = exe_task("true")
    await backend.submit_tasks([done, failed, dead, invalid, executable])
    backend._tasks[dead["uid"]].worker.proc._exit(-9)
    for task in (done, failed, dead, invalid, executable):
        await rec.wait(task["uid"])
        assert isinstance(task["stdout"], str) and isinstance(task["stderr"], str), task


@pytest.mark.result_contract
async def test_a_task_gets_one_terminal_state(backend):
    rec = Recorder(backend)
    tasks = [fn_task(square, n) for n in range(8)] + [exe_task("true")]
    await backend.submit_tasks(tasks)
    for task in tasks:
        assert len(await rec.wait(task["uid"])) == 1


# ============================================================================
# Worker-side code
# ============================================================================


def test_worker_call_runs_sync_and_async():
    assert worker_module.call(square, (3,), {}) == 9
    assert worker_module.call(asquare, (4,), {}) == 16


def test_worker_pack_replaces_an_unpicklable_value():
    msg = cloudpickle.loads(
        worker_module.pack(("done", 1, "u", True, threading.Lock(), None, "", ""), 4)
    )
    assert msg[3] is False and "cannot pickle" in str(cloudpickle.loads(msg[4]))


def test_worker_pack_keeps_the_value_apart_from_the_message():
    """The client must be able to load the message even when it cannot load the value."""
    msg = cloudpickle.loads(worker_module.pack(("result", "u", True, NoLoad(), None), 3))
    assert msg[:3] == ("result", "u", True) and isinstance(msg[3], bytes)
    assert dragon_native._load_value(msg)[2:4] != (True, None)
    ok, value = dragon_native._load_value(msg)[2:4]
    assert ok is False and "cannot unpickle" in str(value)


def test_worker_run_task_captures_output_inline():
    """Descriptors 1 and 2 are redirected, so C code and child processes are captured too.

    The test writes to descriptor 1 directly: pytest replaces ``sys.stdout`` with its own object.
    """

    def chatty():
        os.write(1, b"to stdout\n")
        os.system("echo from-a-child >&2")
        return 5

    ok, value, tb, out, err = worker_module.run_task("tok", chatty, (), {}, None, None, True)
    assert (ok, value, out, err) == (True, 5, "to stdout\n", "from-a-child\n")
    assert worker_module.TOKEN_ENV not in os.environ


def test_worker_run_task_captures_what_c_code_left_in_its_buffer():
    """C's stdout is fully buffered on a file: unflushed, it would go out with the next task."""
    libc = ctypes.CDLL(None)

    def from_c():
        libc.puts(b"from C")

    ok, _, _, out, _ = worker_module.run_task("tok", from_c, (), {}, None, None, True)
    assert (ok, out) == (True, "from C\n")


def test_exec_script_makes_missing_output_directories(tmp_path):
    """The work directory may exist only on the client's node."""
    out, err = tmp_path / "a" / "b" / "t.stdout", tmp_path / "c" / "t.stderr"
    code = subprocess.call(
        ["/bin/sh", "-c", worker_module.EXEC_SCRIPT, "sh", str(out), str(err)]
        + ["/bin/sh", "-c", "echo out; echo err >&2"]
    )
    assert (code, out.read_text(), err.read_text()) == (0, "out\n", "err\n")


class PoolFullError(Exception):
    pass


class FullPool:
    """A result queue that raises ``error`` on its first ``failures`` puts, and on large items."""

    def __init__(self, error, failures=0, limit=10**6):
        self.error, self.failures, self.limit, self.items = error, failures, limit, []
        self.flushed = None

    def put(self, raw, flush=False):
        if self.failures > 0 or len(raw) > self.limit:
            self.failures -= 1
            raise self.error
        self.items.append(cloudpickle.loads(raw))
        self.flushed = flush


def done_message(value):
    return (worker_module.DONE, 1, "u", True, value, None, "out", "err", 0.0)


@pytest.fixture
def pool_full(monkeypatch):
    monkeypatch.setattr(worker_module, "PoolFull", PoolFullError)


def test_worker_waits_for_room_on_a_full_pool(pool_full):
    """A finished task used to fail, and its worker die, when other results filled the pool."""
    results = FullPool(PoolFullError("pool is full"), failures=3)
    worker_module.send(results, done_message(5), 4)
    msg = dragon_native._load_value(results.items[0])
    assert msg == (worker_module.DONE, 1, "u", True, 5, None, "out", "err", 0.0)


def test_worker_reports_a_pool_that_stays_full(pool_full, monkeypatch):
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 0.05)
    results = FullPool(PoolFullError("pool is full"), limit=1000)
    worker_module.send(results, done_message(b"x" * 2000), 4)
    msg = dragon_native._load_value(results.items[0])
    assert msg[3] is False and "pool is full" in str(msg[4])
    assert msg[6:] == ("", "", 0.0)


def test_function_process_flushes_its_result_before_it_exits():
    """A remote put returns once Dragon's transport has the result, unless it is flushed.

    Without the flush, the client could not tell a late result from a missing one.
    """
    results = FullPool(RuntimeError("unused"))
    worker_module.run_function_process(results, "u", square, (3,), {}, None, None)
    assert dragon_native._load_value(results.items[0]) == (worker_module.RESULT, "u", True, 9, None)
    assert results.flushed is True


def test_worker_reports_a_result_that_can_never_fit_at_once(pool_full):
    results = FullPool(RuntimeError("REQUESTED_SIZE_TOO_LARGE"), failures=1)
    t0 = time.monotonic()
    worker_module.send(results, (worker_module.RESULT, "u", True, 5, None), 3)
    assert time.monotonic() - t0 < 1
    msg = dragon_native._load_value(results.items[0])
    assert msg[2] is False and "REQUESTED_SIZE_TOO_LARGE" in str(msg[3])


def test_worker_run_task_appends_captured_output_to_files(tmp_path):
    def chatty():
        os.write(1, b"to stdout\n")
        os.write(2, b"to stderr\n")
        return 5

    out, err = str(tmp_path / "sub" / "u.stdout"), str(tmp_path / "sub" / "u.stderr")
    ok, value, tb, out_path, err_path = worker_module.run_task(
        "tok", chatty, (), {}, out, err, False
    )
    assert (ok, value, out_path, err_path) == (True, 5, out, err)
    assert open(out).read() == "to stdout\n" and open(err).read() == "to stderr\n"


def test_worker_run_task_with_a_path_it_cannot_write_fails_only_the_task():
    """It used to raise out of the worker, which cost a worker per task."""
    path = "/proc/no-such-dir/u"
    ok, value, tb, out, err = worker_module.run_task("tok", square, (2,), {}, path, path, False)
    assert (ok, out, err) == (False, "", "") and isinstance(value, OSError) and "Traceback" in tb
    assert worker_module.TOKEN_ENV not in os.environ


def test_worker_run_task_survives_a_task_that_removes_its_directory(tmp_path):
    """A task that succeeded used to be reported as a dead worker."""
    gone = tmp_path / "gone"
    gone.mkdir()

    def leaves_nothing():
        os.chdir(str(gone))
        gone.rmdir()
        return 7

    cwd = os.getcwd()
    ok, value, *_ = worker_module.run_task("tok", leaves_nothing, (), {}, None, None, False)
    assert (ok, value, os.getcwd()) == (True, 7, cwd)


@pytest.mark.skipif(sys.platform != "linux", reason="reads /proc and uses GNU grep's -z")
def test_reap_script_kills_the_processes_that_carry_the_token():
    token = f"{worker_module.TOKEN_ENV}=reap-test.{os.getpid()}"
    name, value = token.split("=", 1)
    marked = subprocess.Popen(["/bin/sleep", "30"], env={**os.environ, name: value})
    other = subprocess.Popen(["/bin/sleep", "30"])
    try:
        subprocess.run(
            ["/bin/sh", "-c", worker_module.REAP_SCRIPT, "reap", token, "KILL"], check=True
        )
        assert marked.wait(timeout=5) == -signal.SIGKILL
        assert other.poll() is None
    finally:
        marked.kill()
        other.kill()
        marked.wait()
        other.wait()


def test_worker_run_task_restores_cwd_and_sets_the_token(tmp_path):
    def wander():
        os.chdir(str(tmp_path))
        return os.environ[worker_module.TOKEN_ENV]

    cwd = os.getcwd()
    ok, value, *_ = worker_module.run_task("tok-1", wander, (), {}, None, None, False)
    assert (ok, value, os.getcwd()) == (True, "tok-1", cwd)


# ============================================================================
# Real Dragon runtime (``dragon python -m pytest``)
# ============================================================================


needs_runtime = pytest.mark.skipif(
    "DRAGON_MY_PUID" not in os.environ,
    reason="needs a running Dragon runtime (dragon python -m pytest)",
)


@needs_runtime
async def test_real_runtime_mixed_tasks(tmp_path):
    """Function, async function, placed function, executable and a group on a real runtime."""
    from dragon.infrastructure.policy import Policy
    from dragon.native.machine import current

    # Dragon's workers cannot import this test module: send its functions by value.
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    be = await DragonNativeExecutionBackend(workers_per_node=4)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    host = current().hostname
    placed = Policy(placement=Policy.Placement.HOST_NAME, host_name=host)
    tasks = [
        fn_task(square, 7),
        fn_task(asquare, 8),
        fn_task(square, 3, task_backend_specific_kwargs={"process_template": {"policy": placed}}),
        exe_task("/bin/echo", "hello"),
        exe_task(
            "/bin/sh",
            "-c",
            "echo $$",
            task_backend_specific_kwargs={"process_templates": [(2, {})]},
        ),
        fn_task(boom),
    ]
    try:
        await be.submit_tasks(tasks)
        states = [(await rec.wait(t["uid"], 120))[0] for t in tasks]
        assert states == ["DONE"] * 5 + ["FAILED"], [t.get("exception") for t in tasks]
        assert [t["return_value"] for t in tasks[:3]] == [49, 64, 9]
        assert tasks[3]["stdout"] == "hello\n"
        assert len(tasks[4]["stdout"].split()) == 2
    finally:
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])


def starts_a_child(pidfile):
    """Start a child that outlives the task unless it is reaped, then wait for good."""
    child = subprocess.Popen(["/bin/sleep", "300"])
    with open(pidfile, "w") as f:
        f.write(str(child.pid))
    time.sleep(300)


def read_pid(pidfile):
    try:
        with open(pidfile) as f:
            return int(f.read())
    except (OSError, ValueError):
        return None


def alive(pid):
    """Whether ``pid`` runs; a zombie counts as gone."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


@needs_runtime
async def test_real_runtime_cancel_timeout_and_reaper(tmp_path):
    """Cancel and time out pool, process and group tasks; the children they left die too."""
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    be = await DragonNativeExecutionBackend(workers_per_node=2, kill_grace=1.0)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    pidfiles = [str(tmp_path / f"{name}.pid") for name in ("cancel", "timeout", "exe")]
    timeout = {"timeout": 5}
    cancelled = fn_task(starts_a_child, pidfiles[0])
    timed_out = fn_task(starts_a_child, pidfiles[1], task_backend_specific_kwargs=timeout)
    exe = exe_task(
        "/bin/sh",
        "-c",
        f"sleep 300 & echo $! > {pidfiles[2]}; wait",
        task_backend_specific_kwargs=timeout,
    )
    exe_cancelled = exe_task("/bin/sleep", "300")
    group = exe_task(
        "/bin/sleep",
        "300",
        task_backend_specific_kwargs={"process_templates": [(2, {})], "pmi": "none", **timeout},
    )
    try:
        await be.submit_tasks([cancelled, timed_out, exe, exe_cancelled, group])
        await until(lambda: read_pid(pidfiles[0]), 60)
        await until(lambda: be._tasks[exe_cancelled["uid"]].puids, 60)
        assert await be.cancel_task(cancelled["uid"]) is True
        assert await be.cancel_task(exe_cancelled["uid"]) is True
        for task in (timed_out, exe, group):
            assert await rec.wait(task["uid"], 120) == ["FAILED"]
            assert isinstance(task["exception"], TimeoutError), task["exception"]
        assert await rec.wait(cancelled["uid"]) == ["CANCELED"]
        assert await rec.wait(exe_cancelled["uid"]) == ["CANCELED"]
        children = [read_pid(path) for path in pidfiles]
        assert None not in children
        await until(lambda: not any(alive(pid) for pid in children), 30)
        after = fn_task(square, 5)
        await be.submit_tasks([after])
        assert await rec.wait(after["uid"], 60) == ["DONE"]
    finally:
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])


def spin_until(stop):
    """Run bytecode until ``stop``: a thread that always wants the GIL."""
    x = 0
    while not stop.is_set():
        for _ in range(1000):
            x += 1


@needs_runtime
async def test_real_runtime_busy_client_trades_with_the_relay_in_batches(tmp_path):
    """Next to a thread that never lets the GIL go, the pool used to start about 50 tasks a second.

    The client's queue calls are what that thread starves, so there must be far fewer than tasks.
    ``tests/performance/dragon_native_busy_client.py`` measures the rate.
    """
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    be = await DragonNativeExecutionBackend(workers_per_node=16)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    calls = {"get": 0, "put": 0}
    get, put = be._inbound.get, be._control.put

    def counted_get(*args, **kwargs):
        calls["get"] += 1
        return get(*args, **kwargs)

    def counted_put(*args, **kwargs):
        calls["put"] += 1
        return put(*args, **kwargs)

    be._inbound.get, be._control.put = counted_get, counted_put
    stop = threading.Event()
    tasks = [fn_task(square, i) for i in range(1000)]
    try:
        threading.Thread(target=spin_until, args=(stop,), daemon=True).start()
        t0 = time.monotonic()
        await be.submit_tasks(tasks)
        for task in tasks:
            assert await rec.wait(task["uid"], 120) == ["DONE"]
        rate = len(tasks) / (time.monotonic() - t0)
    finally:
        stop.set()
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])
    assert calls["get"] < len(tasks) / 3 and calls["put"] < len(tasks) / 3, (calls, rate)


def _small_pool():
    size = os.environ.get("DRAGON_DEFAULT_SEG_SZ")
    return size is not None and int(size) <= 1 << 30


@needs_runtime
@pytest.mark.skipif(
    not _small_pool(),
    reason="needs a small memory pool: DRAGON_DEFAULT_SEG_SZ=268435456 dragon python -m pytest",
)
async def test_real_runtime_an_argument_too_large_for_the_pool_fails_alone(tmp_path):
    """It used to take the relay for lost: every pool task failed, then and after."""
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    be = await DragonNativeExecutionBackend(workers_per_node=4)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    try:
        wids = set(be._workers)
        before = [fn_task(square, i) for i in range(4)]
        big = fn_task(len, b"x" * (int(os.environ["DRAGON_DEFAULT_SEG_SZ"]) + (64 << 20)))
        after = [fn_task(square, i) for i in range(8)]
        await be.submit_tasks(before + [big] + after)
        assert await rec.wait(big["uid"], 120) == ["FAILED"]
        assert "larger than Dragon's memory pool can hold" in str(big["exception"])
        for task in before + after:
            assert await rec.wait(task["uid"], 120) == ["DONE"]
        assert set(be._workers) == wids and be._relay_error is None
    finally:
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])


def fill_the_pool(q, error):
    """Put blobs on ``q`` until the pool has no room even for a small one; return how many."""
    held = 0
    for size in (16 << 20, 1 << 20, 64 << 10, 4 << 10, 512):
        blob = b"x" * size
        while True:
            try:
                q.put(blob, timeout=1)
            except error:
                break
            held += 1
    return held


@needs_runtime
@pytest.mark.skipif(
    not _small_pool(),
    reason="needs a small memory pool: DRAGON_DEFAULT_SEG_SZ=268435456 dragon python -m pytest",
)
async def test_real_runtime_a_full_pool_on_the_clients_node_is_waited_out(tmp_path, monkeypatch):
    """It used to block the asyncio loop for PUT_PATIENCE and then take the relay for lost: pool
    tasks failed for the rest of the session, even once the pool had room again."""
    from dragon.managed_memory import DragonPoolAllocationNotAvailable
    from dragon.native.queue import Queue

    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    monkeypatch.setattr(worker_module, "PUT_PATIENCE", 4.0)
    monkeypatch.setattr(dragon_native, "_RELAY_PATIENCE", 4.0)  # the relay's, from its start
    be = await DragonNativeExecutionBackend(workers_per_node=4)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    filler = Queue(maxsize=8192, block_size=256)  # small blocks: every blob takes pool memory
    held = 0
    try:
        warm = [fn_task(square, i) for i in range(4)]
        await be.submit_tasks(warm)
        for task in warm:
            assert await rec.wait(task["uid"], 60) == ["DONE"], task.get("stderr")
        held = fill_the_pool(filler, DragonPoolAllocationNotAvailable)
        t0 = time.monotonic()
        during = [fn_task(square, i) for i in range(4)]
        await be.submit_tasks(during)
        waited = time.monotonic() - t0
        for task in during:
            states = await rec.wait(task["uid"], 60)
            print("RESULT during", task["uid"], states, task.get("stderr", "")[:160])
            assert states in (["FAILED"], ["DONE"])
            assert "relay process" not in (task.get("stderr") or "")
        await asyncio.sleep(2.0)
        for _ in range(held):
            filler.get(timeout=10)
        held = 0
        after = [fn_task(square, i) for i in range(8)]
        await be.submit_tasks(after)
        for task in after:
            assert await rec.wait(task["uid"], 60) == ["DONE"], task.get("stderr")
        print(f"RESULT submit during the full pool returned after {waited:.2f} s")
        assert waited < 1.0
        assert be._relay_error is None
    finally:
        for _ in range(held):
            with contextlib.suppress(Exception):
                filler.get(timeout=1)
        with contextlib.suppress(Exception):
            filler.destroy()
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])


def returns_then_blocks_at_exit(x):
    """Return ``x * x``, then block the interpreter's exit for a minute."""
    import atexit  # noqa: PLC0415 - it runs in the task's own process
    import time as _time  # noqa: PLC0415

    atexit.register(_time.sleep, 60)
    return x * x


@needs_runtime
async def test_real_runtime_a_function_process_that_blocks_at_exit_is_reported_and_killed(
    tmp_path,
):
    """Its task waited for its exit, so a process stuck at exit held the caller's await for good."""
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    be = await DragonNativeExecutionBackend(workers_per_node=1, kill_grace=2.0)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    try:
        task = fn_task(
            returns_then_blocks_at_exit, 6, task_backend_specific_kwargs={"process_template": {}}
        )
        t0 = time.monotonic()
        await be.submit_tasks([task])
        assert await rec.wait(task["uid"], 60) == ["DONE"], task.get("stderr")
        reported = time.monotonic() - t0
        assert task["return_value"] == 36
        t1 = time.monotonic()
        await until(lambda: be._running_ranks == 0, 60)
        freed = time.monotonic() - t1
        print(f"RESULT reported after {reported:.2f} s, ranks freed {freed:.2f} s later")
        assert freed >= 1.0  # not before its kill_grace of 2 s after the result
        after = fn_task(square, 3, task_backend_specific_kwargs={"process_template": {}})
        await be.submit_tasks([after])
        assert await rec.wait(after["uid"], 60) == ["DONE"]
    finally:
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])


@needs_runtime
async def test_real_runtime_many_executables_at_once_share_a_few_threads(tmp_path):
    """A thread per running executable, each in a Global Services request, stalled Dragon at 512."""
    be = await DragonNativeExecutionBackend(workers_per_node=1, max_process_ranks=512)
    be._work_dir = str(tmp_path)
    rec = Recorder(be)
    tasks = [exe_task("/bin/sleep", "0.5") for _ in range(1024)]
    peak = threading.active_count()
    try:
        await be.submit_tasks(tasks)
        for task in tasks:
            assert await rec.wait(task["uid"], 120) == ["DONE"]
            peak = max(peak, threading.active_count())
    finally:
        await be.shutdown()
    assert peak < 64, peak


def sleep_long():
    time.sleep(300)


@needs_runtime
async def test_real_runtime_a_large_busy_pool_shuts_down_in_seconds(tmp_path):
    """Closing 768 workers did not end in 300 s: they stopped at once and Dragon wedged."""
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
    be = await DragonNativeExecutionBackend(workers_per_node=128, max_process_ranks=64)
    be._work_dir = str(tmp_path)
    tasks = [fn_task(sleep_long) for _ in range(32)] + [
        exe_task("/bin/sleep", "300") for _ in range(32)
    ]
    try:
        await be.submit_tasks(tasks)
        await until(lambda: len(be._watched) == 32, 60)
        await until(lambda: all(r.state == "running" for r in be._tasks.values()), 60)
        workers = [w.proc.puid for w in be._workers.values()]
        exes = list(be._watched)
        t0 = time.monotonic()
    finally:
        await be.shutdown()
        cloudpickle.unregister_pickle_by_value(sys.modules[__name__])
    assert time.monotonic() - t0 < 30, be._stop_phases
    exited, _ = dragon_native.multi_join(workers + exes, timeout=0, join_all=False)
    assert len(exited or ()) == len(workers + exes), be._stop_phases
