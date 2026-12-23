"""DragonExecutionBackend shutdown, tested without a Dragon install.

What shutdown must guarantee:
- every task the backend still tracks ends in a state the caller sees, once (none is left
  waiting forever);
- the monitor thread stops;
- backends that use this backend's Batch (dependents) are shut down before the Batch closes;
- a Batch that joined normally is never force-terminated;
- the event loop keeps running while the Batch closes.

These tests drive the real monitor thread against a fake Batch, like
test_backend_execution_dragon_monitor.py.
"""

import asyncio
import logging
import queue
import threading
import time
from unittest.mock import patch

import pytest

from rhapsody.backends.execution import _batch_monitor as monitor_module
from rhapsody.backends.execution import dragon as dragon_module
from rhapsody.backends.execution.dragon import DragonExecutionBackend

GRACE_S = 0.3  # shortened grace period for these tests


class FakeTaskCancelledError(Exception):
    """Stands in for dragon.workflows.batch.TaskCancelledError."""


class FakeBatch:
    """Batch with the lifecycle calls shutdown makes; records them in ``calls``.

    Like a real handle, ``poll()`` raises once the handle has joined. ``destroy()`` raises unless
    ``managed_lifecycle`` is set, as Dragon's does for a default Batch.
    """

    num_workers = 1
    num_managers = 1

    def __init__(self, managed_lifecycle=False):
        self.managed_lifecycle = managed_lifecycle
        self.completed_tuids = queue.Queue()
        self.calls = []
        self.join_delay = 0.0
        self.join_error = None
        self.joined = False

    def poll(self, timeout=None):
        if self.joined:
            raise RuntimeError("client request worker is not running")
        try:
            return self.completed_tuids.get(timeout=timeout)
        except queue.Empty:
            return None

    def join(self, timeout=None):
        self.calls.append("join")
        time.sleep(self.join_delay)
        if self.join_error is not None:
            raise self.join_error
        self.joined = True

    def destroy(self, timeout=None):
        self.calls.append("destroy")
        if not self.managed_lifecycle:
            raise RuntimeError("Batch.destroy() is only supported when managed_lifecycle=True")

    def terminate(self):
        self.calls.append("terminate")

    def log_dir(self):
        raise RuntimeError("task logs are disabled")


class FakeDoneBatchTask:
    """A batch task that completed with ``value``."""

    traceback = None

    def __init__(self, tuid, value=None):
        self.uid = tuid
        self.value = value

    def get(self, block=True):
        return self.value

    def get_stdout(self, block=False):
        return ""

    def get_stderr(self, block=False):
        return ""


class FakeDependent:
    """A backend that uses the owner's Batch; records when it is shut down."""

    def __init__(self, calls, error=None):
        self.calls = calls
        self.error = error
        self.shutdowns = 0

    async def shutdown(self):
        self.shutdowns += 1
        self.calls.append("dependent")
        if self.error is not None:
            raise self.error


def make_backend(batch):
    with patch.object(dragon_module, "Batch", return_value=batch):
        backend = DragonExecutionBackend()
    backend.SHUTDOWN_GRACE_S = GRACE_S
    return backend


@pytest.fixture
def batch():
    return FakeBatch()


@pytest.fixture
def backend(batch):
    """Backend on ``batch``; makes sure no monitor thread outlives the test."""
    with patch.object(monitor_module, "TaskCancelledError", FakeTaskCancelledError):
        backend = make_backend(batch)
        yield backend
        # Stop a monitor thread the code under test failed to stop, so it cannot leak.
        backend._monitor._shutdown_event.set()
        backend._monitor._monitored_batches.clear()
        backend._monitor._pending_tuids.clear()
        if backend._monitor._thread is not None:
            backend._monitor._thread.join(timeout=5.0)


def track(backend, uid, batch_task):
    """Register a dispatched task the way build_task() does; return its description."""
    task_desc = {"uid": uid}
    backend._task_registry[uid] = {
        "uid": uid,
        "description": task_desc,
        "batch_task": batch_task,
        "is_native_function": True,
    }
    backend._monitor.register(batch_task, uid, read_logs=True)
    return task_desc


def record(backend):
    delivered = []
    backend.register_callback(lambda task, state: delivered.append((task["uid"], state)))
    return delivered


async def start_monitor(backend):
    """Capture the running loop and start the monitor thread, as the first submission does."""
    await backend.submit_tasks([])


async def test_shutdown_cancels_tasks_still_running(backend):
    delivered = record(backend)
    track(backend, "task.a", FakeDoneBatchTask("tuid-a"))
    track(backend, "task.b", FakeDoneBatchTask("tuid-b"))
    await start_monitor(backend)

    await asyncio.wait_for(backend.shutdown(), 30)

    assert sorted(delivered) == [("task.a", "CANCELED"), ("task.b", "CANCELED")]


async def test_shutdown_delivers_a_task_that_finishes_during_the_grace_period(backend, batch):
    delivered = record(backend)
    task = FakeDoneBatchTask("tuid-late", value=42)
    desc = track(backend, "task.late", task)
    await start_monitor(backend)

    shutting_down = asyncio.create_task(backend.shutdown())
    await asyncio.sleep(GRACE_S / 3)
    batch.completed_tuids.put(task.uid)
    await asyncio.wait_for(shutting_down, 30)

    assert delivered == [("task.late", "DONE")]
    assert desc["return_value"] == 42


async def test_shutdown_stops_the_monitor_thread(backend):
    track(backend, "task.never", FakeDoneBatchTask("tuid-never"))
    await start_monitor(backend)
    thread = backend._monitor._thread

    await asyncio.wait_for(backend.shutdown(), 30)
    await asyncio.to_thread(thread.join, 2.0)

    assert not thread.is_alive()


async def test_shutdown_stops_dependents_before_joining_its_batch(backend, batch):
    dependent = FakeDependent(batch.calls)
    backend.add_dependent(dependent)

    await asyncio.wait_for(backend.shutdown(), 30)

    assert batch.calls[:2] == ["dependent", "join"]
    assert dependent.shutdowns == 1


async def test_shutdown_stops_dependents_newest_first(backend, batch):
    order = []
    first, second = FakeDependent(order), FakeDependent(order)
    first.calls, second.calls = order, order
    backend.add_dependent(first)
    backend.add_dependent(second)
    first.shutdown = _named_shutdown(order, "first")
    second.shutdown = _named_shutdown(order, "second")

    await asyncio.wait_for(backend.shutdown(), 30)

    assert order == ["second", "first"]


def _named_shutdown(order, name):
    async def shutdown():
        order.append(name)

    return shutdown


async def test_a_failing_dependent_does_not_stop_the_shutdown(backend, batch, caplog):
    backend.add_dependent(FakeDependent(batch.calls, error=RuntimeError("dependent broke")))

    with caplog.at_level(logging.ERROR):
        await asyncio.wait_for(backend.shutdown(), 30)

    assert "join" in batch.calls
    assert "dependent broke" in caplog.text


def test_add_dependent_rejects_the_backend_itself(backend):
    with pytest.raises(ValueError):
        backend.add_dependent(backend)


async def test_shutdown_does_not_terminate_a_batch_that_joined(backend, batch):
    await asyncio.wait_for(backend.shutdown(), 30)

    assert batch.calls == ["join"]


async def test_shutdown_destroys_a_managed_batch_after_joining_it():
    batch = FakeBatch(managed_lifecycle=True)
    backend = make_backend(batch)

    await asyncio.wait_for(backend.shutdown(), 30)

    assert batch.calls == ["join", "destroy"]


async def test_shutdown_terminates_a_batch_that_fails_to_join(backend, batch, caplog):
    batch.join_error = TimeoutError("join timed out")

    with caplog.at_level(logging.WARNING):
        await asyncio.wait_for(backend.shutdown(), 30)

    assert batch.calls == ["join", "terminate"]
    assert "terminat" in caplog.text


async def test_event_loop_keeps_running_while_the_batch_closes(backend, batch):
    batch.join_delay = 0.5
    ticks = 0

    async def ticker():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0.01)

    ticking = asyncio.create_task(ticker())
    await asyncio.wait_for(backend.shutdown(), 30)
    ticking.cancel()

    assert ticks >= 20  # 0.5 s of join at 10 ms per tick, with room for scheduling noise


async def test_shutdown_twice_is_a_no_op(backend, batch):
    await asyncio.wait_for(backend.shutdown(), 30)
    await asyncio.wait_for(backend.shutdown(), 30)

    assert batch.calls == ["join"]


async def test_a_cancelled_shutdown_still_ends_and_a_later_call_waits_for_it(backend, batch):
    delivered = record(backend)
    track(backend, "task.stuck", FakeDoneBatchTask("tuid-stuck"))
    await start_monitor(backend)
    thread = backend._monitor._thread
    shutting = asyncio.create_task(backend.shutdown())
    await asyncio.sleep(GRACE_S / 3)  # within the grace period, the task still unfinished

    shutting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await shutting
    await asyncio.wait_for(backend.shutdown(), 30)
    await asyncio.to_thread(thread.join, 2.0)

    assert delivered == [("task.stuck", "CANCELED")]
    assert batch.calls == ["join"]
    assert not thread.is_alive()


async def test_a_failed_teardown_raises_to_its_callers_and_later_calls_return(
    backend, caplog, monkeypatch
):
    async def fails(*args, **kwargs):
        raise RuntimeError("monitor did not stop")

    monkeypatch.setattr(backend._monitor, "stop", fails)
    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError, match="monitor did not stop"):
            await backend.shutdown()
        await asyncio.wait_for(backend.shutdown(), 5)  # it has ended: a no-op, not the error again

    assert "Shutdown failed: RuntimeError: monitor did not stop" in caplog.text


async def test_shutdown_reports_every_task_once_past_1k(backend, batch):
    delivered = record(backend)
    finishing = [FakeDoneBatchTask(f"tuid-done-{i}", value=i) for i in range(600)]
    stuck = [FakeDoneBatchTask(f"tuid-stuck-{i}") for i in range(600)]
    for i, task in enumerate(finishing):
        track(backend, f"task.done.{i}", task)
    for i, task in enumerate(stuck):
        track(backend, f"task.stuck.{i}", task)
    await start_monitor(backend)

    shutting_down = asyncio.create_task(backend.shutdown())
    for task in finishing:
        batch.completed_tuids.put(task.uid)
    await asyncio.wait_for(shutting_down, 60)
    count_at_return = len(delivered)
    await asyncio.sleep(0.2)

    uids = [uid for uid, _ in delivered]
    assert len(uids) == len(set(uids)) == 1200
    assert sum(state == "DONE" for _, state in delivered) == 600
    assert sum(state == "CANCELED" for _, state in delivered) == 600
    assert len(delivered) == count_at_return  # nothing arrives after shutdown returned
