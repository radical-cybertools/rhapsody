"""BatchMonitor on its own: a fake Batch handle, no backend, no Dragon install.

The monitor drains ``Batch.poll()`` on its own thread and hands completions to an asyncio event
loop. These tests pin what DragonExecutionBackend's tests do not reach: one monitor per handle,
the thread name, the thread the callbacks run on, and the start/stop/discard contract.
"""

import asyncio
import logging
import queue
import threading
import time
from unittest.mock import patch

import pytest

from rhapsody.backends.execution import _batch_monitor as monitor_module
from rhapsody.backends.execution._batch_monitor import BatchMonitor

logger = logging.getLogger("test_batch_monitor")


class FakeTaskCancelledError(Exception):
    """Stands in for dragon.workflows.batch.TaskCancelledError."""


class FakeBatch:
    """Batch handle whose poll() returns the tuids the test marks as completed."""

    def __init__(self):
        self.completed_tuids = queue.Queue()

    def poll(self, timeout=None):
        try:
            return self.completed_tuids.get(timeout=timeout)
        except queue.Empty:
            return None


class FakeBatchTask:
    """Batch task that completed with ``value``, or was cancelled by Dragon if ``cancelled``."""

    traceback = None
    stdout_path = None
    stderr_path = None

    def __init__(self, tuid, value=None, cancelled=False):
        self.uid = tuid
        self.value = value
        self.cancelled = cancelled

    def get(self, block=True):
        if self.cancelled:
            raise FakeTaskCancelledError(self.uid)
        return self.value

    def get_stdout(self, block=False):
        return ""

    def get_stderr(self, block=False):
        return ""


class Recorder:
    """Deliver / deliver_cancelled callbacks recording what they got and on which thread."""

    def __init__(self):
        self.completions = []
        self.cancelled = []
        self.threads = set()

    def deliver(self, completions):
        self.threads.add(threading.current_thread())
        self.completions.extend(completions)

    def deliver_cancelled(self, uids):
        self.threads.add(threading.current_thread())
        self.cancelled.extend(uids)

    def start(self, monitor):
        monitor.start(asyncio.get_running_loop(), self.deliver, self.deliver_cancelled)


@pytest.fixture(autouse=True)
def fake_task_cancelled_error():
    # Looked up in _batch_monitor's globals when get() raises, so it stays patched all test.
    with patch.object(monitor_module, "TaskCancelledError", FakeTaskCancelledError):
        yield


@pytest.fixture
def monitors():
    """Make monitors; every one is told to stop and joined on teardown so no thread leaks."""
    made = []

    def make(batch=None, **kwargs):
        monitor = BatchMonitor(batch or FakeBatch(), logger, **kwargs)
        made.append(monitor)
        return monitor

    yield make
    for monitor in made:
        monitor._monitor_stop.set()
        if monitor._thread is not None:
            monitor._thread.join(timeout=5.0)


async def wait_until(condition, timeout=5.0):
    """Yield to the event loop until ``condition()`` holds; fail after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.01)


async def test_two_monitors_deliver_only_their_own_handles_completions(monitors):
    batch_a, batch_b = FakeBatch(), FakeBatch()
    monitor_a, monitor_b = monitors(batch_a), monitors(batch_b)
    recorder_a, recorder_b = Recorder(), Recorder()
    task_a, task_b = FakeBatchTask("tuid-a", "a"), FakeBatchTask("tuid-b", "b")
    monitor_a.register(task_a, "task.a", read_logs=True)
    monitor_b.register(task_b, "task.b", read_logs=True)
    recorder_a.start(monitor_a)
    recorder_b.start(monitor_b)

    batch_a.completed_tuids.put(task_a.uid)
    batch_b.completed_tuids.put(task_b.uid)
    await wait_until(lambda: recorder_a.completions and recorder_b.completions)

    assert recorder_a.completions == [("task.a", "a", None, False, "", "")]
    assert recorder_b.completions == [("task.b", "b", None, False, "", "")]


async def test_monitor_thread_is_named_dragon_monitor_loop_by_default(monitors):
    monitor = monitors()

    Recorder().start(monitor)

    assert monitor._thread.name == "dragon_monitor_loop"


async def test_monitor_thread_takes_the_given_thread_name(monitors):
    monitor = monitors(thread_name="dragon_agent_monitor_loop")

    Recorder().start(monitor)

    assert monitor._thread.name == "dragon_agent_monitor_loop"


async def test_deliveries_run_on_the_event_loop_thread(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    done, cancelled = FakeBatchTask("tuid-done", 1), FakeBatchTask("tuid-cxl", cancelled=True)
    monitor.register(done, "task.done", read_logs=True)
    monitor.register(cancelled, "task.cancelled", read_logs=True)
    recorder.start(monitor)

    batch.completed_tuids.put(done.uid)
    batch.completed_tuids.put(cancelled.uid)
    await wait_until(lambda: recorder.completions and recorder.cancelled)

    assert recorder.cancelled == ["task.cancelled"]
    assert recorder.threads == {threading.current_thread()}


async def test_start_while_running_starts_no_second_thread(monitors):
    monitor = monitors()
    recorder = Recorder()
    recorder.start(monitor)
    first = monitor._thread

    recorder.start(monitor)

    assert monitor._thread is first
    assert [t for t in threading.enumerate() if t.name == "dragon_monitor_loop"] == [first]


async def test_start_after_stop_raises(monitors):
    monitor = monitors()
    await monitor.stop(time.monotonic())

    with pytest.raises(RuntimeError, match="BatchMonitor is stopped"):
        Recorder().start(monitor)


async def test_discard_of_an_unknown_uid_is_a_no_op(monitors):
    monitor = monitors()
    monitor.register(FakeBatchTask("tuid-kept"), "task.kept", read_logs=True)

    monitor.discard("task.unknown")

    assert list(monitor._monitored_batches) == ["tuid-kept"]
    assert monitor._cancelled_tuids == set()


async def test_discarded_task_is_neither_delivered_nor_left_pending(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    discarded, marker = FakeBatchTask("tuid-discarded", 1), FakeBatchTask("tuid-marker", 2)
    monitor.register(discarded, "task.discarded", read_logs=True)
    monitor.register(marker, "task.marker", read_logs=True)
    recorder.start(monitor)

    monitor.discard("task.discarded")
    batch.completed_tuids.put(discarded.uid)
    batch.completed_tuids.put(marker.uid)
    await wait_until(lambda: recorder.completions)
    await wait_until(lambda: not monitor._cancelled_tuids)

    assert [c[0] for c in recorder.completions] == ["task.marker"]
    assert discarded.uid not in monitor._pending_tuids


async def test_stop_returns_unfinished_uids_and_clears_its_state(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    for name in ("a", "b", "c"):
        monitor.register(FakeBatchTask(f"tuid-{name}", name), f"task.{name}", read_logs=True)
    recorder.start(monitor)
    batch.completed_tuids.put("tuid-b")
    await wait_until(lambda: recorder.completions)

    unfinished = await monitor.stop(time.monotonic() + 0.2, join_timeout=5.0)

    assert unfinished == ["task.a", "task.c"]
    assert not monitor._thread.is_alive()
    assert (monitor._monitored_batches, monitor._pending_tuids, monitor._tuid_of) == ({}, {}, {})
    assert monitor._cancelled_tuids == set()
    assert await monitor.stop(time.monotonic()) == []


async def test_stop_without_a_started_thread_returns_at_once(monitors):
    monitor = monitors()
    monitor.register(FakeBatchTask("tuid-a"), "task.a", read_logs=True)

    started = time.monotonic()
    unfinished = await monitor.stop(time.monotonic() + 10.0)

    assert time.monotonic() - started < 1.0
    assert unfinished == ["task.a"]


async def test_stop_ends_the_grace_wait_once_busy_is_false(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    monitor.register(FakeBatchTask("tuid-running"), "task.running", read_logs=True)
    Recorder().start(monitor)
    # A tuid nobody registered sits in _pending_tuids and keeps the drain loop running.
    batch.completed_tuids.put("tuid-orphan")
    await wait_until(lambda: "tuid-orphan" in monitor._pending_tuids)

    started = time.monotonic()
    unfinished = await monitor.stop(time.monotonic() + 10.0, busy=lambda: False)

    assert time.monotonic() - started < 2.0
    assert unfinished == ["task.running"]
    assert not monitor._thread.is_alive()


async def test_read_logs_false_reports_the_task_stdio_paths(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    task = FakeBatchTask("tuid-paths", 0)
    task.stdout_path, task.stderr_path = "/work/t.stdout", "/work/t.stderr"
    monitor.register(task, "task.paths", read_logs=False)
    recorder.start(monitor)

    batch.completed_tuids.put(task.uid)
    await wait_until(lambda: recorder.completions)

    assert recorder.completions == [
        ("task.paths", 0, None, False, "/work/t.stdout", "/work/t.stderr")
    ]


async def test_every_completion_is_delivered_once_past_5k_tasks(monitors):
    n_tasks = 5000
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    recorder.start(monitor)

    for i in range(n_tasks):
        monitor.register(FakeBatchTask(f"tuid-{i}", i), f"task.{i}", read_logs=True)
        batch.completed_tuids.put(f"tuid-{i}")
    await wait_until(lambda: len(recorder.completions) >= n_tasks, timeout=30.0)

    assert sorted(c[1] for c in recorder.completions) == list(range(n_tasks))
    assert (monitor._monitored_batches, monitor._tuid_of, monitor._pending_tuids) == ({}, {}, {})


# --------------------------------------------------------------------------- agent backend needs
# What DragonAgentBackend needs from the monitor (spec A2, R2-R9).


class RaisingTask(FakeBatchTask):
    """Batch task whose get() raises ``error``."""

    def __init__(self, tuid, error):
        super().__init__(tuid)
        self.error = error
        self.traceback = f"tb of {type(error).__name__}"

    def get(self, block=True):
        raise self.error


class NoLogsTask(FakeBatchTask):
    """Batch task whose logs must never be read."""

    def get_stdout(self, block=False):
        raise AssertionError("logs read")

    get_stderr = get_stdout


class BlockingTask(FakeBatchTask):
    """Batch task whose get() blocks until ``release`` is set."""

    def __init__(self, tuid, value=None):
        super().__init__(tuid, value)
        self.entered = threading.Event()
        self.release = threading.Event()

    def get(self, block=True):
        self.entered.set()
        self.release.wait(10.0)
        return self.value


async def test_cancelled_delivery_carries_the_exception_when_asked(monitors):
    batch = FakeBatch()
    monitor = monitors(batch, report_cancel_errors=True)
    recorder = Recorder()
    task = FakeBatchTask("tuid-cxl", cancelled=True)
    monitor.register(task, "task.cancelled", read_logs=False)
    recorder.start(monitor)

    batch.completed_tuids.put(task.uid)
    await wait_until(lambda: recorder.cancelled)

    [(uid, error)] = recorder.cancelled
    assert uid == "task.cancelled"
    assert isinstance(error, FakeTaskCancelledError) and str(error) == "tuid-cxl"


async def test_result_is_passed_through_unchanged(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    record = object()
    exit_code_like = FakeBatchTask("tuid-int", 3)
    monitor.register(FakeBatchTask("tuid-obj", record), "task.obj", read_logs=False)
    monitor.register(exit_code_like, "task.int", read_logs=False)
    recorder.start(monitor)

    batch.completed_tuids.put("tuid-obj")
    batch.completed_tuids.put("tuid-int")
    await wait_until(lambda: len(recorder.completions) == 2)

    by_uid = {c[0]: c for c in recorder.completions}
    assert by_uid["task.obj"][1] is record and by_uid["task.obj"][3] is False
    assert by_uid["task.int"][1] == 3 and by_uid["task.int"][3] is False


async def test_read_logs_false_never_reads_the_logs(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    task = NoLogsTask("tuid-nologs", "v")
    monitor.register(task, "task.nologs", read_logs=False)
    recorder.start(monitor)

    batch.completed_tuids.put(task.uid)
    await wait_until(lambda: recorder.completions)

    assert recorder.completions == [("task.nologs", "v", None, False, "", "")]


async def test_stop_iteration_is_delivered_as_a_raised_result(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    error = StopIteration()
    monitor.register(RaisingTask("tuid-stop", error), "task.stop", read_logs=False)
    recorder.start(monitor)

    batch.completed_tuids.put("tuid-stop")
    await wait_until(lambda: recorder.completions)

    [(uid, result, tb, raised, _, _)] = recorder.completions
    assert (uid, result, tb, raised) == ("task.stop", error, "tb of StopIteration", True)


async def test_completion_polled_before_register_is_delivered(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    recorder.start(monitor)
    task = FakeBatchTask("tuid-early", "early")

    batch.completed_tuids.put(task.uid)
    await wait_until(lambda: task.uid in monitor._pending_tuids)
    monitor.register(task, "task.early", read_logs=False)
    await wait_until(lambda: recorder.completions)

    assert recorder.completions == [("task.early", "early", None, False, "", "")]
    assert monitor._pending_tuids == {}


async def test_discarded_completion_is_dropped_without_a_warning(monitors, caplog):
    batch = FakeBatch()
    monitor = monitors(batch, pending_timeout=0.1)
    recorder = Recorder()
    task, marker = FakeBatchTask("tuid-gone", 1), FakeBatchTask("tuid-mark", 2)
    monitor.register(task, "task.gone", read_logs=False)
    monitor.register(marker, "task.mark", read_logs=False)
    recorder.start(monitor)

    monitor.discard("task.gone")
    batch.completed_tuids.put(task.uid)
    await asyncio.sleep(0.3)
    batch.completed_tuids.put(marker.uid)
    await wait_until(lambda: recorder.completions)

    assert [c[0] for c in recorder.completions] == ["task.mark"]
    assert "never registered" not in caplog.text


async def test_discard_of_a_task_already_taken_by_the_monitor_records_nothing(monitors):
    monitor = monitors()
    task = FakeBatchTask("tuid-taken")
    monitor.register(task, "task.taken", read_logs=False)
    # The monitor thread popped the entry and is about to resolve it.
    monitor._monitored_batches.pop(task.uid)

    monitor.discard("task.taken")

    assert monitor._cancelled_tuids == set()


async def test_discard_record_expires_when_the_task_never_completes(monitors):
    monitor = monitors(pending_timeout=0.1)
    monitor.register(FakeBatchTask("tuid-never"), "task.never", read_logs=False)
    Recorder().start(monitor)

    monitor.discard("task.never")
    assert monitor._cancelled_tuids == {"tuid-never"}

    await wait_until(lambda: not monitor._cancelled_tuids, timeout=3.0)


async def test_no_delivery_runs_after_stop_returns(monitors):
    batch = FakeBatch()
    monitor = monitors(batch)
    recorder = Recorder()
    task = BlockingTask("tuid-slow", "late")
    monitor.register(task, "task.slow", read_logs=False)
    recorder.start(monitor)
    batch.completed_tuids.put(task.uid)
    await asyncio.to_thread(task.entered.wait, 5.0)

    # The thread is stuck in get(): stop() gives up on it and returns.
    await monitor.stop(time.monotonic(), busy=lambda: False, join_timeout=0.1)
    task.release.set()
    await asyncio.to_thread(monitor._thread.join, 5.0)
    await asyncio.sleep(0.05)

    assert recorder.completions == []


async def test_register_and_discard_of_100k_tasks_leave_no_records(monitors):
    n_tasks = 100_000
    monitor = monitors(pending_timeout=0.2)
    Recorder().start(monitor)

    started = time.monotonic()
    for i in range(n_tasks):
        monitor.register(FakeBatchTask(f"tuid-{i}"), f"task.{i}", read_logs=False)
    for i in range(n_tasks):
        monitor.discard(f"task.{i}")
    elapsed = time.monotonic() - started

    assert elapsed < 5.0  # O(1) each: 200k operations, not 100k scans
    assert (monitor._monitored_batches, monitor._tuid_of) == ({}, {})
    await wait_until(lambda: not monitor._cancelled_tuids, timeout=5.0)


@pytest.mark.parametrize(
    "level", [logging.WARNING, logging.DEBUG], ids=["default", "owner-s-level"]
)
async def test_a_completion_never_registered_is_logged_at_the_owner_s_level(
    monitors, caplog, level
):
    batch = FakeBatch()
    kwargs = {} if level == logging.WARNING else {"unregistered_level": level}
    monitor = monitors(batch, pending_timeout=0.1, **kwargs)
    caplog.set_level(logging.DEBUG, logger=logger.name)
    Recorder().start(monitor)

    batch.completed_tuids.put("tuid-stray")
    await wait_until(lambda: "never registered" in caplog.text, timeout=3.0)

    [record] = [r for r in caplog.records if "never registered" in r.getMessage()]
    assert record.levelno == level
