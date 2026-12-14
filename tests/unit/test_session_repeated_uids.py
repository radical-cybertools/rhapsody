"""A uid names one task in a Session: what a repeat of a uid does.

A task submitted with the uid of a running task, or of an ended task the Session keeps, is a
repeat. It attaches to that task: it gets the task's future and results, and never reaches a
backend.
"""

import asyncio
import functools
import gc
import logging
import os
import time
import weakref
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from rhapsody import ComputeTask
from rhapsody.api import Session
from rhapsody.api import TaskStateManager
from rhapsody.api.errors import BackendError
from rhapsody.backends import ConcurrentExecutionBackend


class RecordingBackend:
    """A backend that records what it receives and reports states when a test says so."""

    def __init__(self, name="recording"):
        self.name = name
        self.attached_to = []
        self.is_attached = False
        self.received = []
        self._callback = None

    def register_callback(self, func):
        self._callback = func

    def get_task_states_map(self):
        return SimpleNamespace(terminal_states=("DONE", "FAILED", "CANCELED"))

    async def submit_tasks(self, tasks):
        self.received.extend(tasks)

    def report(self, task, state, **fields):
        task.update(fields)
        self._callback(task, state)

    async def shutdown(self):
        pass


def double(x):
    return 2 * x


def triple(x):
    return 3 * x


def failing_call():
    """An exception raised for real, so that it carries a traceback."""
    try:
        raise ValueError("simulation diverged")
    except ValueError as exc:
        return exc


@pytest.fixture
def backend():
    return RecordingBackend()


@pytest.fixture
def session(backend, tmp_path):
    return Session(backends=[backend], work_dir=str(tmp_path))


@pytest.mark.asyncio
async def test_a_repeat_of_a_running_task_shares_its_future_and_gets_its_results(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))

    (first_fut,) = await session.submit_tasks([first])
    backend.report(first, "RUNNING")
    (repeat_fut,) = await session.submit_tasks([repeat])

    assert backend.received == [first]
    assert backend.received[0] is first
    assert repeat_fut is first_fut
    assert repeat.state == "RUNNING"

    backend.report(first, "DONE", return_value=4, stdout="4", exit_code=0)

    assert await repeat is first
    assert repeat.state == "DONE"
    assert repeat.return_value == 4
    assert repeat.stdout == "4"
    assert await session.wait_tasks([repeat], timeout=1) == [repeat]


@pytest.mark.asyncio
async def test_a_repeat_of_an_ended_task_gets_its_outcome_and_runs_nothing(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([first])
    backend.report(first, "DONE", return_value=4, exit_code=0)
    await first

    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))
    (fut,) = await session.submit_tasks([repeat])

    assert backend.received == [first]
    assert backend.received[0] is first
    assert fut.done()
    assert await repeat is repeat
    assert repeat.state == "DONE"
    assert repeat.return_value == 4
    assert await session.wait_tasks([repeat], timeout=1) == [repeat]


@pytest.mark.asyncio
async def test_a_repeat_of_a_failed_task_gets_its_exception_without_the_traceback(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    (first_fut,) = await session.submit_tasks([first])
    error = failing_call()
    backend.report(first, "FAILED", exception=error, stderr="diverged")
    with pytest.raises(ValueError, match="simulation diverged"):
        await first_fut

    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))
    (fut,) = await session.submit_tasks([repeat])

    assert backend.received == [first]
    assert backend.received[0] is first
    assert repeat.state == "FAILED"
    assert repeat.stderr == "diverged"
    assert type(repeat.exception) is ValueError
    assert repeat.exception.args == error.args
    assert repeat.exception.__traceback__ is None
    assert first.exception is error
    assert error.__traceback__ is not None
    with pytest.raises(ValueError, match="simulation diverged"):
        await fut


@pytest.mark.asyncio
async def test_a_repeat_of_a_failed_executable_raises_its_exit_code(backend, session):
    first = ComputeTask(uid="cmd-1", executable="false")
    await session.submit_tasks([first])
    backend.report(first, "FAILED", exit_code=1, stderr="no")

    repeat = ComputeTask(uid="cmd-1", executable="false")
    (fut,) = await session.submit_tasks([repeat])

    assert backend.received == [first]
    assert backend.received[0] is first
    assert repeat.exit_code == 1
    with pytest.raises(Exception, match="exit code 1"):
        await fut


@pytest.mark.asyncio
async def test_a_repeat_of_a_cancelled_task_is_cancelled_too(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([first])
    backend.report(first, "CANCELED")

    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([repeat])

    assert backend.received == [first]
    assert backend.received[0] is first
    assert repeat.state == "CANCELED"


@pytest.mark.asyncio
async def test_a_task_that_fails_while_repeated_fails_both(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([first])
    await session.submit_tasks([repeat])

    error = failing_call()
    backend.report(first, "FAILED", exception=error)

    for task in (first, repeat):
        with pytest.raises(ValueError, match="simulation diverged"):
            await task
    assert repeat.exception is error


@pytest.mark.asyncio
async def test_two_tasks_with_one_uid_in_one_call_run_once(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))

    first_fut, repeat_fut = await session.submit_tasks([first, repeat])

    assert backend.received == [first]
    assert backend.received[0] is first
    assert repeat_fut is first_fut
    backend.report(first, "DONE", return_value=4)
    await repeat
    assert repeat.return_value == 4


@pytest.mark.asyncio
async def test_the_same_task_submitted_again_runs_once(backend, session):
    task = ComputeTask(uid="sim-1", function=double, args=(2,))
    (fut,) = await session.submit_tasks([task])
    assert await session.submit_tasks([task]) == [fut]

    error = failing_call()
    backend.report(task, "FAILED", exception=error)
    with pytest.raises(ValueError):
        await fut

    (again,) = await session.submit_tasks([task])
    assert backend.received == [task]
    assert task.exception is error  # its own exception, with its traceback, stays
    with pytest.raises(ValueError):
        await again


@pytest.mark.asyncio
async def test_a_repeat_with_another_function_warns_and_gets_the_outcome(backend, session, caplog):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([first])
    other = ComputeTask(uid="sim-1", function=triple, args=(2,))

    with caplog.at_level(logging.WARNING, logger="rhapsody.api.session"):
        await session.submit_tasks([other])

    assert "another function or executable" in caplog.text
    assert backend.received == [first]
    assert backend.received[0] is first
    backend.report(first, "DONE", return_value=4)
    await other
    assert other.return_value == 4

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="rhapsody.api.session"):
        await session.submit_tasks([ComputeTask(uid="sim-1", function=double, args=(2,))])
    assert caplog.text == ""
    later = ComputeTask(uid="sim-1", executable="/bin/echo")
    with caplog.at_level(logging.WARNING, logger="rhapsody.api.session"):
        await session.submit_tasks([later])
    assert "another function or executable" in caplog.text
    assert later.return_value == 4
    assert len(backend.received) == 1


@pytest.mark.asyncio
async def test_a_plain_dict_repeat_attaches(backend, session):
    first = {"uid": "sim-1", "function": double, "args": (2,)}
    repeat = {"uid": "sim-1", "function": double, "args": (2,)}
    first_fut, repeat_fut = await session.submit_tasks([first, repeat])

    assert repeat_fut is first_fut
    backend.report(first, "DONE", return_value=4)
    assert await repeat_fut is first
    assert repeat["return_value"] == 4


@pytest.mark.asyncio
async def test_repeats_send_no_telemetry_task_events(backend, session):
    created, submitted, queued, changes = [], [], [], []
    session._telemetry = SimpleNamespace(
        _on_task_created=lambda t: created.append(t["uid"]),
        _on_task_submitted=lambda t: submitted.append(t["uid"]),
        _on_task_queued=lambda t: queued.append(t["uid"]),
    )
    session._state_manager._telemetry_observer = lambda t, s: changes.append((id(t), s))
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    repeat = ComputeTask(uid="sim-1", function=double, args=(2,))

    await session.submit_tasks([first])
    await session.submit_tasks([repeat])
    backend.report(first, "DONE", return_value=4)
    await session.submit_tasks([ComputeTask(uid="sim-1", function=double, args=(2,))])
    session._telemetry = None

    assert created == submitted == queued == ["sim-1"]
    assert changes == [(id(first), "DONE")]


@pytest.mark.asyncio
async def test_the_session_keeps_the_last_retained_ended_tasks(backend, tmp_path, caplog):
    session = Session(backends=[backend], work_dir=str(tmp_path), retained_tasks=2)
    tasks = [ComputeTask(uid=f"sim-{i}", function=double, args=(i,)) for i in range(3)]
    await session.submit_tasks(tasks)
    with caplog.at_level(logging.INFO, logger="rhapsody.api.session"):
        for i, task in enumerate(tasks):
            backend.report(task, "DONE", return_value=2 * i)

    assert caplog.text.count("keeps the last 2 ended tasks") == 1
    newest = ComputeTask(uid="sim-2", function=double, args=(2,))
    oldest = ComputeTask(uid="sim-0", function=double, args=(0,))
    await session.submit_tasks([newest, oldest])

    assert newest.return_value == 4
    assert backend.received == tasks + [oldest]
    assert backend.received[-1] is oldest


@pytest.mark.asyncio
async def test_retained_tasks_zero_keeps_no_ended_task(backend, tmp_path):
    session = Session(backends=[backend], work_dir=str(tmp_path), retained_tasks=0)
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([first, ComputeTask(uid="sim-1", function=double, args=(2,))])
    assert len(backend.received) == 1

    backend.report(first, "DONE", return_value=4)
    again = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([again])

    assert backend.received == [first, again]
    assert backend.received[1] is again


@pytest.mark.asyncio
async def test_retained_tasks_none_keeps_every_ended_task(backend, tmp_path):
    session = Session(backends=[backend], work_dir=str(tmp_path), retained_tasks=None)
    tasks = [ComputeTask(uid=f"sim-{i}", function=double, args=(i,)) for i in range(50)]
    await session.submit_tasks(tasks)
    for task in tasks:
        backend.report(task, "DONE", return_value=0)

    repeats = [ComputeTask(uid=f"sim-{i}", function=double, args=(i,)) for i in range(50)]
    await session.submit_tasks(repeats)
    assert len(backend.received) == 50


@pytest.mark.parametrize("retained", [-1, 1.5, True, "10"])
def test_retained_tasks_must_be_none_or_a_count(retained):
    with pytest.raises(ValueError, match="retained must be None or an int >= 0"):
        Session(retained_tasks=retained)
    with pytest.raises(ValueError):
        TaskStateManager(retained=retained)


@pytest.mark.asyncio
async def test_waiting_on_an_ended_task_keeps_no_future(backend, session):
    task = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([task])
    backend.report(task, "DONE", return_value=4)

    await session.wait_tasks([task])
    await session.wait_tasks([task])

    assert session._state_manager._task_futures == {}
    assert session._state_manager._running == {}


@pytest.mark.asyncio
async def test_a_failed_routing_releases_its_tasks(backend, session):
    good = ComputeTask(uid="sim-1", function=double, args=(2,))
    bad = ComputeTask(uid="sim-2", function=double, args=(2,), backend="nowhere")
    with pytest.raises(ValueError, match="not found in Session"):
        await session.submit_tasks([good, bad])
    assert backend.received == []
    assert session._state_manager._running == {}

    again = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([again])
    assert backend.received == [again]
    assert backend.received[0] is again

    # The released task keeps its future: the task that took its uid settles it, as on main.
    backend.report(again, "DONE", return_value=4)
    assert await asyncio.wait_for(good, timeout=1) is again


class GatedBackend(RecordingBackend):
    """A recording backend that can reject a submission, or hold it until a gate opens."""

    def __init__(self, name="recording", reject=None):
        super().__init__(name)
        self.reject = reject
        self.gate = None

    async def submit_tasks(self, tasks):
        if self.gate is not None:
            await self.gate.wait()
        if self.reject is not None:
            raise self.reject
        await super().submit_tasks(tasks)


@pytest.mark.asyncio
async def test_a_task_its_backend_rejects_runs_when_submitted_again(tmp_path):
    backend = GatedBackend(reject=BackendError("recording", "client is down"))
    session = Session(backends=[backend], work_dir=str(tmp_path))
    rejected = {"uid": "sim-1", "function": double, "args": (2,)}
    same_call = {"uid": "sim-1", "function": double, "args": (2,)}
    with pytest.raises(BackendError, match="client is down"):
        await session.submit_tasks([rejected, same_call])
    assert session._state_manager._running == {}

    backend.reject = None
    again = {"uid": "sim-1", "function": double, "args": (2,)}
    (fut,) = await session.submit_tasks([again])
    assert backend.received == [again]
    assert backend.received[0] is again
    backend.report(again, "DONE", return_value=4)

    assert await asyncio.wait_for(fut, timeout=5) is again
    assert same_call["return_value"] == 4  # the repeat in the rejected call is settled too


@pytest.mark.asyncio
async def test_a_backend_that_rejects_releases_only_its_own_tasks(tmp_path):
    accepting = GatedBackend("accepting")
    rejecting = GatedBackend("rejecting", reject=ValueError("no function or executable"))
    session = Session(backends=[accepting, rejecting], work_dir=str(tmp_path))
    kept = ComputeTask(uid="sim-1", function=double, args=(2,), backend="accepting")
    lost = ComputeTask(uid="sim-2", function=double, args=(2,), backend="rejecting")
    with pytest.raises(ValueError, match="no function or executable"):
        await session.submit_tasks([kept, lost])
    assert list(session._state_manager._running) == ["sim-1"]

    rejecting.reject = None
    repeat = ComputeTask(uid="sim-1", function=double, args=(2,), backend="accepting")
    again = ComputeTask(uid="sim-2", function=double, args=(2,), backend="rejecting")
    await session.submit_tasks([repeat, again])

    assert accepting.received == [kept]
    assert rejecting.received == [again]
    accepting.report(kept, "DONE", return_value=4)
    rejecting.report(again, "DONE", return_value=6)
    assert await asyncio.wait_for(repeat, timeout=1) is kept
    assert await asyncio.wait_for(again, timeout=1) is again


@pytest.mark.asyncio
async def test_a_caller_cancelled_while_submitting_releases_the_tasks_not_yet_submitted(tmp_path):
    accepting = GatedBackend("accepting")
    held = GatedBackend("held")
    held.gate = asyncio.Event()
    session = Session(backends=[accepting, held], work_dir=str(tmp_path))
    kept = ComputeTask(uid="sim-1", function=double, args=(2,), backend="accepting")
    cut = ComputeTask(uid="sim-2", function=double, args=(2,), backend="held")

    caller = asyncio.create_task(session.submit_tasks([kept, cut]))
    while not accepting.received:
        await asyncio.sleep(0)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert held.received == []
    assert list(session._state_manager._running) == ["sim-1"]

    held.gate.set()
    repeat = ComputeTask(uid="sim-1", function=double, args=(2,), backend="accepting")
    again = ComputeTask(uid="sim-2", function=double, args=(2,), backend="held")
    await session.submit_tasks([repeat, again])

    assert accepting.received == [kept]
    assert held.received == [again]
    accepting.report(kept, "DONE", return_value=4)
    held.report(again, "DONE", return_value=6)
    assert await asyncio.wait_for(repeat, timeout=1) is kept
    assert await asyncio.wait_for(cut, timeout=1) is again


@pytest.mark.asyncio
async def test_a_backend_that_rejects_quickly_does_not_cut_a_slower_one_short(tmp_path, caplog):
    slow = GatedBackend("slow")
    slow.gate = asyncio.Event()
    fast = GatedBackend("fast", reject=ValueError("no function or executable"))
    late = GatedBackend("late", reject=BackendError("late", "client is down"))
    session = Session(backends=[slow, fast, late], work_dir=str(tmp_path))
    kept = ComputeTask(uid="sim-1", function=double, args=(2,), backend="slow")
    lost = ComputeTask(uid="sim-2", function=double, args=(2,), backend="fast")
    also = ComputeTask(uid="sim-3", function=double, args=(2,), backend="late")

    caller = asyncio.create_task(session.submit_tasks([kept, lost, also]))
    for _ in range(5):
        await asyncio.sleep(0)
    assert not caller.done()  # it waits for every backend's answer, not the first error
    slow.gate.set()
    with caplog.at_level(logging.ERROR, logger="rhapsody.api.session"):
        with pytest.raises(ValueError, match="no function or executable"):
            await caller

    assert slow.received == [kept]
    assert list(session._state_manager._running) == ["sim-1"]
    assert "client is down" in caplog.text  # the other error is logged, not lost


@pytest.mark.asyncio
async def test_a_backend_error_is_logged_when_the_caller_is_cancelled_meanwhile(tmp_path, caplog):
    held = GatedBackend("held")
    held.gate = asyncio.Event()
    fast = GatedBackend("fast", reject=ValueError("real problem"))
    session = Session(backends=[held, fast], work_dir=str(tmp_path))
    tasks = [
        ComputeTask(uid="sim-1", function=double, args=(2,), backend="held"),
        ComputeTask(uid="sim-2", function=double, args=(2,), backend="fast"),
    ]

    caller = asyncio.create_task(session.submit_tasks(tasks))
    for _ in range(5):
        await asyncio.sleep(0)
    with caplog.at_level(logging.ERROR, logger="rhapsody.api.session"):
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller

    assert "real problem" in caplog.text
    assert "CancelledError" not in caplog.text
    assert session._state_manager._running == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("accepted", [True, False], ids=["accepted", "rejected"])
async def test_a_call_waits_for_another_call_still_submitting_its_uid(tmp_path, accepted):
    backend = GatedBackend()
    backend.gate = asyncio.Event()
    session = Session(backends=[backend], work_dir=str(tmp_path))
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    second = ComputeTask(uid="sim-1", function=double, args=(2,))

    first_call = asyncio.create_task(session.submit_tasks([first]))
    await asyncio.sleep(0)
    second_call = asyncio.create_task(session.submit_tasks([second]))
    for _ in range(5):
        await asyncio.sleep(0)
    assert not second_call.done()
    assert second.state is None  # not attached while the first call waits for its backend

    if not accepted:
        backend.reject = BackendError("recording", "client is down")
    backend.gate.set()
    if accepted:
        await first_call
    else:
        with pytest.raises(BackendError):
            await first_call
        backend.reject = None
    await asyncio.wait_for(second_call, timeout=1)

    ran = first if accepted else second
    assert backend.received == [ran]
    assert backend.received[0] is ran
    backend.report(ran, "DONE", return_value=4)
    assert await asyncio.wait_for(second, timeout=1) is ran
    assert second.return_value == 4


@pytest.mark.asyncio
async def test_a_submit_that_fails_before_its_backends_start_releases_every_task(tmp_path):
    first, second = GatedBackend("first"), GatedBackend("second")
    session = Session(backends=[first, second], work_dir=str(tmp_path))

    def queued(task):
        if task["backend"] == "second":
            raise RuntimeError("telemetry broke")

    session._telemetry = SimpleNamespace(
        _on_task_created=lambda t: None, _on_task_submitted=lambda t: None, _on_task_queued=queued
    )
    one = ComputeTask(uid="sim-1", function=double, args=(2,), backend="first")
    two = ComputeTask(uid="sim-2", function=double, args=(2,), backend="second")
    with pytest.raises(RuntimeError, match="telemetry broke"):
        await session.submit_tasks([one, two])
    session._telemetry = None
    await asyncio.sleep(0)

    assert first.received == second.received == []  # the first group's submission was cancelled
    assert session._state_manager._running == {}


class DaskLikeBackend(ConcurrentExecutionBackend):
    """The Concurrent backend, rejecting a task with no function or executable as Dask does."""

    async def submit_tasks(self, tasks):
        for task in tasks:
            if not task.get("function") and not task.get("executable"):
                raise ValueError("Task must specify either 'function' or 'executable'")
            await super().submit_tasks([task])


@pytest.mark.asyncio
async def test_a_rejected_uid_runs_when_submitted_again_on_a_real_backend(tmp_path, caplog):
    marker_dir = tmp_path / "runs"
    marker_dir.mkdir()
    real = await DaskLikeBackend(ThreadPoolExecutor(max_workers=2))
    async with Session(backends=[real], work_dir=str(tmp_path)) as session:
        with pytest.raises(ValueError, match="either 'function' or 'executable'"):
            await session.submit_tasks([{"uid": "sim-1"}])

        with caplog.at_level(logging.WARNING, logger="rhapsody.api.session"):
            (fut,) = await session.submit_tasks(
                [{"uid": "sim-1", "function": count_run, "args": (str(marker_dir), 42)}]
            )
        task = await asyncio.wait_for(fut, timeout=10)

    assert task["return_value"] == 42
    assert len(os.listdir(marker_dir)) == 1
    assert "another function or executable" not in caplog.text


@pytest.mark.asyncio
async def test_each_repeat_of_a_failed_task_gets_its_own_exception(backend, session):
    first = ComputeTask(uid="sim-1", function=double, args=(2,))
    await session.submit_tasks([first])
    backend.report(first, "FAILED", exception=failing_call())
    with pytest.raises(ValueError):
        await first

    class Local:
        pass

    async def caller():
        local = Local()
        repeat = ComputeTask(uid="sim-1", function=double, args=(2,))
        await session.submit_tasks([repeat])
        try:
            await repeat
        except ValueError:
            pass
        assert repeat.exception.__traceback__ is not None
        return weakref.ref(local)

    local_ref = await caller()
    gc.collect()
    assert local_ref() is None  # the Session keeps none of the caller's frames

    one, two = (ComputeTask(uid="sim-1", function=double, args=(2,)) for _ in range(2))
    await session.submit_tasks([one, two])
    assert one.exception is not two.exception
    for repeat in (one, two):
        assert type(repeat.exception) is ValueError
        assert repeat.exception.args == ("simulation diverged",)
        assert repeat.exception.__traceback__ is None
        with pytest.raises(ValueError):
            await repeat


@pytest.mark.asyncio
async def test_a_concurrent_repeat_of_a_rejected_uid_runs_on_a_real_backend(tmp_path):
    marker_dir = tmp_path / "runs"
    marker_dir.mkdir()
    real = await DaskLikeBackend(ThreadPoolExecutor(max_workers=2))
    async with Session(backends=[real], work_dir=str(tmp_path)) as session:
        rejected, resolved = await asyncio.gather(
            session.submit_tasks([{"uid": "sim-1"}]),
            session.submit_tasks(
                [{"uid": "sim-1", "function": count_run, "args": (str(marker_dir), 7)}]
            ),
            return_exceptions=True,
        )
        assert isinstance(rejected, ValueError)
        task = await asyncio.wait_for(resolved[0], timeout=10)

    assert task["return_value"] == 7
    assert len(os.listdir(marker_dir)) == 1


@pytest.mark.asyncio
async def test_dask_submits_none_of_a_call_it_rejects(tmp_path):
    marker_dir = tmp_path / "runs"
    marker_dir.mkdir()
    real = await _dask()
    async with Session(backends=[real], work_dir=str(tmp_path)) as session:

        def good():
            return {"uid": "sim-1", "function": count_run, "args": (str(marker_dir), 42)}

        with pytest.raises(ValueError, match="either 'function' or 'executable'"):
            await session.submit_tasks([good(), {"uid": "sim-2"}])
        await asyncio.sleep(0.5)
        assert os.listdir(marker_dir) == []

        (fut,) = await session.submit_tasks([good()])
        assert (await asyncio.wait_for(fut, timeout=30))["return_value"] == 42
        (again,) = await session.submit_tasks([good()])
        assert again.done()

    assert len(os.listdir(marker_dir)) == 1


class NamelessCallable:
    """A callable whose name lookup raises, as a broken proxy might."""

    def __call__(self, x):
        return x

    def __getattribute__(self, name):
        if name == "__qualname__":
            raise RuntimeError("no name")
        return object.__getattribute__(self, name)


@pytest.mark.asyncio
async def test_a_function_without_a_readable_name_still_settles_its_task(backend, session):
    first = ComputeTask(uid="sim-1", function=NamelessCallable(), args=(2,))
    (fut,) = await session.submit_tasks([first])
    backend.report(first, "DONE", return_value=2)

    assert fut.done()
    repeat = ComputeTask(uid="sim-1", function=NamelessCallable(), args=(2,))
    await session.submit_tasks([repeat])
    assert repeat.return_value == 2


def make_closure():
    def run(x):
        return x

    return run


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rebuild",
    [make_closure, lambda: lambda x: x, lambda: functools.partial(double, 2)],
    ids=["closure", "lambda", "partial"],
)
async def test_a_repeat_with_a_rebuilt_function_does_not_warn(backend, session, caplog, rebuild):
    first = ComputeTask(uid="sim-1", function=rebuild())
    await session.submit_tasks([first])
    with caplog.at_level(logging.WARNING, logger="rhapsody.api.session"):
        await session.submit_tasks([ComputeTask(uid="sim-1", function=rebuild())])
        backend.report(first, "DONE", return_value=4)
        await session.submit_tasks([ComputeTask(uid="sim-1", function=rebuild())])

    assert caplog.text == ""
    assert backend.received == [first]


# ---------------------------------------------------------------------------
# Every backend that runs in CI: a repeat never runs the task a second time.
# Backends that need a runtime (Dragon, RADICAL-Pilot, ORBIT, vLLM) never see a repeat
# either: the Session attaches it before routing, as the tests above show.
# ---------------------------------------------------------------------------


def count_run(marker_dir, value):
    """Record one run in ``marker_dir`` and return ``value`` after a pause."""
    with open(os.path.join(marker_dir, f"{os.getpid()}-{time.monotonic_ns()}"), "w"):
        pass
    time.sleep(0.3)
    return value


async def _concurrent_threads():
    return await ConcurrentExecutionBackend(ThreadPoolExecutor(max_workers=2))


async def _concurrent_processes():
    return await ConcurrentExecutionBackend(ProcessPoolExecutor(max_workers=2))


async def _dask():
    pytest.importorskip("dask.distributed")
    from rhapsody.backends import DaskExecutionBackend

    return await DaskExecutionBackend({"n_workers": 1, "threads_per_worker": 2, "processes": False})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "make_backend",
    [_concurrent_threads, _concurrent_processes, _dask],
    ids=["concurrent-threads", "concurrent-processes", "dask"],
)
async def test_a_repeat_runs_nothing_on_a_real_backend(make_backend, tmp_path):
    marker_dir = tmp_path / "runs"
    marker_dir.mkdir()
    real = await make_backend()
    async with Session(backends=[real], work_dir=str(tmp_path)) as session:

        def task():
            return ComputeTask(uid="sim-1", function=count_run, args=(str(marker_dir), 42))

        first = task()
        await session.submit_tasks([first])
        while_running = task()
        await session.submit_tasks([while_running])
        await asyncio.wait_for(session.wait_tasks([first, while_running]), timeout=60)
        after_end = task()
        await session.submit_tasks([after_end])
        await asyncio.wait_for(after_end, timeout=5)

    assert len(os.listdir(marker_dir)) == 1
    for t in (first, while_running, after_end):
        assert t.state == "DONE"
        assert t.return_value == 42
