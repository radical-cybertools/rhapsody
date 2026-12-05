"""Session memory for finished tasks, past 1k tasks.

A Session keeps the outcomes of the last ``retained_tasks`` ended tasks, so that a repeat of
their uid gets their outcome, and no future for a task that has ended. These tests check that
from the caller's side and at scale: once the caller drops its tasks, nothing in the Session
keeps them, and the Session's own records stay within their bound however many tasks run.

They use the real ``NoopExecutionBackend``, which completes every task at once, so the
Session's path is all that is measured.
"""

import asyncio
import gc
import weakref

import pytest

from rhapsody import ComputeTask
from rhapsody.api import Session
from rhapsody.backends.execution.noop import NoopExecutionBackend


def noop():
    return None


@pytest.fixture
async def backend():
    return await NoopExecutionBackend()


async def submit_and_wait(session, n, chunk=1000):
    tasks = [ComputeTask(function=noop) for _ in range(n)]
    for start in range(0, n, chunk):
        await session.submit_tasks(tasks[start : start + chunk])
    await session.wait_tasks(tasks)
    return tasks


async def test_finished_tasks_are_freed_once_the_caller_drops_them(backend, tmp_path):
    session = Session(backends=[backend], work_dir=str(tmp_path))
    tasks = await submit_and_wait(session, 2_000)
    refs = [weakref.ref(task) for task in tasks]

    del tasks
    # On Python 3.11 the loop keeps the callback that resumed this coroutine until it next
    # yields, and that callback holds gather()'s result, i.e. the tasks. Yield once first.
    await asyncio.sleep(0)
    gc.collect()  # a task and its future refer to each other

    assert sum(ref() is not None for ref in refs) == 0


async def test_session_records_stay_bounded_past_10k_tasks(backend, tmp_path):
    session = Session(backends=[backend], work_dir=str(tmp_path), retained_tasks=100)

    await submit_and_wait(session, 10_000)

    state = session._state_manager
    assert len(state._ended) == 100
    assert state._running == {}
    assert state._task_futures == {}
    assert state._repeats == {}


async def test_waiting_again_after_completion_keeps_no_future_past_1k(backend, tmp_path):
    session = Session(backends=[backend], work_dir=str(tmp_path))
    tasks = await submit_and_wait(session, 2_000)

    await session.wait_tasks(tasks)
    await asyncio.gather(*tasks)

    assert session._state_manager._task_futures == {}
