"""get_task_states_map() before the backend is awaited.

The Dask, Concurrent, Noop and ORBIT backends build their state map from the StateMapper registry.
They used to register their states only when awaited, so in a process where no backend of that class
had been awaited yet, get_task_states_map() raised "Backend '...' not registered". Each test starts
from an empty registry, which stands for that process, whatever ran before it.
"""

import importlib

import pytest

from rhapsody.api import Session
from rhapsody.backends.constants import StateMapper

BACKENDS = [
    pytest.param("rhapsody.backends.execution.concurrent", "ConcurrentExecutionBackend", None),
    pytest.param("rhapsody.backends.execution.noop", "NoopExecutionBackend", None),
    pytest.param(
        "rhapsody.backends.execution.dask_parallel", "DaskExecutionBackend", "dask.distributed"
    ),
    pytest.param("rhapsody.backends.execution.orbit", "OrbitExecutionBackend", "radical.orbit"),
]


@pytest.fixture
def empty_registry(monkeypatch):
    """An empty StateMapper registry for the test; the real one is restored afterwards."""
    monkeypatch.setattr(StateMapper, "_backend_registry", {})


def _new_backend(module, cls_name, requires):
    if requires:
        pytest.importorskip(requires)
    return getattr(importlib.import_module(module), cls_name)()


@pytest.mark.parametrize(("module", "cls_name", "requires"), BACKENDS)
def test_task_states_map_before_await(empty_registry, module, cls_name, requires):
    backend = _new_backend(module, cls_name, requires)

    mapper = backend.get_task_states_map()

    assert mapper.terminal_states == ("DONE", "FAILED", "CANCELED")
    assert mapper.RUNNING == "RUNNING"


@pytest.mark.parametrize(("module", "cls_name", "requires"), BACKENDS)
def test_task_states_map_keeps_registered_states(empty_registry, module, cls_name, requires):
    """States registered for the backend, by a subclass for example, are not replaced."""
    backend = _new_backend(module, cls_name, requires)
    StateMapper.register_backend_tasks_states(
        backend, done_state="OK", failed_state="ERR", canceled_state="STOP", running_state="RUN"
    )

    mapper = backend.get_task_states_map()

    assert mapper.terminal_states == ("OK", "ERR", "STOP")
    assert mapper.RUNNING == "RUN"


@pytest.mark.parametrize(("module", "cls_name", "requires"), BACKENDS)
def test_session_accepts_backend_before_await(empty_registry, tmp_path, module, cls_name, requires):
    """A backend that was never awaited can join a Session, as in the tutorial."""
    backend = _new_backend(module, cls_name, requires)

    session = Session(backends=[backend], work_dir=str(tmp_path))

    assert session._state_manager._terminal_states == {"DONE", "FAILED", "CANCELED"}
