"""get_task_states_map() before the backend is awaited.

The Dask, Concurrent, Noop and ORBIT backends build their state map from the StateMapper registry.
They used to register their states only when awaited, so in a process where no backend of that class
had been awaited yet, get_task_states_map() raised "Backend '...' not registered". Each test starts
from an empty registry, which stands for that process, whatever ran before it.
"""

import importlib
from unittest.mock import MagicMock

import pytest

from rhapsody.api import Session
from rhapsody.backends.constants import StateMapper

BACKENDS = [
    pytest.param(
        "rhapsody.backends.execution.concurrent", "ConcurrentExecutionBackend", id="concurrent"
    ),
    pytest.param("rhapsody.backends.execution.noop", "NoopExecutionBackend", id="noop"),
    pytest.param("rhapsody.backends.execution.dask_parallel", "DaskExecutionBackend", id="dask"),
    pytest.param("rhapsody.backends.execution.orbit", "OrbitExecutionBackend", id="orbit"),
]


@pytest.fixture
def empty_registry(monkeypatch):
    """An empty StateMapper registry for the test; the real one is restored afterwards."""
    monkeypatch.setattr(StateMapper, "_backend_registry", {})


@pytest.fixture
def new_backend(monkeypatch):
    """Build a backend of the given class, without awaiting it."""

    def make(module_name, cls_name):
        module = importlib.import_module(module_name)
        if cls_name == "DaskExecutionBackend":
            pytest.importorskip("dask.distributed")
        if cls_name == "OrbitExecutionBackend" and module.EndpointRuntime is None:
            # Without radical.orbit (as in CI), stub the runtime as test_backend_execution_orbit does.
            monkeypatch.setattr(module, "EndpointRuntime", MagicMock())
        return getattr(module, cls_name)()

    return make


@pytest.mark.parametrize(("module_name", "cls_name"), BACKENDS)
def test_task_states_map_before_await(empty_registry, new_backend, module_name, cls_name):
    backend = new_backend(module_name, cls_name)

    mapper = backend.get_task_states_map()

    assert mapper.terminal_states == ("DONE", "FAILED", "CANCELED")
    assert mapper.RUNNING == "RUNNING"


@pytest.mark.parametrize(("module_name", "cls_name"), BACKENDS)
def test_task_states_map_keeps_registered_states(
    empty_registry, new_backend, module_name, cls_name
):
    """States already registered for the backend's class are returned, not replaced by defaults.

    Awaiting the backend still registers the defaults, as before.
    """
    backend = new_backend(module_name, cls_name)
    StateMapper.register_backend_tasks_states(
        backend, done_state="OK", failed_state="ERR", canceled_state="STOP", running_state="RUN"
    )

    mapper = backend.get_task_states_map()

    assert mapper.terminal_states == ("OK", "ERR", "STOP")
    assert mapper.RUNNING == "RUN"


@pytest.mark.parametrize(("module_name", "cls_name"), BACKENDS)
def test_session_accepts_backend_before_await(
    empty_registry, new_backend, tmp_path, module_name, cls_name
):
    """A backend that was never awaited can join a Session, as in tutorials/basic-usage.ipynb."""
    backend = new_backend(module_name, cls_name)

    session = Session(backends=[backend], work_dir=str(tmp_path))

    assert session._state_manager._terminal_states == {"DONE", "FAILED", "CANCELED"}
