"""Unit tests for base backend interface.

This module tests the base backend abstract class and interface defined in rhapsody.backends.base.
"""

import importlib
import importlib.util
import inspect
import os
import sys
from unittest.mock import MagicMock

import pytest

from rhapsody import ComputeTask


def test_base_execution_backend_import():
    """Test that BaseBackend can be imported."""
    from rhapsody.backends.base import BaseBackend

    assert BaseBackend is not None


def test_base_execution_backend_is_abstract():
    """Test that BaseBackend is abstract and cannot be instantiated."""
    from rhapsody.backends.base import BaseBackend

    # Should raise TypeError when trying to instantiate abstract class
    with pytest.raises(TypeError):
        BaseBackend()


def test_base_execution_backend_abstract_methods():
    """Test that BaseBackend has all required abstract methods."""
    from rhapsody.backends.base import BaseBackend

    # Get all abstract methods
    abstract_methods = BaseBackend.__abstractmethods__

    # Expected abstract methods based on the source code
    expected_methods = {
        "submit_tasks",
        "shutdown",
        "state",
        "task_state_cb",
        "get_task_states_map",
        "build_task",
        "cancel_task",
    }

    assert abstract_methods == expected_methods


def test_base_execution_backend_method_signatures():
    """Test that BaseBackend abstract methods have correct signatures."""
    from rhapsody.backends.base import BaseBackend

    # Check submit_tasks signature
    submit_tasks_sig = inspect.signature(BaseBackend.submit_tasks)
    assert len(submit_tasks_sig.parameters) == 2  # self, tasks
    assert "tasks" in submit_tasks_sig.parameters

    # Check shutdown signature
    shutdown_sig = inspect.signature(BaseBackend.shutdown)
    assert len(shutdown_sig.parameters) == 1  # self only

    # Check state signature
    state_sig = inspect.signature(BaseBackend.state)
    assert len(state_sig.parameters) == 1  # self only

    # Check cancel_task signature
    cancel_task_sig = inspect.signature(BaseBackend.cancel_task)
    assert len(cancel_task_sig.parameters) == 2  # self, uid
    assert "uid" in cancel_task_sig.parameters


# ---------------------------------------------------------------------------
# Whether the caller named the backend
# ---------------------------------------------------------------------------


def _build(kind, **kwargs):
    """Builds a backend that needs no running runtime."""
    if kind == "concurrent":
        from rhapsody.backends.execution.concurrent import ConcurrentExecutionBackend

        return ConcurrentExecutionBackend(**kwargs)
    if kind == "noop":
        from rhapsody.backends.execution.noop import NoopExecutionBackend

        return NoopExecutionBackend(**kwargs)
    pytest.importorskip("dask.distributed")
    from rhapsody.backends.execution.dask_parallel import DaskExecutionBackend

    return DaskExecutionBackend(**kwargs)


@pytest.mark.parametrize("kind", ["concurrent", "noop", "dask"])
@pytest.mark.parametrize("kwargs", [{}, {"name": None}, {"name": ""}])
def test_backend_without_a_name_keeps_its_default_and_says_so(kind, kwargs):
    backend = _build(kind, **kwargs)

    assert backend.name == kind
    assert backend.name_is_explicit is False


@pytest.mark.parametrize("kind", ["concurrent", "noop", "dask"])
@pytest.mark.parametrize("name", ["gpu", None])
def test_backend_with_a_typed_name_says_so(kind, name):
    name = name or kind  # None stands for the class's own default, typed by the caller

    backend = _build(kind, name=name)

    assert backend.name == name
    assert backend.name_is_explicit is True


@pytest.mark.asyncio
@pytest.mark.parametrize("kwargs, explicit", [({}, False), ({"name": "noop"}, True)])
async def test_create_factory_records_whether_a_name_was_given(kwargs, explicit):
    from rhapsody.backends.execution.noop import NoopExecutionBackend

    backend = await NoopExecutionBackend.create(**kwargs)

    assert backend.name == "noop"
    assert backend.name_is_explicit is explicit
    await backend.shutdown()


def test_subclass_without_its_own_name_parameter_is_unnamed():
    from rhapsody.backends.execution.concurrent import ConcurrentExecutionBackend

    class Custom(ConcurrentExecutionBackend):
        def __init__(self):
            super().__init__()

    backend = Custom()

    assert backend.name == "concurrent"
    assert backend.name_is_explicit is False


def test_direct_base_subclass_is_named_after_its_class():
    from rhapsody.backends.base import BaseBackend

    class Bare(BaseBackend):
        async def submit_tasks(self, tasks):
            pass

        async def shutdown(self):
            pass

        def state(self):
            return "IDLE"

        def build_task(self, uid, task_desc, task_specific_kwargs):
            pass

        async def cancel_task(self, uid):
            return False

        def get_task_states_map(self):
            return None

        def task_state_cb(self, task, state):
            pass

    assert (Bare().name, Bare().name_is_explicit) == ("Bare", False)
    assert (Bare("x").name, Bare("x").name_is_explicit) == ("x", True)


@pytest.mark.parametrize(
    "module, class_name, default",
    [
        ("execution.concurrent", "ConcurrentExecutionBackend", "concurrent"),
        ("execution.noop", "NoopExecutionBackend", "noop"),
        ("execution.dask_parallel", "DaskExecutionBackend", "dask"),
        ("execution.dragon", "DragonExecutionBackend", "dragon"),
        ("execution.dragon_native", "DragonNativeExecutionBackend", "dragon_native"),
        ("execution.orbit", "OrbitExecutionBackend", "orbit"),
        ("ai.vllm", "DragonVllmInferenceBackend", "vllm"),
    ],
)
def test_execution_backend_declares_its_default_outside_the_signature(module, class_name, default):
    cls = getattr(pytest.importorskip(f"rhapsody.backends.{module}"), class_name)

    assert cls.default_name == default
    assert inspect.signature(cls.__init__).parameters["name"].default is None


def _import_with_fake_runtime(monkeypatch, kind):
    """Returns a backend class and its arguments, with only its runtime faked."""
    if kind == "dragon":
        module_name, class_name = "execution.dragon", "DragonExecutionBackend"
        fakes, kwargs = ["Batch"], {}
    elif kind == "dragon_native":
        module_name, class_name = "execution.dragon_native", "DragonNativeExecutionBackend"
        fakes, kwargs = ["Process"], {}
    elif kind == "orbit":
        module_name, class_name = "execution.orbit", "OrbitExecutionBackend"
        fakes, kwargs = ["EndpointRuntime"], {}
    else:
        module_name, class_name = "ai.vllm", "DragonVllmInferenceBackend"
        fakes, kwargs = (
            ["dragon", "Inference", "DragonQueue"],
            {"model": MagicMock(use_async_streaming=False)},
        )
        if importlib.util.find_spec("aiohttp") is None:
            for name in ("aiohttp", "aiohttp.web"):
                monkeypatch.setitem(sys.modules, name, MagicMock())
            # Forget the module imported against the fake once the test is over
            ai = importlib.import_module("rhapsody.backends.ai")
            monkeypatch.setattr(ai, "vllm", None, raising=False)
            monkeypatch.setitem(sys.modules, "rhapsody.backends.ai.vllm", None)
            del sys.modules["rhapsody.backends.ai.vllm"]

    module = importlib.import_module(f"rhapsody.backends.{module_name}")
    for fake in fakes:
        monkeypatch.setattr(module, fake, MagicMock(), raising=False)
    return getattr(module, class_name), kwargs


@pytest.mark.parametrize("kind", ["dragon", "dragon_native", "orbit", "vllm"])
@pytest.mark.parametrize(
    "name_kwargs, explicit", [({}, False), ({"name": "gpu"}, True)], ids=["unnamed", "named"]
)
def test_runtime_backend_records_whether_it_was_named(monkeypatch, kind, name_kwargs, explicit):
    cls, kwargs = _import_with_fake_runtime(monkeypatch, kind)

    backend = cls(**kwargs, **name_kwargs)

    assert backend.name == name_kwargs.get("name", kind)
    assert backend.name_is_explicit is explicit
