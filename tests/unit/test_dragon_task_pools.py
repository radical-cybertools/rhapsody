"""Task protocol/validation tests independent of a native Dragon runtime."""

from types import SimpleNamespace

import pytest

from rhapsody.backends.execution import dragon_tasks as tasks


def test_worker_returns_values_without_owning_reply_handles():
    messages = iter(
        [({"answer": 42}, SimpleNamespace(put=lambda value: results.append(value))), "STOP"]
    )
    results = []
    tasks.serve_tasks("builtins:dict", SimpleNamespace(get=lambda: next(messages)))
    assert results == [{"answer": 42}]


def task_that_may_fail(value):
    if value < 0:
        raise ValueError("negative task")
    return {"value": value}


def test_worker_reports_exception_and_continues():
    replies = []
    requests = iter(
        [
            ({"value": -1}, SimpleNamespace(put=replies.append)),
            ({"value": 3}, SimpleNamespace(put=replies.append)),
            "STOP",
        ]
    )
    tasks.serve_tasks(__name__ + ":task_that_may_fail", SimpleNamespace(get=lambda: next(requests)))
    assert "ValueError: negative task" in replies[0]["error"]
    assert replies[1] == {"value": 3}


async def async_task():
    return {}


def test_async_task_is_refused_before_resources(monkeypatch):
    monkeypatch.setattr(tasks, "_dragon", lambda: pytest.fail("Imported Dragon"))
    with pytest.raises(TypeError, match="synchronous"):
        with tasks.dragon_task_pools(__name__ + ":async_task"):
            pass


@pytest.mark.parametrize("count", [0, -1, True, 1.5])
def test_invalid_worker_budget_fails_before_dragon_import(count, monkeypatch):
    monkeypatch.setattr(tasks, "_dragon", lambda: pytest.fail("Imported Dragon"))
    with pytest.raises(ValueError):
        with tasks.dragon_task_pools("builtins:dict", count):
            pass


def test_invalid_target_fails_before_native_resources(monkeypatch):
    monkeypatch.setattr(tasks, "_dragon", lambda: pytest.fail("Imported Dragon"))
    with pytest.raises(ValueError):
        with tasks.dragon_task_pools("missing-reference"):
            pass
