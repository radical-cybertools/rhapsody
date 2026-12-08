"""TaskFailed carries the failure details: message, exit code, traceback or stderr.

They must reach the JSONL checkpoint (event and span records) and the task span, so a failure
can be debugged from telemetry after the run.
"""

import asyncio
import json
import os
import pickle
import tempfile
import traceback
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

pytest.importorskip("opentelemetry", reason="opentelemetry-sdk not installed")

from rhapsody.api.session import Session
from rhapsody.api.task import ComputeTask
from rhapsody.backends.execution.concurrent import ConcurrentExecutionBackend
from rhapsody.backends.execution.dragon import DragonExecutionBackend
from rhapsody.backends.execution.dragon_native import DragonNativeExecutionBackend
from rhapsody.backends.execution.dragon_native import _Task
from rhapsody.telemetry import manager as manager_mod
from rhapsody.telemetry.manager import TelemetryManager

# getattr, so that the module still imports, and each test fails on its own, without the change.
MARKER = getattr(manager_mod, "_TRUNCATION_MARKER", "[truncated] ...")


def _raise_bad_input(x):
    raise ValueError(f"bad input {x}")


def _caught(func, *args) -> BaseException:
    """Call ``func`` and return the exception it raised, with its traceback."""
    try:
        func(*args)
    except BaseException as e:  # noqa: BLE001
        return e
    raise AssertionError("expected an exception")


def _read_checkpoint(tmpdir: str) -> list[dict]:
    path = os.path.join(tmpdir, os.listdir(tmpdir)[0])
    with open(path) as f:
        return [json.loads(line) for line in f]


def _failed_event(rows: list[dict], task_id: str) -> dict:
    return next(
        r
        for r in rows
        if r["section"] == "event" and r["event_type"] == "TaskFailed" and r["task_id"] == task_id
    )


def _task_span(rows: list[dict], task_id: str) -> dict:
    return next(
        r
        for r in rows
        if r["section"] == "span" and r["name"] == "task" and r["attributes"]["task_id"] == task_id
    )


async def _fail(task: dict) -> tuple[dict, dict, TelemetryManager]:
    """Run ``task`` through RUNNING and FAILED; return its event and span records."""
    with tempfile.TemporaryDirectory() as tmpdir:
        m = TelemetryManager(session_id="fail-details", checkpoint_path=tmpdir)
        await m.start()
        m._on_task_state_change(task, "RUNNING")
        m._on_task_state_change(task, "FAILED")
        await asyncio.sleep(0.1)
        await m.stop()
        rows = _read_checkpoint(tmpdir)
    return _failed_event(rows, task["uid"]), _task_span(rows, task["uid"]), m


class TestTaskFailedDetails:
    async def test_function_task_that_raises(self):
        exc = _caught(_raise_bad_input, 3)
        # As the concurrent backend leaves a function task that raised.
        task = {
            "uid": "t-func",
            "backend": "concurrent",
            "function": _raise_bad_input,
            "exception": exc,
            "exit_code": 1,
            "stderr": str(exc),
        }
        event, span, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_type"] == "ValueError"
        assert attrs["error_message"] == "bad input 3"
        assert attrs["exit_code"] == 1
        assert "in _raise_bad_input" in attrs["traceback"]
        assert attrs["traceback"].endswith("ValueError: bad input 3\n")
        assert "stderr" not in attrs  # it only repeats the message

        for key in ("error_message", "exit_code", "traceback"):
            assert span["attributes"][key] == attrs[key]
        assert span["status_code"] == "ERROR"
        assert span["status_description"] == "ValueError"

    async def test_executable_with_exit_code_and_stderr(self):
        task = {
            "uid": "t-exec",
            "backend": "concurrent",
            "executable": "/bin/sh",
            "exception": None,
            "exit_code": 3,
            "stderr": "oops: no such file\n",
        }
        event, span, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_type"] == "unknown"
        assert attrs["exit_code"] == 3
        assert attrs["stderr"] == "oops: no such file\n"
        assert "error_message" not in attrs
        assert "traceback" not in attrs
        assert span["attributes"]["exit_code"] == 3
        assert span["attributes"]["stderr"] == "oops: no such file\n"
        assert span["status_description"] == "unknown"

    async def test_long_texts_keep_their_tail_within_the_caps(self):
        exc = _caught(_raise_bad_input, "x" * 10_000 + " END-OF-MESSAGE")
        task = {
            "uid": "t-long",
            "backend": "concurrent",
            "executable": "/bin/sh",
            "exception": exc,
            "exit_code": 2,
            "stderr": "e" * 10_000 + " END-OF-STDERR\n",
        }
        event, span, _ = await _fail(task)

        attrs = event["attributes"]
        caps = {
            "error_message": manager_mod._ERROR_MESSAGE_MAX_CHARS,
            "traceback": manager_mod._ERROR_OUTPUT_MAX_CHARS,
            "stderr": manager_mod._ERROR_OUTPUT_MAX_CHARS,
        }
        for key, cap in caps.items():
            assert len(attrs[key]) == cap, key
            assert attrs[key].startswith(MARKER), key
            assert span["attributes"][key] == attrs[key]
        assert attrs["error_message"].endswith(" END-OF-MESSAGE")
        assert attrs["traceback"].endswith(" END-OF-MESSAGE\n")
        assert attrs["stderr"].endswith(" END-OF-STDERR\n")
        # The span status stays short.
        assert span["status_description"] == "ValueError"

    async def test_string_exception(self):
        """A backend may store the exception as a plain string."""
        task = {"uid": "t-str", "backend": "test", "exception": "connection reset by peer"}
        event, span, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_type"] == "str"
        assert attrs["error_message"] == "connection reset by peer"
        assert "traceback" not in attrs
        assert "exit_code" not in attrs
        assert span["attributes"]["error_message"] == "connection reset by peer"
        assert span["status_code"] == "ERROR"

    async def test_traceback_text_stored_by_the_backend(self):
        """An exception rebuilt from a remote failure has no traceback; the backend's text is
        used."""
        remote_tb = (
            'Traceback (most recent call last):\n  File "w.py", line 1\nRuntimeError: remote\n'
        )
        task = {
            "uid": "t-remote",
            "backend": "orbit",
            "exception": RuntimeError("remote"),
            "traceback": remote_tb,
        }
        event, _, _ = await _fail(task)
        assert event["attributes"]["traceback"] == remote_tb

    async def test_unprintable_exception(self):
        class UnprintableError(Exception):
            def __str__(self):
                raise RuntimeError("no str")

        task = {"uid": "t-unprintable", "backend": "test", "exception": UnprintableError()}
        event, _, _ = await _fail(task)
        assert event["attributes"]["error_message"] == "<unprintable UnprintableError>"

    async def test_otlp_export_carries_the_details(self):
        exc = _caught(_raise_bad_input, 7)
        task = {"uid": "t-otlp", "backend": "concurrent", "exception": exc, "exit_code": 1}
        _, _, m = await _fail(task)

        data = json.loads(m.export_as_otlp())
        spans = data["resourceSpans"][0]["scopeSpans"][0]["spans"]
        span = next(s for s in spans if s["name"] == "task")
        attrs = {a["key"]: a["value"] for a in span["attributes"]}
        assert attrs["error_message"] == {"stringValue": "bad input 7"}
        assert attrs["exit_code"] == {"intValue": "1"}
        assert attrs["traceback"]["stringValue"].endswith("ValueError: bad input 7\n")
        assert span["status"]["message"] == "ValueError"


class TestTaskFailedDetailsThroughSession:
    async def test_function_and_executable_failures_reach_the_checkpoint(self):
        backend = await ConcurrentExecutionBackend(executor=ThreadPoolExecutor(max_workers=2))
        with tempfile.TemporaryDirectory() as tmpdir:
            session = Session(backends=[backend])
            telemetry = await session.start_telemetry(checkpoint_path=tmpdir)
            func_task = ComputeTask(function=_raise_bad_input, args=[5])
            exec_task = ComputeTask(
                executable="/bin/sh", arguments=["-c", "echo 'disk full' >&2; exit 3"]
            )
            try:
                await session.submit_tasks([func_task, exec_task])
                await session.wait_tasks([func_task, exec_task], timeout=10.0)
                assert func_task["state"] == exec_task["state"] == "FAILED"
            finally:
                await session.close()
                await backend.shutdown()

            rows = _read_checkpoint(tmpdir)
            assert telemetry.task_count()["failed"] == 2

        func_attrs = _failed_event(rows, func_task["uid"])["attributes"]
        assert func_attrs["error_type"] == "ValueError"
        assert func_attrs["error_message"] == "bad input 5"
        assert func_attrs["traceback"].endswith("ValueError: bad input 5\n")
        assert "in _raise_bad_input" in func_attrs["traceback"]

        exec_attrs = _failed_event(rows, exec_task["uid"])["attributes"]
        assert exec_attrs["exit_code"] == 3
        assert exec_attrs["stderr"] == "disk full\n"


# Task dicts built by the backends' own code, for the cases where they copy one text into another:
# the record should keep one copy.


def _worker_traceback(exc: BaseException) -> str:
    """The traceback text a worker process sends back with a failed function task."""
    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


def _unpickled(exc: BaseException) -> BaseException:
    """``exc`` as the client gets it back from a worker process, without its traceback.

    Stripped explicitly: with tblib active (dask's ``distributed`` installs it, and importing
    rhapsody imports ``distributed`` when it is installed), pickle keeps the traceback.
    """
    copy = pickle.loads(pickle.dumps(exc))
    copy.__traceback__ = None
    return copy


def _reraised(exc: BaseException) -> BaseException:
    """``exc`` as Dragon's ``batch_task.get()`` raises it in the client: its traceback has only the
    client's frames."""

    def get():
        raise exc

    return _caught(get)


def _native_outcome(tmp_path, *, exit_code, stderr="", result=None, timed_out=False) -> dict:
    """A process task that dragon_native reports FAILED, with the fields ``_process_outcome`` sets
    when its process exits (stdout and stderr captured to files)."""
    rec = _Task("t-native", {}, "process", 5.0, "token")
    rec.exit_code = exit_code
    rec.timed_out = timed_out
    rec.is_function = result is not None
    rec.inline_files = True
    out, err = tmp_path / "out", tmp_path / "err"
    out.write_text("")
    err.write_text(stderr)
    rec.stdio = (str(out), str(err))
    if result is not None:
        rec.result = result
        rec.result_event.set()
    state, fields = object.__new__(DragonNativeExecutionBackend)._process_outcome(rec)
    assert state == "FAILED"
    return {"uid": rec.uid, "backend": "dragon_native", **fields}


def _dragon_delivery(exc: BaseException, tb: str | None, stderr: str = "") -> dict:
    """A function task that dragon reports FAILED, as ``_deliver_batch`` leaves it."""
    uid = "t-dragon"
    task: dict = {"uid": uid}
    with patch("rhapsody.backends.execution.dragon.Batch", return_value=MagicMock()):
        backend = DragonExecutionBackend()
    backend._callback_func = MagicMock()
    backend._task_registry[uid] = {"uid": uid, "description": task, "is_native_function": True}
    backend._deliver_batch([(uid, exc, tb, True, "", stderr)])
    backend._callback_func.assert_called_once_with(task, "FAILED")
    return {**task, "backend": "dragon"}


def _holding_the_frames(attrs: dict) -> list[str]:
    """The texts of the record that hold the frames of ``_raise_bad_input``."""
    return [k for k in ("traceback", "stderr") if "in _raise_bad_input" in attrs.get(k, "")]


class TestStderrIsStoredOnce:
    @pytest.mark.parametrize("lines", [23, 30, 78])  # stderr of 1.5 KB, 1.9 KB and 5 KB
    async def test_dragon_native_exit_error_already_carries_the_stderr(self, tmp_path, lines):
        """dragon_native's exit error ends with the last 2000 characters of stderr."""
        stderr = "".join(f"{i:04d} " + "x" * 58 + "\n" for i in range(lines)) + "segfault at 0x0\n"
        task = _native_outcome(tmp_path, exit_code=3, stderr=stderr)
        event, span, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["exit_code"] == 3
        assert attrs["error_message"].startswith("Task 't-native' failed with exit code 3: ")
        assert attrs["error_message"].endswith(stderr.strip()[-2000:])
        assert "stderr" not in attrs
        assert "stderr" not in span["attributes"]

    @pytest.mark.parametrize("arg", [3, "y" * 1500], ids=["short", "long-message"])
    async def test_dragon_native_function_keeps_one_copy_of_the_worker_traceback(
        self, tmp_path, arg
    ):
        """With nothing on stderr, dragon_native stores the worker's traceback as stderr.

        A 1.5 KB message, which the traceback ends with, leaves the frames in the record.
        """
        raised = _caught(_raise_bad_input, arg)
        tb = _worker_traceback(raised)
        task = _native_outcome(tmp_path, exit_code=1, result=(False, _unpickled(raised), tb))
        event, _, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_message"] == f"bad input {arg}"
        assert attrs["exit_code"] == 1
        (copy,) = _holding_the_frames(attrs)
        assert attrs[copy] == tb

    async def test_dragon_function_keeps_one_copy_of_the_worker_traceback(self):
        """Dragon gets the exception re-raised by ``batch_task.get()`` and, with nothing on stderr,
        stores the worker's traceback as stderr."""
        raised = _caught(_raise_bad_input, 3)
        tb = _worker_traceback(raised)
        task = _dragon_delivery(_reraised(_unpickled(raised)), tb)
        event, _, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_message"] == "bad input 3"
        (copy,) = _holding_the_frames(attrs)
        assert attrs[copy] == tb

    async def test_a_traceback_the_backend_stored_wins_over_a_local_reraise(self):
        """A task as dragon leaves it once it also stores the worker's traceback on the task and as
        a note on the exception (radical-cybertools/rhapsody#91)."""
        raised = _caught(_raise_bad_input, 3)
        tb = _worker_traceback(raised)
        exc = _reraised(_unpickled(raised))
        exc.add_note(f"Remote traceback:\n{tb}")
        task = {
            "uid": "t-dragon-91",
            "backend": "dragon",
            "exception": exc,
            "traceback": tb,
            "stdout": "",
            "stderr": tb,
        }
        event, span, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_message"] == "bad input 3"
        assert attrs["traceback"] == tb
        assert "stderr" not in attrs
        assert span["attributes"]["traceback"] == tb

    async def test_stderr_of_its_own_is_kept(self, tmp_path):
        task = _native_outcome(tmp_path, exit_code=-9, stderr="step 41 of 100\n", timed_out=True)
        event, _, _ = await _fail(task)

        attrs = event["attributes"]
        assert attrs["error_message"].startswith("task t-native exceeded its timeout")
        assert attrs["exit_code"] == -9
        assert attrs["stderr"] == "step 41 of 100\n"

    async def test_stderr_found_inside_the_message_is_kept(self):
        """Only the end of the message is matched: a short stderr may be output of its own."""
        task = {
            "uid": "t-inside",
            "backend": "test",
            "exception": RuntimeError("disk full on /scratch, giving up"),
            "stderr": "disk full",
        }
        event, _, _ = await _fail(task)
        assert event["attributes"]["stderr"] == "disk full"

    async def test_bytes_stderr_is_decoded(self):
        task = {"uid": "t-bytes", "backend": "test", "exit_code": 2, "stderr": b"no space \xff\n"}
        event, _, _ = await _fail(task)
        assert event["attributes"]["stderr"] == "no space \ufffd\n"


class _BadStr(str):
    def strip(self, *args):
        raise RuntimeError("strip")


async def test_failed_event_is_emitted_when_reading_the_details_fails():
    """The FAILED callback runs before the session resolves the task's future: it must not raise."""
    task = {
        "uid": "t-bad",
        "backend": "test",
        "exception": ValueError("bad"),
        "traceback": _BadStr("Traceback ..."),
    }
    event, span, _ = await _fail(task)
    assert event["attributes"]["error_type"] == "ValueError"
    assert span["status_code"] == "ERROR"
