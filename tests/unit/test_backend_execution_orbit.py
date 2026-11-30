"""Unit tests for OrbitExecutionBackend (refactored: delegates to RhapsodyClient)."""

import asyncio
import sys
import threading
import time
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

import rhapsody.backends.execution.orbit as orbit_mod
from rhapsody.backends.execution.orbit import OrbitExecutionBackend


@pytest.fixture(autouse=True)
def _stub_endpoint_runtime():
    """Allow the suite to run without ``radical.orbit`` installed (e.g. in CI).

    ``OrbitExecutionBackend.__init__`` raises ``ImportError`` when the optional
    ``radical.orbit`` package is missing (module-level ``EndpointRuntime`` is
    ``None``).  Every test mocks the runtime/rhapsody chain anyway, so when the
    real package is absent stub the symbol to a non-``None`` mock so the
    backend can be constructed.  When it is installed this is a no-op.
    """
    if orbit_mod.EndpointRuntime is not None:
        yield
        return
    with patch.object(orbit_mod, "EndpointRuntime", MagicMock()):
        yield


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mock_rhapsody_client(sid="session.abc123"):
    """Return a mock RhapsodyClient (PluginClient)."""
    rh = MagicMock()
    rh.sid = sid
    rh.submit_tasks = MagicMock(return_value=[{"uid": "t.001", "state": "SUBMITTED"}])
    rh.cancel_task = MagicMock(return_value={"uid": "t.001", "status": "canceled"})
    rh.cancel_all_tasks = MagicMock(return_value={"canceled": 5})
    rh.close = MagicMock()
    rh.register_notification_callback = MagicMock()
    return rh


def _mock_runtime(rh=None, topology=None):
    """Return a mock EndpointRuntime whose ``get_plugin`` produces *rh*."""
    if rh is None:
        rh = _mock_rhapsody_client()
    rt = MagicMock()
    # NOTE: ``MagicMock(name=...)`` sets the mock's repr, not the attribute —
    # ``name`` must be assigned after construction.
    rt.name = "rhapsody.test0000"
    rt.broker_url = "http://localhost:8000"
    rt.start = MagicMock(return_value=rt)
    rt.wait_registered = MagicMock(return_value=True)
    rt.topology = MagicMock(return_value=topology or {})
    rt.get_plugin = MagicMock(return_value=rh)
    rt.stop = MagicMock()
    return rt, rh


def _make_backend(**kwargs):
    """Create an OrbitExecutionBackend (not yet initialised)."""
    defaults = {
        "broker_url": "http://localhost:8000",
        "endpoint_name": "test_endpoint",
    }
    defaults.update(kwargs)
    return OrbitExecutionBackend(**defaults)


async def _init_backend(**kwargs):
    """Create and initialise a backend with a mocked EndpointRuntime chain."""
    topology = kwargs.pop("topology", None)
    backend = _make_backend(**kwargs)
    rt, rh = _mock_runtime(topology=topology)
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        await backend._async_init()
    # Expose mocks for assertions
    backend._mock_rt = rt
    backend._mock_rh = rh
    return backend


# ---------------------------------------------------------------------------
# Construction
# ---------------------------------------------------------------------------


def test_endpoint_backend_construction():
    backend = _make_backend()
    assert backend._broker_url == "http://localhost:8000"
    assert backend._endpoint_name == "test_endpoint"
    assert backend._plugin_name == "rhapsody"
    assert backend._remote_backends == ["dragon_v3"]
    assert backend._initialized is False


def test_endpoint_backend_custom_params():
    backend = _make_backend(
        plugin_name="my_rhapsody",
        backends=["dragon_v3"],
        name="my_endpoint",
    )
    assert backend._plugin_name == "my_rhapsody"
    assert backend._remote_backends == ["dragon_v3"]
    assert backend.name == "my_endpoint"


# ---------------------------------------------------------------------------
# Async init
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_async_init_creates_client_chain():
    backend = await _init_backend()

    assert backend._initialized is True
    assert backend._runtime is not None
    assert backend._rh is not None

    # runtime started and registration verified
    backend._mock_rt.start.assert_called_once_with(wait=True, timeout=30.0)
    # get_plugin called with endpoint + plugin name + session kwargs
    backend._mock_rt.get_plugin.assert_called_once_with(
        "test_endpoint", "rhapsody", backends=["dragon_v3"], init_timeout=120.0
    )

    # Notification callbacks registered
    calls = backend._mock_rh.register_notification_callback.call_args_list
    topics = [c[1]["topic"] for c in calls]
    assert "task_status" in topics
    assert "task_status_batch" in topics


@pytest.mark.asyncio
async def test_async_init_idempotent():
    backend = await _init_backend()
    rh = backend._mock_rh

    await backend._async_init()
    # register_notification_callback should NOT be called again
    assert rh.register_notification_callback.call_count == 2  # initial only


# ---------------------------------------------------------------------------
# submit_tasks
# ---------------------------------------------------------------------------


async def _sent(backend):
    """Wait until the background sends started by submit_tasks are done."""
    await asyncio.gather(*list(backend._inflight_flushes), return_exceptions=True)


@pytest.mark.asyncio
async def test_submit_tasks_delegates_to_rhapsody_client():
    backend = await _init_backend(batch_window=0)

    tasks = [{"uid": "t.001", "executable": "/bin/echo", "arguments": ["hi"]}]
    await backend.submit_tasks(tasks)

    await _sent(backend)
    backend._mock_rh.submit_tasks.assert_called_once()
    submitted = backend._mock_rh.submit_tasks.call_args[0][0]
    assert len(submitted) == 1
    assert submitted[0]["uid"] == "t.001"

    # Task tracked locally
    assert "t.001" in backend._tasks


@pytest.mark.asyncio
async def test_immediate_submit_does_not_wait_for_a_blocked_send():
    """With batch_window=0 the send runs in the background: a request that the broker holds (a lost
    endpoint, up to its grace) must not hold the caller, which is asyncflow's run loop."""
    backend = await _init_backend(batch_window=0)
    release = threading.Event()
    backend._mock_rh.submit_tasks.side_effect = lambda batch: release.wait(5)

    t0 = time.monotonic()
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    assert time.monotonic() - t0 < 0.5
    assert backend._inflight_flushes  # the send is still running

    release.set()
    await _sent(backend)
    backend._mock_rh.submit_tasks.assert_called_once()
    await backend.shutdown()


@pytest.mark.asyncio
async def test_immediate_sends_stay_in_order():
    backend = await _init_backend(batch_window=0)
    release = threading.Event()
    seen = []

    def send(batch):
        release.wait(5)
        seen.extend(t["uid"] for t in batch)

    backend._mock_rh.submit_tasks.side_effect = send
    for i in range(5):
        await backend.submit_tasks([{"uid": f"t.{i}", "executable": "/bin/true"}])
        await asyncio.sleep(0.02)  # the first send is in flight for the rest
    release.set()
    await _sent(backend)
    assert seen == [f"t.{i}" for i in range(5)]
    await backend.shutdown()


@pytest.mark.asyncio
async def test_failed_immediate_send_marks_tasks_failed():
    """The send error no longer reaches the caller; the tasks fail through the callback, as a failed
    timer flush does."""
    backend = await _init_backend(batch_window=0)
    states = {}
    backend.register_callback(lambda task, state: states.__setitem__(task["uid"], state))
    backend._mock_rh.submit_tasks.side_effect = RuntimeError("HTTP 504 -- endpoint lost")

    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])  # no raise
    await _sent(backend)
    assert states.get("t.1") == "FAILED"
    await backend.shutdown()


@pytest.mark.asyncio
async def test_shutdown_waits_for_a_blocked_immediate_send():
    backend = await _init_backend(batch_window=0)
    release = threading.Event()
    sent = threading.Event()

    def send(batch):
        release.wait(5)
        sent.set()

    backend._mock_rh.submit_tasks.side_effect = send
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    threading.Timer(0.2, release.set).start()
    await backend.shutdown()
    assert sent.is_set()


@pytest.mark.asyncio
async def test_immediate_submits_during_a_send_go_out_together():
    """With batch_window=0, tasks submitted while a send is in flight are sent in one following
    request, in order, instead of one request each: one request per round trip would cap the backend
    at one task per round trip."""
    backend = await _init_backend(batch_window=0)
    release = threading.Event()
    batches = []

    def send(batch):
        release.wait(5)
        batches.append([t["uid"] for t in batch])

    backend._mock_rh.submit_tasks.side_effect = send
    await backend.submit_tasks([{"uid": "t.0", "executable": "/bin/true"}])
    await asyncio.sleep(0.05)  # t.0's send is in flight
    for i in range(1, 5):
        await backend.submit_tasks([{"uid": f"t.{i}", "executable": "/bin/true"}])
    release.set()
    await backend.shutdown()
    assert batches == [["t.0"], ["t.1", "t.2", "t.3", "t.4"]]


@pytest.mark.asyncio
async def test_immediate_sends_never_overlap():
    backend = await _init_backend(batch_window=0)
    active, peak, guard = [0], [0], threading.Lock()

    def send(batch):
        with guard:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.01)
        with guard:
            active[0] -= 1

    backend._mock_rh.submit_tasks.side_effect = send
    for i in range(20):
        await backend.submit_tasks([{"uid": f"t.{i}", "executable": "/bin/true"}])
        await asyncio.sleep(0.003)
    await backend.shutdown()
    assert peak[0] == 1
    sent = [t["uid"] for c in backend._mock_rh.submit_tasks.call_args_list for t in c[0][0]]
    assert sent == [f"t.{i}" for i in range(20)]


@pytest.mark.asyncio
async def test_immediate_submit_at_low_load_is_sent_at_once():
    backend = await _init_backend(batch_window=0)
    for i in range(2):
        await backend.submit_tasks([{"uid": f"t.{i}", "executable": "/bin/true"}])
        await _sent(backend)  # nothing in flight before the next submit
    calls = backend._mock_rh.submit_tasks.call_args_list
    assert [[t["uid"] for t in c[0][0]] for c in calls] == [["t.0"], ["t.1"]]
    await backend.shutdown()


@pytest.mark.asyncio
async def test_shutdown_sends_waiting_immediate_submits():
    """Tasks waiting behind a send in flight are sent before shutdown closes the client."""
    backend = await _init_backend(batch_window=0)
    release = threading.Event()
    order = []

    def send(batch):
        release.wait(5)
        order.extend(t["uid"] for t in batch)

    backend._mock_rh.submit_tasks.side_effect = send
    backend._mock_rh.close.side_effect = lambda: order.append("close")
    for i in range(3):
        await backend.submit_tasks([{"uid": f"t.{i}", "executable": "/bin/true"}])
        await asyncio.sleep(0.02)  # t.1 and t.2 wait behind t.0's send
    threading.Timer(0.2, release.set).start()
    await backend.shutdown()
    assert order == ["t.0", "t.1", "t.2", "close"]


@pytest.mark.asyncio
async def test_cancel_of_a_waiting_immediate_submit_is_not_sent():
    """A task waiting behind a send in flight is cancelled locally and never sent."""
    backend = await _init_backend(batch_window=0)
    release = threading.Event()
    sent = []

    def send(batch):
        release.wait(5)
        sent.extend(t["uid"] for t in batch)

    backend._mock_rh.submit_tasks.side_effect = send
    await backend.submit_tasks([{"uid": "t.0", "executable": "/bin/true"}])
    await asyncio.sleep(0.05)
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    assert await backend.cancel_task("t.1")
    release.set()
    await backend.shutdown()
    assert sent == ["t.0"]
    backend._mock_rh.cancel_task.assert_not_called()


@pytest.mark.asyncio
async def test_submit_tasks_sets_running_state():
    backend = await _init_backend()
    assert await backend.state() == "INITIALIZED"

    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    assert await backend.state() == "RUNNING"


# ---------------------------------------------------------------------------
# cancel_task
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cancel_task():
    backend = await _init_backend()
    backend._tasks["t.001"] = {"uid": "t.001", "state": "RUNNING"}
    cb = MagicMock()
    backend.register_callback(cb)

    result = await backend.cancel_task("t.001")
    assert result is True
    # terminal task is delivered via callback, then pruned from the registry
    task, state = cb.call_args[0]
    assert task["uid"] == "t.001"
    assert state == "CANCELED"
    assert task["state"] == "CANCELED"
    assert "t.001" not in backend._tasks
    backend._mock_rh.cancel_task.assert_called_once_with("t.001")


@pytest.mark.asyncio
async def test_cancel_unknown_task():
    backend = await _init_backend()
    result = await backend.cancel_task("no_such_task")
    assert result is False


# ---------------------------------------------------------------------------
# cancel_all_tasks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cancel_all_tasks():
    backend = await _init_backend()
    count = await backend.cancel_all_tasks()
    assert count == 5
    backend._mock_rh.cancel_all_tasks.assert_called_once()


# ---------------------------------------------------------------------------
# shutdown
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_shutdown_closes_clients():
    backend = await _init_backend()
    await backend.shutdown()

    backend._mock_rh.close.assert_called_once()
    backend._mock_rt.stop.assert_called_once()
    assert backend._rh is None
    assert backend._runtime is None
    assert await backend.state() == "SHUTDOWN"


# ---------------------------------------------------------------------------
# Notification handling
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_on_task_notification_single():
    # _on_task_notification marshals to the event loop; drive one tick to let
    # the scheduled handler run before asserting.
    backend = await _init_backend()
    backend._tasks["t.001"] = {"uid": "t.001", "state": "SUBMITTED"}
    cb = MagicMock()
    backend.register_callback(cb)

    backend._on_task_notification(
        endpoint="hpc1",
        plugin="rhapsody",
        topic="task_status",
        data={"uid": "t.001", "state": "DONE", "stdout": "hello\n", "exit_code": 0},
    )
    await asyncio.sleep(0)

    task, state = cb.call_args[0]
    assert state == "DONE"
    assert task["state"] == "DONE"
    assert task["stdout"] == "hello\n"
    assert "t.001" not in backend._tasks  # terminal -> pruned


@pytest.mark.asyncio
async def test_on_task_notification_batch():
    backend = await _init_backend()
    backend._tasks["t.001"] = {"uid": "t.001", "state": "SUBMITTED"}
    backend._tasks["t.002"] = {"uid": "t.002", "state": "SUBMITTED"}
    cb = MagicMock()
    backend.register_callback(cb)

    backend._on_task_notification(
        endpoint="hpc1",
        plugin="rhapsody",
        topic="task_status_batch",
        data={
            "tasks": [
                {"uid": "t.001", "state": "DONE"},
                {"uid": "t.002", "state": "FAILED", "error": "boom"},
            ]
        },
    )
    await asyncio.sleep(0)

    fired = {c.args[0]["uid"]: c.args for c in cb.call_args_list}
    assert fired["t.001"][1] == "DONE"
    assert fired["t.002"][1] == "FAILED"
    assert fired["t.002"][0]["error"] == "boom"
    # both terminal -> pruned
    assert "t.001" not in backend._tasks
    assert "t.002" not in backend._tasks


@pytest.mark.asyncio
async def test_on_task_notification_ignores_unknown_task():
    backend = await _init_backend()
    # No tasks registered — should not crash
    backend._on_task_notification(
        endpoint="hpc1",
        plugin="rhapsody",
        topic="task_status",
        data={"uid": "unknown", "state": "DONE"},
    )
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_on_task_notification_coerces_string_exception():
    """A string exception serialized over the wire must become a real BaseException so session.py
    raises it instead of silently treating the failed task as successful."""
    backend = await _init_backend()
    backend._tasks["t.001"] = {"uid": "t.001", "state": "SUBMITTED"}
    cb = MagicMock()
    backend.register_callback(cb)

    backend._on_task_notification(
        endpoint="hpc1",
        plugin="rhapsody",
        topic="task_status",
        data={"uid": "t.001", "state": "FAILED", "exception": "remote boom"},
    )
    await asyncio.sleep(0)

    task, _ = cb.call_args[0]
    exc = task["exception"]
    assert isinstance(exc, BaseException)
    assert "remote boom" in str(exc)


# ---------------------------------------------------------------------------
# state / context manager
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_state():
    backend = await _init_backend()
    assert await backend.state() == "INITIALIZED"


@pytest.mark.asyncio
async def test_context_manager():
    backend = _make_backend()
    rt, rh = _mock_runtime()
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        async with backend as b:
            assert b._initialized is True
        assert await b.state() == "SHUTDOWN"


# ---------------------------------------------------------------------------
# Endpoint auto-selection from the topology + registration failure
# ---------------------------------------------------------------------------


def _topo_entry(role, liveness="present", plugins=()):
    return {
        "role": role,
        "liveness": liveness,
        "plugins": {p: {"namespace": f"/{p}", "enabled": True} for p in plugins},
    }


@pytest.mark.asyncio
async def test_auto_select_endpoint_from_topology():
    """With no endpoint_name, the first present endpoint advertising a rhapsody plugin is picked."""
    topology = {
        "ep0": _topo_entry("endpoint", plugins=["sysinfo"]),  # no rhapsody
        "ep1": _topo_entry("endpoint", plugins=["rhapsody", "sysinfo"]),
        "ep2": _topo_entry("endpoint", plugins=["rhapsody"]),
    }
    backend = await _init_backend(endpoint_name=None, topology=topology)

    assert backend._endpoint_name == "ep1"
    backend._mock_rt.get_plugin.assert_called_once_with(
        "ep1", "rhapsody", backends=["dragon_v3"], init_timeout=120.0
    )


@pytest.mark.asyncio
async def test_auto_select_skips_broker_consumer_self_and_lost():
    """The broker (even if it hosts a rhapsody plugin), pure consumers, this runtime's own topology
    entry, and non-present endpoints must all be skipped."""
    topology = {
        "broker": _topo_entry("broker", plugins=["rhapsody"]),
        "rhapsody.test0000": _topo_entry("consumer", plugins=["rhapsody"]),  # self
        "watcher": _topo_entry("consumer", plugins=["rhapsody"]),
        "ep.lost": _topo_entry("endpoint", liveness="lost", plugins=["rhapsody"]),
        "ep.good": _topo_entry("endpoint", plugins=["rhapsody"]),
    }
    backend = await _init_backend(endpoint_name=None, topology=topology)

    assert backend._endpoint_name == "ep.good"


@pytest.mark.asyncio
async def test_auto_select_no_candidate_raises():
    """An empty/ineligible topology raises RuntimeError and stops the runtime."""
    topology = {
        "broker": _topo_entry("broker", plugins=["rhapsody"]),
        "ep0": _topo_entry("endpoint", plugins=["sysinfo"]),
    }
    backend = _make_backend(endpoint_name=None)
    rt, _ = _mock_runtime(topology=topology)
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        with pytest.raises(RuntimeError, match="no endpoint advertises"):
            await backend._async_init()

    rt.stop.assert_called_once()  # failed init must not leak the runtime
    assert backend._initialized is False


@pytest.mark.asyncio
async def test_registration_timeout_raises():
    """A silent start() timeout must be detected as a missed registration, failing with a message
    naming the broker — not a misleading 'no endpoint found'."""
    backend = _make_backend()
    rt, _ = _mock_runtime()
    rt.wait_registered = MagicMock(return_value=False)
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        with pytest.raises(RuntimeError, match="failed to register with ORBIT broker"):
            await backend._async_init()

    rt.stop.assert_called_once()
    assert backend._initialized is False


# ---------------------------------------------------------------------------
# Python-version compat for cloudpickled function tasks
#
# The check fires only for tasks that carry a cloudpickled function or
# pickled fields.  Executable / import-path function tasks bypass it.
# It queries sysinfo.host_role() once and caches the (major, minor)
# tuple on the backend instance.
# ---------------------------------------------------------------------------


def _runtime_with_sysinfo(rh, sysinfo_python_version):
    """Runtime mock whose ``get_plugin(eid, 'sysinfo')`` returns a sysinfo plugin reporting the
    given python_version, and whose ``get_plugin(eid, 'rhapsody', ...)`` returns *rh*."""
    sysinfo = MagicMock()
    sysinfo.host_role = MagicMock(
        return_value={
            "role": "compute",
            "scheduler": "slurm",
            "psij_executor": "slurm",
            "job_id": "12345",
            "python_version": sysinfo_python_version,
        }
    )
    sysinfo.close = MagicMock()

    rt, _ = _mock_runtime(rh=rh)

    def _get_plugin(eid, pname, **kwargs):
        return sysinfo if pname == "sysinfo" else rh

    rt.get_plugin = MagicMock(side_effect=_get_plugin)
    return rt, sysinfo


async def _init_backend_with_sysinfo(sysinfo_python_version, **kwargs):
    """Like _init_backend but with a sysinfo plugin returning the given python_version on
    host_role()."""
    kwargs.setdefault("batch_window", 0)  # immediate flush, no timer
    backend = _make_backend(**kwargs)
    rh = _mock_rhapsody_client()
    rt, si = _runtime_with_sysinfo(rh, sysinfo_python_version)
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        await backend._async_init()
    backend._mock_rt = rt
    backend._mock_rh = rh
    backend._mock_sysinfo = si
    return backend


@pytest.mark.asyncio
async def test_python_compat_skipped_for_executable_tasks():
    """No sysinfo lookup, no exception when batch contains only executable / import-path tasks."""
    client_mm = f"{sys.version_info.major}.{sys.version_info.minor}.0"
    backend = await _init_backend_with_sysinfo(client_mm)

    await backend.submit_tasks(
        [
            {"uid": "t.1", "executable": "/bin/true"},
            {"uid": "t.2", "function": "mod:func"},  # import-path, not pickled
        ]
    )

    await _sent(backend)
    backend._mock_rh.submit_tasks.assert_called_once()
    backend._mock_sysinfo.host_role.assert_not_called()


@pytest.mark.asyncio
async def test_python_compat_passes_for_matching_versions():
    """Cloudpickled task + matching endpoint Python -> submission proceeds."""
    client_mm = f"{sys.version_info.major}.{sys.version_info.minor}.0"
    backend = await _init_backend_with_sysinfo(client_mm)

    await backend.submit_tasks(
        [
            {"uid": "t.1", "function": "cloudpickle::ABCDEF"},
        ]
    )

    await _sent(backend)
    backend._mock_rh.submit_tasks.assert_called_once()
    backend._mock_sysinfo.host_role.assert_called_once()


@pytest.mark.asyncio
async def test_python_compat_raises_on_mismatch():
    """Cloudpickled task + endpoint on a different Python minor -> RuntimeError;
    rhapsody.submit_tasks is NOT called."""
    # Pick a minor version guaranteed to differ from the test runner's.
    other_minor = sys.version_info.minor + 1
    endpoint_pyver = f"{sys.version_info.major}.{other_minor}.0"
    backend = await _init_backend_with_sysinfo(endpoint_pyver)

    with pytest.raises(RuntimeError, match="cloudpickle is not portable"):
        await backend.submit_tasks(
            [
                {"uid": "t.1", "function": "cloudpickle::ABCDEF"},
            ]
        )

    backend._mock_rh.submit_tasks.assert_not_called()


@pytest.mark.asyncio
async def test_python_compat_caches_first_lookup():
    """Subsequent submits of cloudpickled tasks hit the sysinfo plugin only once (cached on the
    backend instance)."""
    client_mm = f"{sys.version_info.major}.{sys.version_info.minor}.0"
    backend = await _init_backend_with_sysinfo(client_mm)

    for _ in range(3):
        await backend.submit_tasks(
            [
                {"uid": f"t.{_}", "function": "cloudpickle::ABCDEF"},
            ]
        )

    await _sent(backend)
    sent = [t["uid"] for c in backend._mock_rh.submit_tasks.call_args_list for t in c[0][0]]
    assert sent == ["t.0", "t.1", "t.2"]  # sends may coalesce
    backend._mock_sysinfo.host_role.assert_called_once()


@pytest.mark.asyncio
async def test_python_compat_pickled_fields_marker_triggers_check():
    """A task with ``_pickled_fields`` (no cloudpickle:: prefix) still
    triggers the check, because the deserialization path is the same."""
    other_minor = sys.version_info.minor + 1
    endpoint_pyver = f"{sys.version_info.major}.{other_minor}.0"
    backend = await _init_backend_with_sysinfo(endpoint_pyver)

    with pytest.raises(RuntimeError, match="cloudpickle is not portable"):
        await backend.submit_tasks(
            [
                {"uid": "t.1", "function": "mod:func", "_pickled_fields": ["args"]},
            ]
        )
    backend._mock_rh.submit_tasks.assert_not_called()


@pytest.mark.asyncio
async def test_python_compat_fails_fast_under_default_batching():
    """The compat check must propagate to the submit_tasks() caller even when batching is enabled
    (the common case) — not vanish into a deferred flush.

    The offending task must not be registered locally either.
    """
    other_minor = sys.version_info.minor + 1
    endpoint_pyver = f"{sys.version_info.major}.{other_minor}.0"
    backend = await _init_backend_with_sysinfo(endpoint_pyver, batch_window=0.25)

    with pytest.raises(RuntimeError, match="cloudpickle is not portable"):
        await backend.submit_tasks(
            [
                {"uid": "t.1", "function": "cloudpickle::ABCDEF"},
            ]
        )

    backend._mock_rh.submit_tasks.assert_not_called()
    assert "t.1" not in backend._tasks


@pytest.mark.asyncio
async def test_sysinfo_client_closed_after_compat_lookup():
    """The throwaway sysinfo client is closed after the lookup so its auto-registered ephemeral
    session does not linger on the endpoint."""
    client_mm = f"{sys.version_info.major}.{sys.version_info.minor}.0"
    backend = await _init_backend_with_sysinfo(client_mm)

    await backend.submit_tasks([{"uid": "t.1", "function": "cloudpickle::ABCDEF"}])

    backend._mock_sysinfo.host_role.assert_called_once()
    backend._mock_sysinfo.close.assert_called_once()


@pytest.mark.asyncio
async def test_python_compat_retries_after_lookup_failure():
    """A transient sysinfo lookup failure must not permanently disable the check — the next
    submission retries the lookup."""
    client_mm = f"{sys.version_info.major}.{sys.version_info.minor}.0"
    backend = await _init_backend_with_sysinfo(client_mm)

    # First lookup blows up (e.g. plugin not ready); second succeeds.
    backend._mock_sysinfo.host_role.side_effect = [
        RuntimeError("endpoint not ready"),
        {"role": "compute", "python_version": client_mm},
    ]

    # First submit: lookup fails -> check skipped, submission still proceeds,
    # and the check stays armed for a retry.
    await backend.submit_tasks([{"uid": "t.1", "function": "cloudpickle::X"}])
    assert backend._endpoint_python_lookup_done is False

    # Second submit: lookup retried and settles.
    await backend.submit_tasks([{"uid": "t.2", "function": "cloudpickle::X"}])
    assert backend._endpoint_python_lookup_done is True
    assert backend._mock_sysinfo.host_role.call_count == 2
    await _sent(backend)
    assert backend._mock_rh.submit_tasks.call_count == 2


# ---------------------------------------------------------------------------
# cancel_all_tasks: local state + callbacks, and terminal-callback dedup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cancel_all_updates_local_state_and_callbacks():
    """cancel_all_tasks marks every non-terminal local task CANCELED and fires its callback, leaving
    already-terminal tasks untouched."""
    backend = await _init_backend()
    backend._tasks = {
        "t.1": {"uid": "t.1", "state": "RUNNING"},
        "t.2": {"uid": "t.2", "state": "DONE"},  # terminal -> skip
        "t.3": {"uid": "t.3", "state": "SUBMITTED"},
    }
    cb = MagicMock()
    backend.register_callback(cb)

    await backend.cancel_all_tasks()

    # cancelled tasks fire CANCELED then are pruned; the already-terminal one
    # is left untouched.
    assert "t.1" not in backend._tasks
    assert "t.3" not in backend._tasks
    assert backend._tasks["t.2"]["state"] == "DONE"

    fired = {call.args[0]["uid"] for call in cb.call_args_list}
    assert fired == {"t.1", "t.3"}
    assert all(call.args[1] == "CANCELED" for call in cb.call_args_list)


@pytest.mark.asyncio
async def test_terminal_callback_fires_once_across_cancel_and_sse():
    """A local cancel and the matching CANCELED SSE notification must not double-fire the terminal
    callback."""
    backend = await _init_backend()
    backend._tasks["t.1"] = {"uid": "t.1", "state": "RUNNING"}
    cb = MagicMock()
    backend.register_callback(cb)

    await backend.cancel_task("t.1")  # local path fires once, prunes t.1
    # the matching CANCELED SSE notification arrives afterwards and is ignored
    # because t.1 is no longer tracked
    backend._on_task_notification(
        endpoint="hpc1",
        plugin="rhapsody",
        topic="task_status",
        data={"uid": "t.1", "state": "CANCELED"},
    )
    await asyncio.sleep(0)

    assert cb.call_count == 1
    assert "t.1" not in backend._tasks


# ---------------------------------------------------------------------------
# Batch flushing: lock is released during the network send, sends stay
# serialized/ordered, and buffered tasks survive shutdown
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_batch_send_releases_lock_during_send():
    """A slow batch send must not hold the batch lock — other submitters can keep buffering while
    the network flush is in flight.

    With the send performed under the batch lock this would dead-time out.
    """
    backend = await _init_backend(batch_window=10, batch_limit=2)

    send_started = threading.Event()
    release_send = threading.Event()

    def slow_submit(batch):
        send_started.set()
        release_send.wait(timeout=5)
        return [{"uid": batch[0]["uid"], "state": "SUBMITTED"}]

    backend._mock_rh.submit_tasks = MagicMock(side_effect=slow_submit)

    # Fill the buffer (limit=2) → inline flush that blocks inside the send.
    first = asyncio.create_task(
        backend.submit_tasks(
            [
                {"uid": "t.1", "executable": "/bin/true"},
                {"uid": "t.2", "executable": "/bin/true"},
            ]
        )
    )

    # Wait until the send is actually in flight in the worker thread.
    assert await asyncio.to_thread(send_started.wait, 5)

    # While the send is blocked, another submit must still complete (buffer)
    # rather than hang on the batch lock.
    await asyncio.wait_for(
        backend.submit_tasks([{"uid": "t.3", "executable": "/bin/true"}]),
        timeout=1.0,
    )
    assert "t.3" in backend._tasks

    release_send.set()
    await asyncio.wait_for(first, timeout=5)
    await backend.shutdown()


@pytest.mark.asyncio
async def test_batch_sends_are_serialized():
    """Concurrent flushes must not call the client concurrently — the send lock serializes them, so
    at most one send runs at a time."""
    backend = await _init_backend(batch_window=10, batch_limit=1)

    counter_lock = threading.Lock()
    state = {"cur": 0, "max": 0}
    order = []

    def rec(batch):
        with counter_lock:
            state["cur"] += 1
            state["max"] = max(state["max"], state["cur"])
        time.sleep(0.02)
        with counter_lock:
            state["cur"] -= 1
        order.append(batch[0]["uid"])
        return [{"uid": batch[0]["uid"], "state": "SUBMITTED"}]

    backend._mock_rh.submit_tasks = MagicMock(side_effect=rec)

    # limit=1 → each submit flushes immediately; fire several concurrently.
    await asyncio.gather(
        *[backend.submit_tasks([{"uid": f"t.{i}", "executable": "/bin/true"}]) for i in range(5)]
    )

    assert len(order) == 5
    assert state["max"] == 1


@pytest.mark.asyncio
async def test_shutdown_flushes_buffered_tasks():
    """Tasks still buffered when shutdown is called are flushed, not dropped."""
    backend = await _init_backend(batch_window=10, batch_limit=100)

    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    backend._mock_rh.submit_tasks.assert_not_called()  # buffered, not sent yet

    await backend.shutdown()

    backend._mock_rh.submit_tasks.assert_called_once()
    sent = backend._mock_rh.submit_tasks.call_args[0][0]
    assert [t["uid"] for t in sent] == ["t.1"]


@pytest.mark.asyncio
async def test_sse_notification_applied_on_loop_thread():
    """A notification delivered from a non-loop (SSE) thread must be applied on the event-loop
    thread — never on the caller's thread — so it can't race loop-side writers of self._tasks."""
    backend = await _init_backend()
    backend._tasks["t.1"] = {"uid": "t.1", "state": "SUBMITTED"}

    applied = {}
    orig_apply = backend._apply_task_update

    def spy(body):
        applied["thread"] = threading.get_ident()
        return orig_apply(body)

    backend._apply_task_update = spy

    sse = {}

    def deliver():
        sse["thread"] = threading.get_ident()
        backend._on_task_notification(
            endpoint="e",
            plugin="rhapsody",
            topic="task_status",
            data={"uid": "t.1", "state": "RUNNING"},  # non-terminal: stays tracked
        )

    t = threading.Thread(target=deliver)
    t.start()
    t.join()

    # Scheduled on the loop, but not run yet (we haven't yielded).
    assert "thread" not in applied
    assert backend._tasks["t.1"]["state"] == "SUBMITTED"

    await asyncio.sleep(0)

    loop_thread = threading.get_ident()
    assert applied["thread"] == loop_thread  # applied on the loop thread
    assert applied["thread"] != sse["thread"]  # not the SSE (caller) thread
    assert backend._tasks["t.1"]["state"] == "RUNNING"


# ---------------------------------------------------------------------------
# Memory bounding + cancel of still-buffered tasks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_terminal_tasks_are_pruned():
    """Reaching a terminal state drops the task from _tasks and _terminal_fired so the backend does
    not retain every task it ever ran."""
    backend = await _init_backend(batch_window=0)
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    assert "t.1" in backend._tasks

    backend._on_task_notification(
        endpoint="e",
        plugin="rhapsody",
        topic="task_status",
        # stdout present: an executable without it is fetched first (see the
        # DONE-executable tests below), which is not what this test is about
        data={"uid": "t.1", "state": "DONE", "stdout": ""},
    )
    await asyncio.sleep(0)

    assert "t.1" not in backend._tasks
    assert "t.1" not in backend._terminal_fired


@pytest.mark.asyncio
async def test_cancel_buffered_task_skips_remote_and_is_not_flushed():
    """Cancelling a task still in the batch buffer removes it from the buffer, skips the remote
    cancel (endpoint never received it), and it is not sent on the next flush."""
    backend = await _init_backend(batch_window=10, batch_limit=100)  # stays buffered

    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    assert any(t.get("uid") == "t.1" for t in backend._batch_buffer)

    ok = await backend.cancel_task("t.1")
    assert ok is True
    backend._mock_rh.cancel_task.assert_not_called()  # not submitted yet
    assert not any(t.get("uid") == "t.1" for t in backend._batch_buffer)  # dropped

    # A subsequent shutdown flush must not send the cancelled task.
    await backend.shutdown()
    backend._mock_rh.submit_tasks.assert_not_called()


@pytest.mark.asyncio
async def test_cancel_submitted_task_calls_remote():
    """A task already submitted (not buffered) still goes to the remote cancel."""
    backend = await _init_backend(batch_window=0)  # immediate submit, no buffering
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    await _sent(backend)  # the background send has reached the endpoint
    assert not backend._batch_buffer

    ok = await backend.cancel_task("t.1")
    assert ok is True
    backend._mock_rh.cancel_task.assert_called_once_with("t.1")


@pytest.mark.asyncio
async def test_cancel_all_drops_buffered_tasks():
    """cancel_all_tasks clears the local buffer so buffered tasks are not flushed after
    cancellation."""
    backend = await _init_backend(batch_window=10, batch_limit=100)
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])
    assert backend._batch_buffer

    await backend.cancel_all_tasks()
    assert backend._batch_buffer == []

    await backend.shutdown()
    backend._mock_rh.submit_tasks.assert_not_called()


# ---------------------------------------------------------------------------
# Pool mode (dispatcher-managed pools)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pool_mode_targets_broker_and_forwards_session_kwargs():
    """With a pool and no endpoint, the broker participant (hosting the dispatcher) is the target --
    no endpoint auto-selection -- and session kwargs ride into get_plugin so the backend can join a
    session by sid."""
    backend = await _init_backend(
        endpoint_name=None,
        pool="insitu",
        plugin_name="task_dispatcher",
        session_kwargs={"sid": "session.abc"},
    )

    assert backend._endpoint_name == "broker"
    backend._mock_rt.get_plugin.assert_called_once_with(
        "broker",
        "task_dispatcher",
        backends=["dragon_v3"],
        init_timeout=120.0,
        sid="session.abc",
    )


@pytest.mark.asyncio
async def test_pool_mode_stamps_tasks():
    """Every submitted task carries the backend's pool; an explicit per-task pool wins."""
    backend = await _init_backend(
        endpoint_name=None, pool="insitu", plugin_name="task_dispatcher", batch_window=0
    )

    await backend.submit_tasks(
        [
            {"uid": "t.001", "executable": "/bin/echo"},
            {"uid": "t.002", "executable": "/bin/echo", "pool": "special"},
        ]
    )

    await _sent(backend)
    submitted = backend._mock_rh.submit_tasks.call_args[0][0]
    assert submitted[0]["pool"] == "insitu"
    assert submitted[1]["pool"] == "special"


@pytest.mark.asyncio
async def test_pool_mode_compat_resolves_executing_endpoint():
    """The cloudpickle python handshake compares against the pool's executing endpoint (from the
    dispatcher's pool detail), not the dispatcher's host."""
    import sys

    backend = await _init_backend(
        endpoint_name=None, pool="insitu", plugin_name="task_dispatcher", batch_window=0
    )
    backend._mock_rh.pool_detail = MagicMock(
        return_value={"name": "insitu", "endpoint_name": "compute_ep"}
    )

    si = MagicMock()
    mm = sys.version_info
    si.host_role = MagicMock(return_value={"python_version": f"{mm.major}.{mm.minor}.0"})
    si.close = MagicMock()
    backend._mock_rt.get_plugin = MagicMock(return_value=si)

    def fn():
        return 42

    await backend.submit_tasks([{"uid": "t.003", "function": fn}])

    backend._mock_rt.get_plugin.assert_called_once_with("compute_ep", "sysinfo")
    assert backend._endpoint_python_mm == (mm.major, mm.minor)


@pytest.mark.asyncio
async def test_notification_of_other_session_is_ignored():
    """Task notifications are broadcast to every client of the plugin and
    uids are per-client counters: only this session's (or sid-less) ones
    may update our tasks."""
    backend = await _init_backend()
    backend._session_sid = backend._mock_rh.sid = "sid-me"
    backend._tasks["t.1"] = {"uid": "t.1", "state": "SUBMITTED"}
    backend._tasks["t.2"] = {"uid": "t.2", "state": "SUBMITTED"}

    backend._handle_notification(
        "task_status", {"uid": "t.1", "state": "RUNNING", "sid": "sid-other"}
    )
    backend._handle_notification(
        "task_status_batch", {"sid": "sid-other", "tasks": [{"uid": "t.2", "state": "RUNNING"}]}
    )
    assert backend._tasks["t.1"]["state"] == "SUBMITTED"
    assert backend._tasks["t.2"]["state"] == "SUBMITTED"

    backend._handle_notification("task_status", {"uid": "t.1", "state": "RUNNING", "sid": "sid-me"})
    backend._handle_notification(  # older endpoint: no sid
        "task_status_batch", {"tasks": [{"uid": "t.2", "state": "RUNNING"}]}
    )
    assert backend._tasks["t.1"]["state"] == "RUNNING"
    assert backend._tasks["t.2"]["state"] == "RUNNING"


@pytest.mark.asyncio
async def test_session_filter_survives_shutdown_state():
    """While the client is closed (sid cleared) or gone (shutdown), the sid
    cached at init still filters: own notifications pass, foreign ones don't."""
    backend = await _init_backend()
    backend._session_sid = "sid-me"
    backend._tasks["t.1"] = {"uid": "t.1", "state": "SUBMITTED"}

    backend._mock_rh.sid = None  # client closed: live sid cleared
    backend._handle_notification("task_status", {"uid": "t.1", "state": "RUNNING", "sid": "sid-me"})
    backend._handle_notification("task_status", {"uid": "t.1", "state": "FAILED", "sid": "sid-x"})
    assert backend._tasks["t.1"]["state"] == "RUNNING"

    backend._rh = None  # backend shut down
    backend._handle_notification(
        "task_status", {"uid": "t.1", "state": "FAILED", "sid": "sid-other"}
    )
    assert backend._tasks["t.1"]["state"] == "RUNNING"


@pytest.mark.asyncio
async def test_session_filter_follows_reregistration():
    """After a re-registration both sessions count as ours: completions of
    tasks submitted under the old one still arrive; others are dropped."""
    backend = await _init_backend()
    backend._session_sid = "sid-old"
    backend._mock_rh.sid = "sid-new"
    backend._tasks["t.1"] = {"uid": "t.1", "state": "SUBMITTED"}
    backend._tasks["t.2"] = {"uid": "t.2", "state": "SUBMITTED"}
    backend._handle_notification(
        "task_status", {"uid": "t.1", "state": "RUNNING", "sid": "sid-old"}
    )
    backend._handle_notification(
        "task_status", {"uid": "t.2", "state": "RUNNING", "sid": "sid-new"}
    )
    backend._handle_notification("task_status", {"uid": "t.1", "state": "FAILED", "sid": "sid-x"})
    assert backend._tasks["t.1"]["state"] == "RUNNING"
    assert backend._tasks["t.2"]["state"] == "RUNNING"


@pytest.mark.asyncio
async def test_empty_sid_counts_as_unstamped():
    backend = await _init_backend()
    backend._session_sid = backend._mock_rh.sid = "sid-me"
    backend._tasks["t.1"] = {"uid": "t.1", "state": "SUBMITTED"}
    backend._handle_notification("task_status", {"uid": "t.1", "state": "RUNNING", "sid": ""})
    assert backend._tasks["t.1"]["state"] == "RUNNING"


@pytest.mark.asyncio
async def test_unknown_own_sid_does_not_drop_notifications():
    """Without a known own session id nothing is filtered (no silent hang)."""
    backend = await _init_backend()
    backend._session_sid = backend._mock_rh.sid = None
    backend._tasks["t.1"] = {"uid": "t.1", "state": "SUBMITTED"}
    backend._handle_notification("task_status", {"uid": "t.1", "state": "RUNNING", "sid": "s.1"})
    assert backend._tasks["t.1"]["state"] == "RUNNING"


@pytest.mark.asyncio
async def test_foreign_notification_dropped_before_loop():
    """A foreign frame is dropped on the callback thread, not scheduled."""
    backend = await _init_backend()
    backend._session_sid = backend._mock_rh.sid = "sid-me"
    backend._loop = MagicMock()
    backend._loop.is_closed.return_value = False
    backend._on_task_notification("e", "rhapsody", "task_status", {"uid": "t.1", "sid": "sid-x"})
    backend._loop.call_soon_threadsafe.assert_not_called()
    backend._on_task_notification("e", "rhapsody", "task_status", {"uid": "t.1", "sid": "sid-me"})
    backend._loop.call_soon_threadsafe.assert_called_once()


@pytest.mark.asyncio
async def test_init_caches_plugin_session_sid():
    """The filter's session id is taken from the plugin client at init."""
    backend = _make_backend()
    rt, rh = _mock_runtime()
    rh.sid = "sid-from-client"
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        await backend._async_init()
    assert backend._session_sid == "sid-from-client"


# ---------------------------------------------------------------------------
# Session-scoped task callbacks
# ---------------------------------------------------------------------------


class _FakeRuntime:
    """A minimal real runtime (not a MagicMock), so the backend's signature-based feature detection
    sees real parameters.

    ``scoped`` selects the callback API: with a named ``session`` parameter (radical.orbit with
    session scoping) or the base contract without it.  Every call is appended to ``log``.
    """

    def __init__(self, rh, log, scoped=True):
        self.name = "rhapsody.test0000"
        self.broker_url = "http://localhost:8000"
        self.log = log
        self._rh = rh
        if scoped:
            self.register_callback = self._register_scoped
            self.unregister_callback = self._unregister_scoped
        else:
            self.register_callback = self._register_base
            self.unregister_callback = self._unregister_base

    def start(self, wait=True, timeout=None):
        return self

    def wait_registered(self, timeout=None):
        return True

    def topology(self):
        return {}

    def get_plugin(self, eid, pname, **kwargs):
        return self._rh

    def stop(self):
        self.log.append(("stop",))

    def _register_scoped(
        self, endpoint_id=None, plugin_name=None, topic=None, callback=None, session=None
    ):
        self.log.append(("register", endpoint_id, plugin_name, topic, callback, session))

    def _unregister_scoped(
        self, endpoint_id=None, plugin_name=None, topic=None, callback=None, session=None
    ):
        self.log.append(("unregister", endpoint_id, plugin_name, topic, callback, session))

    def _register_base(self, endpoint_id=None, plugin_name=None, topic=None, callback=None):
        self.log.append(("register", endpoint_id, plugin_name, topic, callback))

    def _unregister_base(self, endpoint_id=None, plugin_name=None, topic=None, callback=None):
        self.log.append(("unregister", endpoint_id, plugin_name, topic, callback))


async def _init_backend_fake_rt(scoped=True, sid="sid-me"):
    log = []
    rh = _mock_rhapsody_client(sid=sid)
    rh.close = MagicMock(side_effect=lambda: log.append(("close",)))
    rt = _FakeRuntime(rh, log, scoped=scoped)
    backend = _make_backend()
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        await backend._async_init()
    return backend, rt, rh, log


@pytest.mark.asyncio
async def test_mock_runtime_stays_unscoped():
    """A MagicMock runtime accepts any kwarg but has no named ``session``: unscoped."""
    backend = await _init_backend()
    assert backend._scoped_sid is None
    backend._mock_rt.register_callback.assert_not_called()
    assert backend._mock_rh.register_notification_callback.call_count == 2
    await backend.shutdown()
    backend._mock_rt.unregister_callback.assert_not_called()


@pytest.mark.asyncio
async def test_scoped_registration_on_runtime():
    backend, rt, rh, log = await _init_backend_fake_rt(scoped=True)
    cb = backend._on_task_notification
    assert log == [
        ("register", "test_endpoint", "rhapsody", "task_status", cb, "sid-me"),
        ("register", "test_endpoint", "rhapsody", "task_status_batch", cb, "sid-me"),
    ]
    rh.register_notification_callback.assert_not_called()
    assert backend._scoped_sid == "sid-me"


@pytest.mark.asyncio
async def test_scoped_unregister_after_close_before_stop():
    backend, rt, rh, log = await _init_backend_fake_rt(scoped=True)
    cb = backend._on_task_notification
    del log[:]
    await backend.shutdown()
    assert log == [
        ("close",),
        ("unregister", "test_endpoint", "rhapsody", "task_status", cb, "sid-me"),
        ("unregister", "test_endpoint", "rhapsody", "task_status_batch", cb, "sid-me"),
        ("stop",),
    ]
    assert backend._scoped_sid is None


@pytest.mark.asyncio
async def test_scoped_unregister_failure_still_stops_runtime():
    backend, rt, rh, log = await _init_backend_fake_rt(scoped=True)

    def boom(**kwargs):
        raise RuntimeError("gone")

    rt.unregister_callback = boom
    del log[:]
    await backend.shutdown()
    assert log == [("close",), ("stop",)]
    assert backend._runtime is None


@pytest.mark.asyncio
async def test_base_contract_runtime_falls_back_to_unscoped():
    backend, rt, rh, log = await _init_backend_fake_rt(scoped=False)
    assert backend._scoped_sid is None
    assert [c[1]["topic"] for c in rh.register_notification_callback.call_args_list] == [
        "task_status",
        "task_status_batch",
    ]
    assert log == []
    await backend.shutdown()
    assert log == [("close",), ("stop",)]  # no unregister without session support


@pytest.mark.asyncio
async def test_unknown_sid_falls_back_to_unscoped():
    backend, rt, rh, log = await _init_backend_fake_rt(scoped=True, sid=None)
    assert backend._scoped_sid is None
    assert rh.register_notification_callback.call_count == 2
    assert log == []
    await backend.shutdown()
    assert log == [("close",), ("stop",)]


@pytest.mark.asyncio
async def test_real_runtime_drops_foreign_session_events():
    """End to end through a real ``EndpointRuntime._on_event``: another session's event never
    reaches the backend callback, a session-less one does."""
    orbit = pytest.importorskip("radical.orbit")
    from radical.orbit import protocol

    real_rt_cls = orbit.EndpointRuntime
    if not orbit_mod._has_session_param(real_rt_cls.register_callback):
        pytest.skip("radical.orbit without session-scoped callbacks")

    rt = real_rt_cls(broker_url="http://localhost:1", name="rhapsody.test0000")
    rt._emit = MagicMock()  # no broker: swallow (un)subscribe frames
    rt._cb = MagicMock()  # run callbacks inline instead of on the callback thread
    rt._cb.submit = lambda cb, *args: cb(*args)
    rt.start = MagicMock(return_value=rt)
    rt.wait_registered = MagicMock(return_value=True)
    rh = _mock_rhapsody_client(sid="sid-me")
    rt.get_plugin = MagicMock(return_value=rh)
    rt.stop = MagicMock()

    backend = _make_backend()
    with patch("rhapsody.backends.execution.orbit.EndpointRuntime", return_value=rt):
        await backend._async_init()
    assert backend._scoped_sid == "sid-me"
    rh.register_notification_callback.assert_not_called()

    seen = []
    backend._is_foreign = lambda data: seen.append(data) or False  # count arrivals only

    def event(session):
        return protocol.Event(
            src="test_endpoint",
            plugin="rhapsody",
            topic="task_status",
            session=session,
            data={"uid": "t.1", "state": "RUNNING"},
        )

    rt._on_event(event("sid-other"))
    assert seen == []
    rt._on_event(event(None))
    assert len(seen) == 1
    rt._on_event(event("sid-me"))
    assert len(seen) == 2

    await backend.shutdown()
    with rt._cb_lock:
        assert not rt._callbacks  # scoped registrations removed


# ---------------------------------------------------------------------------
# DONE executables: stdout is fetched, not taken from the notification
# ---------------------------------------------------------------------------


async def _settle():
    """Let the fetch coroutine and its to_thread call complete."""
    for _ in range(50):
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_done_executable_fetches_stdout_before_callback():
    """The ORBIT plugin's DONE notification carries no stdout; an executable's result is its stdout,
    so the backend fetches the task and only then fires."""
    backend = await _init_backend(batch_window=0)
    backend._mock_rh.get_task = MagicMock(
        return_value={"uid": "t.1", "state": "DONE", "stdout": "42\n", "stderr": "", "exit_code": 0}
    )
    fired = []
    backend.register_callback(lambda task, state: fired.append((dict(task), state)))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/echo", "arguments": ["42"]}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE", "exit_code": 0})
    assert fired == []  # not before the fetch

    await _settle()
    backend._mock_rh.get_task.assert_called_once_with("t.1")
    assert len(fired) == 1
    task, state = fired[0]
    assert state == "DONE"
    assert task["stdout"] == "42\n"
    assert "t.1" not in backend._tasks
    assert backend._output_fetches == {}


@pytest.mark.asyncio
async def test_done_function_task_needs_no_fetch():
    """A function task's result rides in the notification (return_value)."""
    backend = await _init_backend(batch_window=0)
    backend._mock_rh.get_task = MagicMock()
    fired = []
    backend.register_callback(lambda task, state: fired.append(state))
    await backend.submit_tasks([{"uid": "t.1", "function": "cloudpickle::X"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE", "return_value": 7})
    assert fired == ["DONE"]
    backend._mock_rh.get_task.assert_not_called()


@pytest.mark.asyncio
async def test_done_executable_with_stdout_needs_no_fetch():
    """A notification that already carries stdout is used as is."""
    backend = await _init_backend(batch_window=0)
    backend._mock_rh.get_task = MagicMock()
    fired = []
    backend.register_callback(lambda task, state: fired.append(task["stdout"]))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE", "stdout": "x"})
    assert fired == ["x"]
    backend._mock_rh.get_task.assert_not_called()


@pytest.mark.asyncio
async def test_done_executable_fetch_failure_reports_failed():
    """If the output cannot be fetched, the task fails with the reason instead of hanging or
    resolving without its result."""
    backend = await _init_backend(batch_window=0)
    backend._mock_rh.get_task = MagicMock(side_effect=RuntimeError("404 gone"))
    fired = []
    backend.register_callback(lambda task, state: fired.append((task.get("exception"), state)))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE"})
    await _settle()

    assert len(fired) == 1
    exc, state = fired[0]
    assert state == "FAILED"
    assert isinstance(exc, RuntimeError) and "404 gone" in str(exc)
    assert "t.1" not in backend._tasks


@pytest.mark.asyncio
async def test_duplicate_done_executable_fetches_and_fires_once():
    """A repeated DONE while the fetch is in flight neither fetches nor fires twice."""
    backend = await _init_backend(batch_window=0)
    backend._mock_rh.get_task = MagicMock(return_value={"uid": "t.1", "stdout": "ok"})
    fired = []
    backend.register_callback(lambda task, state: fired.append(state))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE"})
    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE"})
    await _settle()

    backend._mock_rh.get_task.assert_called_once_with("t.1")
    assert fired == ["DONE"]


@pytest.mark.asyncio
async def test_shutdown_waits_for_output_fetch():
    """Shutdown lets an in-flight output fetch finish while the client is open."""
    backend = await _init_backend(batch_window=0)

    def slow_get_task(uid):
        time.sleep(0.2)
        return {"uid": uid, "stdout": "late"}

    backend._mock_rh.get_task = MagicMock(side_effect=slow_get_task)
    fired = []
    backend.register_callback(lambda task, state: fired.append(task["stdout"]))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE"})
    await backend.shutdown()

    assert fired == ["late"]


@pytest.mark.asyncio
async def test_cancel_during_output_fetch_is_a_noop():
    """A task whose output is being fetched is already DONE: cancel neither reaches the endpoint
    nor fires CANCELED, and DONE fires once with the result."""
    backend = await _init_backend(batch_window=0)

    def slow_get_task(uid):
        time.sleep(0.2)
        return {"uid": uid, "stdout": "result"}

    backend._mock_rh.get_task = MagicMock(side_effect=slow_get_task)
    backend._mock_rh.cancel_task = MagicMock()
    fired = []
    backend.register_callback(lambda task, state: fired.append((state, task.get("stdout"))))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE"})
    assert await backend.cancel_task("t.1") is False
    await _settle()
    await asyncio.sleep(0.3)

    backend._mock_rh.cancel_task.assert_not_called()
    assert fired == [("DONE", "result")]


@pytest.mark.asyncio
async def test_fetched_task_without_stdout_reports_failed():
    """A fetched task without stdout (a pool dispatcher's TaskRecord) fails instead of resolving
    DONE with an empty result."""
    backend = await _init_backend(batch_window=0)
    backend._mock_rh.get_task = MagicMock(return_value={"uid": "t.1", "state": "DONE"})
    fired = []
    backend.register_callback(lambda task, state: fired.append((state, task.get("exception"))))
    await backend.submit_tasks([{"uid": "t.1", "executable": "/bin/true"}])

    backend._handle_notification("task_status", {"uid": "t.1", "state": "DONE"})
    await _settle()

    assert len(fired) == 1
    state, exc = fired[0]
    assert state == "FAILED"
    assert isinstance(exc, RuntimeError) and "no stdout" in str(exc)
    assert "t.1" not in backend._tasks


def test_orbit_backend_exported_from_rhapsody_backends():
    """OrbitExecutionBackend is importable from rhapsody.backends like the other backends."""
    import rhapsody.backends as backends
    from rhapsody.backends import OrbitExecutionBackend as Exported

    assert Exported is OrbitExecutionBackend
    assert "OrbitExecutionBackend" in backends.__all__
