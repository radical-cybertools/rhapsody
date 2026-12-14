from __future__ import annotations

import asyncio
import copy
import functools
import logging
import operator
import os
import uuid
from collections import OrderedDict
from typing import TYPE_CHECKING
from typing import Callable

from rhapsody.api.errors import TaskExecutionError

if TYPE_CHECKING:
    from rhapsody.api.task import BaseTask
    from rhapsody.backends.base import BaseBackend
    from rhapsody.backends.data.base import DataBackend
    from rhapsody.telemetry.manager import TelemetryManager


logger = logging.getLogger(__name__)

# How many ended tasks a Session keeps by default, so that a repeat of their uid gets their outcome.
# About 21 MB for no-op tasks; a task's return value and output add to it.
DEFAULT_RETAINED_TASKS = 100_000

# The fields a task's run fills in. A repeat of the task gets them.
RESULT_FIELDS = ("state", "return_value", "response", "exception", "stdout", "stderr", "exit_code")
_EXCEPTION_AT = RESULT_FIELDS.index("exception")
_RESULTS = operator.itemgetter(*RESULT_FIELDS)


def _results(task: dict | BaseTask) -> tuple:
    """A task's result values, in RESULT_FIELDS order."""
    try:
        return _RESULTS(task)
    except KeyError:  # a plain dict task may lack some
        return tuple(map(task.get, RESULT_FIELDS))


class TaskStateManager:
    """Centralized manager for task state updates and monitoring.

    This class subscribes to backend callbacks and provides a synchronization mechanism for waiting
    on task completion.

    It also keeps the Session's record of uids. A uid names one task: a task submitted with the
    uid of a running or ended task is a repeat. It attaches to that task and never reaches a
    backend. The record holds the running tasks and the outcomes of the last ``retained`` ended
    tasks (all of them if ``retained`` is None).
    """

    def __init__(self, retained: int | None = DEFAULT_RETAINED_TASKS):
        if retained is not None and (
            not isinstance(retained, int) or isinstance(retained, bool) or retained < 0
        ):
            raise ValueError(f"retained must be None or an int >= 0, not {retained!r}")
        self._task_futures: dict[str, asyncio.Future] = {}
        self._terminal_states = set()  # Will be populated by backends
        self._loop: asyncio.AbstractEventLoop | None = None
        # Telemetry observer — set by Session.enable_telemetry(), None = zero cost
        self._telemetry_observer: Callable[[dict, str], None] | None = None
        # Tasks submitted through the Session that have not ended: the first task of each uid.
        self._running: dict[str, dict | BaseTask] = {}
        # Repeats of running tasks, by uid. They get the task's state and, at its end, its results.
        self._repeats: dict[str, list[dict | BaseTask]] = {}
        # Ended tasks, oldest first: uid -> the result values in RESULT_FIELDS order, then the
        # module and qualified name of the task's function and its executable, to warn about a
        # repeat that differs. Names and plain values keep the tuples out of the garbage
        # collector's way.
        self._ended: OrderedDict[str, tuple] = OrderedDict()
        self._retained = retained
        self._dropped_any = False

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def update_task(self, task: dict | BaseTask, state: str, **kwargs: object) -> None:
        """Update task state and notify waiters. Must be called from the event loop.

        Backends delivering results from a background thread must cross the thread boundary first
        via loop.call_soon_threadsafe(self.update_task, task, state).
        """
        uid = task["uid"]

        # Update the task object in-place (Single Source of Truth)
        task["state"] = state

        # Telemetry hook — O(1) None check, zero cost when not enabled
        if self._telemetry_observer is not None:
            self._telemetry_observer(task, state)

        # If terminal, record the outcome, hand it to the repeats and notify waiters
        if state in self._terminal_states:
            if uid in self._running or self._repeats:
                self._task_ended(uid, task)
            if uid in self._task_futures:
                fut = self._task_futures.pop(uid)
                if not fut.done():
                    _settle(fut, uid, task)
        elif self._repeats:
            for repeat in self._repeats.get(uid, ()):
                repeat["state"] = state

    def _task_ended(self, uid: str, task: dict | BaseTask) -> None:
        """Keep an ended task's outcome and copy it into the task's repeats."""
        first = self._running.pop(uid, None)
        repeats = self._repeats.pop(uid, None)
        if first is None and repeats is None:
            return  # submitted straight to a backend, not through the Session
        values = _results(task)
        if repeats:
            outcome = dict(zip(RESULT_FIELDS, values))
            for repeat in repeats:
                if repeat is not task:
                    repeat.update(outcome)
        if first is None or self._retained == 0:
            return
        if values[_EXCEPTION_AT] is not None:
            exc = _without_traceback(values[_EXCEPTION_AT])
            values = values[:_EXCEPTION_AT] + (exc,) + values[_EXCEPTION_AT + 1 :]
        self._ended[uid] = (
            *values,
            *_function_name(first.get("function")),
            first.get("executable"),
        )
        if self._retained is not None and len(self._ended) > self._retained:
            self._ended.popitem(last=False)
            if not self._dropped_any:
                self._dropped_any = True
                logger.info(
                    f"The Session keeps the last {self._retained} ended tasks; "
                    "a task submitted again with an older uid runs again"
                )

    def attach_repeat(self, task: dict | BaseTask) -> asyncio.Future | None:
        """Attach ``task`` to the running or ended task with its uid.

        A repeat of a running task shares its future and gets its results when it ends. A
        repeat of an ended task gets its results now and a future that is already done; a task
        that already carries a final state keeps its own fields. The function or executable of
        a repeat is not checked beyond a warning: the uid decides.

        Returns:
            The repeat's future, or None if no running or kept ended task has its uid.
        """
        uid = task["uid"]
        first = self._running.get(uid)
        if first is not None:
            if first is not task:
                _warn_if_different(task, first.get("function"), first.get("executable"))
                self._repeats.setdefault(uid, []).append(task)
                task["state"] = first.get("state")
            return self.get_wait_future(uid, first)

        kept = self._ended.get(uid)
        if kept is None:
            return None
        *values, module, qualname, executable = kept
        if (
            _function_name(task.get("function")) != (module, qualname)
            or task.get("executable") != executable
        ):
            _warn_repeat(task)
        if task.get("state") not in self._terminal_states:
            task.update(zip(RESULT_FIELDS, values))
            if values[_EXCEPTION_AT] is not None:
                # Its own copy: raising it gives it the caller's traceback, which the kept
                # outcome must not hold.
                task["exception"] = _without_traceback(values[_EXCEPTION_AT])
        return self.get_wait_future(uid, task)

    def register(self, task: dict | BaseTask) -> None:
        """Record ``task`` as the running task of its uid, before it goes to its backend."""
        self._running[task["uid"]] = task

    def release(self, task: dict | BaseTask) -> None:
        """Drop ``task`` from the running tasks: its submission failed, so no backend has it.

        Its future and its repeats stay with its uid, as its future did before a uid named one
        task: the next task submitted with that uid runs, and its outcome settles them.
        """
        uid = task["uid"]
        if self._running.get(uid) is task:
            del self._running[uid]

    def get_wait_future(self, uid: str, task: dict | BaseTask) -> asyncio.Future:
        """Get or create a future to wait for a specific task.

        The future of a task that has not ended is kept until the task ends, and every call gets the
        same one. A task that has already ended gets a new future that is already done, and nothing
        keeps it.
        """
        if self._loop is None:
            try:
                self.bind_loop(asyncio.get_running_loop())
            except RuntimeError:
                pass

        fut = self._task_futures.get(uid)
        if fut is not None:
            return fut

        # Create a future on the correct loop
        fut = self._loop.create_future() if self._loop else asyncio.Future()

        # If already done before we started waiting, resolve immediately
        if task.get("state") in self._terminal_states:
            _settle(fut, uid, task)
        else:
            self._task_futures[uid] = fut
        return fut

    def set_terminal_states(self, states: set[str]) -> None:
        """Update the set of states considered terminal."""
        self._terminal_states = states


def _settle(fut: asyncio.Future, uid: str, task: dict | BaseTask) -> None:
    """Resolve ``fut`` with an ended task: its exception, a TaskExecutionError, or the task."""
    exc = task.get("exception")
    exit_code = task.get("exit_code")
    if isinstance(exc, BaseException):
        fut.set_exception(exc)
    elif exit_code is not None and exit_code != 0:
        fut.set_exception(TaskExecutionError(uid, task.get("stderr") or "", exit_code))
    else:
        fut.set_result(task)


def _without_traceback(exc: object) -> object:
    """A copy of ``exc`` without its traceback, cause or context, so that a kept outcome does not
    hold the failed call's frames.

    ``exc`` itself if it is not an exception or cannot be copied.
    """
    if not isinstance(exc, BaseException):
        return exc
    try:
        clone = copy.copy(exc)
    except Exception:
        return exc
    if type(clone) is not type(exc) or clone.args != exc.args:
        return exc
    clone.__traceback__ = None
    clone.__cause__ = None
    clone.__context__ = None
    return clone


def _function_name(function: object) -> tuple[object, object]:
    """The module and qualified name of a task's function; ``(None, None)`` if it has none.

    A repeat that rebuilds its function (a closure, a lambda, a partial) has another object but the
    same name. A partial is named by the function it wraps, a callable object by its class. Names
    are plain strings, unlike ids, which a later function can reuse. Never raises: it runs when a
    task ends, before the task's future is settled.
    """
    if function is None:
        return None, None
    try:
        while isinstance(function, functools.partial):
            function = function.func
        qualname = getattr(function, "__qualname__", None)
        if not isinstance(qualname, str):
            if isinstance(function, str):
                return None, function
            function = type(function)
            qualname = function.__qualname__
        return getattr(function, "__module__", None), qualname
    except Exception:
        return None, None


def _warn_if_different(task: dict | BaseTask, function: object, executable: object) -> None:
    other = task.get("function")
    if (other is not function and _function_name(other) != _function_name(function)) or task.get(
        "executable"
    ) != executable:
        _warn_repeat(task)


def _warn_repeat(task: dict | BaseTask) -> None:
    logger.warning(
        f"Task {task['uid']} repeats the uid of a task with another function or executable. "
        "It gets that task's outcome and does not run."
    )


class Session:
    """Manages execution session, task submission, and monitoring.

    The Session acts as the central coordinator. It is initialized with a list of execution backends
    and manages the flow of tasks and their state updates.

    A uid names one task in a Session. A task submitted with the uid of a running task, or of an
    ended task the Session still keeps, is a repeat: it gets that task's future and results, and
    nothing runs. To run the same work again, give it a new uid.
    """

    def __init__(
        self,
        backends: list[BaseBackend | DataBackend] | None = None,
        uid: str | None = None,
        work_dir: str | None = None,
        retained_tasks: int | None = DEFAULT_RETAINED_TASKS,
    ):
        """Initialize a new session.

        Args:
            backends: List of backends to use -- task-executing backends
                (ConcurrentExecutionBackend, DragonExecutionBackend, ...) and/or
                DataBackend instances (RedisDataBackend, DragonDataBackend, ...).
                If None, no backends are configured.
            uid: Optional unique identifier for the session.
            work_dir: working directory (default: cwd).
            retained_tasks: How many ended tasks the Session keeps, so that a repeat of
                their uid gets their outcome instead of running again (default 100,000).
                The oldest go first. ``None`` keeps all; ``0`` keeps none, so only repeats
                of running tasks attach. Running tasks are always kept.
        """
        self.uid = uid or f"rhapsody.session.{uuid.uuid4().hex[:8]}"
        self.work_dir = work_dir or os.getcwd()
        self._state_manager = TaskStateManager(retained=retained_tasks)
        self._telemetry: TelemetryManager | None = None
        # Scheduled ResourceLayout emissions (keeps task references alive), and the
        # backends (by id) whose layout went out — re-adding one must not resend it.
        self._layout_tasks: set[asyncio.Task] = set()
        self._layout_backends: set[int] = set()
        self._resource_poll_interval: float = 5.0

        # Register callbacks with all provided backends
        backends_list = backends or []
        self.backends: dict[str, BaseBackend | DataBackend] = {}
        # Task-executing subset of self.backends, used for routing in
        # submit_tasks() -- kept separate so routing stays O(1) per task
        # regardless of how many DataBackend instances are also registered.
        self._exec_backends: dict[str, BaseBackend] = {}
        # The uids of the tasks that submit_tasks calls are handing to their backends, with a
        # future each call settles when its backends have answered.
        self._submitting: dict[str, asyncio.Future] = {}
        for backend in backends_list:
            self.add_backend(backend)

    def add_backend(self, backend: BaseBackend | DataBackend) -> None:
        """Add a backend to the session and register callbacks.

        Args:
            backend: The execution/inference backend, or DataBackend, to add.
        """
        self.backends[backend.name] = backend

        if not hasattr(backend, "submit_tasks"):
            # Infrastructure backend (e.g. DataBackend) -- no tasks, no
            # callbacks, no task-state map, and no Session-assigned
            # _work_dir: it resolves (and may already be using) its own
            # work_dir before ever reaching a Session, so stamping a fresh
            # rhapsody.session.<uid> directory here would just create an
            # empty, unused one. Registered only for inclusion in
            # Session.close()/telemetry.
            logger.debug(f"Registered data backend '{backend.name}' with Session '{self.uid}'")
            # Data backends get an emitter too (no resource adapter, no layout).
            if self._telemetry is not None:
                self._attach_telemetry(backend)
            return

        backend._work_dir = os.path.join(self.work_dir, self.uid)
        os.makedirs(backend._work_dir, exist_ok=True)

        self._exec_backends[backend.name] = backend
        backend.is_attached = True
        backend.attached_to.append(self.uid)

        # Register state manager callback
        backend.register_callback(self._state_manager.update_task)

        logger.debug(f"Setting up backend callback for'{backend.name}' with Session '{self.uid}'")

        # Sync terminal states from backend
        if hasattr(backend, "get_task_states_map"):
            state_mapper = backend.get_task_states_map()
            self._state_manager._terminal_states.update(state_mapper.terminal_states)

        logger.debug(f"Registered backend '{backend.name}' with Session '{self.uid}'")

        # Register a telemetry adapter if telemetry is already enabled
        if self._telemetry is not None:
            self._attach_telemetry(backend)
            self._schedule_resource_layout(backend)

    async def submit_tasks(self, tasks: list[dict | BaseTask]) -> list[asyncio.Future]:
        """Submit tasks to execution backends and return futures.

        Args:
            tasks: List of tasks to submit.

        Returns:
            List of asyncio.Future objects representing task lifecycles.
        """
        # Ensure we have a bound loop for callbacks
        if not self._state_manager._loop:
            try:
                self._state_manager.bind_loop(asyncio.get_running_loop())
            except RuntimeError:
                pass
        if not self._exec_backends:
            raise RuntimeError("No task-executing backend configured in Session")

        # Another call may be handing a task with one of these uids to its backend. Wait for
        # its answer: a repeat then attaches to a task the backend accepted, and a task it
        # rejected has been released, so this call runs its own.
        while self._submitting:
            busy = {self._submitting[t["uid"]] for t in tasks if t["uid"] in self._submitting}
            if not busy:
                break
            await asyncio.wait(busy)

        # Group tasks by their explicit backend target
        tasks_by_backend: dict[str, list] = {}
        futures = []
        added: list[dict | BaseTask] = []
        try:
            for task in tasks:
                fut = self._route(task, tasks_by_backend, added)
                if hasattr(task, "bind_future"):
                    task.bind_future(fut)
                futures.append(fut)
        except BaseException:
            for task in added:
                self._state_manager.release(task)
            raise

        # Submit each group to its respective backend concurrently
        submissions: list[asyncio.Future] = []
        answered = None
        if added:
            answered = asyncio.get_running_loop().create_future()
            for task in added:
                self._submitting[task["uid"]] = answered
        groups = list(tasks_by_backend.values())
        try:
            try:
                for name, backend_tasks in tasks_by_backend.items():
                    backend = self._exec_backends[name]
                    # Emit TaskQueued at the backend boundary (after routing, before execution)
                    if self._telemetry is not None:
                        for task in backend_tasks:
                            self._telemetry._on_task_queued(task)
                    submissions.append(asyncio.ensure_future(backend.submit_tasks(backend_tasks)))
                if submissions:
                    await asyncio.gather(*submissions, return_exceptions=True)
            except BaseException:
                # Cancelled, or failed before every backend was called: this exception goes up
                self._release_unsubmitted(groups, submissions, raising=False)
                raise
            error = self._release_unsubmitted(groups, submissions, raising=True)
        finally:
            if answered is not None:
                for task in added:
                    self._submitting.pop(task["uid"], None)
                answered.set_result(None)
        if error is not None:
            raise error

        logger.info(f"Successfully submitted {len(tasks)} tasks")

        return futures

    def _release_unsubmitted(
        self,
        groups: list[list[dict | BaseTask]],
        submissions: list[asyncio.Future],
        raising: bool,
    ) -> BaseException | None:
        """Release the tasks of each group that its backend did not accept.

        A group is not accepted if its submission raised, was cancelled, or never started or
        finished (submit_tasks failed before it), and such a submission is cancelled. Its tasks
        leave the running tasks, so that their uids can run again. The groups a backend accepted
        stay running.

        Args:
            raising: Whether the caller raises the error this returns. If not, because another
                exception is on its way up, every backend's error is logged instead.

        Returns:
            The error to raise: the first backend's error in group order, else a CancelledError
            if a submission was cancelled, else None.
        """
        errors: list[BaseException] = []
        cancelled = False
        for i, group in enumerate(groups):
            sub = submissions[i] if i < len(submissions) else None
            if sub is None or not sub.done():
                if sub is not None:
                    sub.cancel()
            elif sub.cancelled():
                cancelled = True
            elif sub.exception() is not None:
                errors.append(sub.exception())
            else:
                continue  # its backend has these tasks
            for task in group:
                self._state_manager.release(task)
        error = errors[0] if errors else asyncio.CancelledError() if cancelled else None
        for failure in errors:
            if failure is not error or not raising:
                logger.error(f"A backend failed to take its tasks: {failure!r}", exc_info=failure)
        return error if raising else None

    def _route(
        self,
        task: dict | BaseTask,
        tasks_by_backend: dict[str, list],
        added: list[dict | BaseTask],
    ) -> asyncio.Future:
        """Attach a repeat, or register a new task and add it to its backend's group.

        Returns:
            The task's future.
        """
        fut = self._state_manager.attach_repeat(task)
        if fut is not None:
            return fut

        uid = task["uid"]
        fut = self._state_manager.get_wait_future(uid, task)
        # Registered at once, so a later task with this uid in the same call attaches to it,
        # and a failed call can release it.
        self._state_manager.register(task)
        added.append(task)

        # Stamp task_type for telemetry event classification
        task["task_type"] = type(task).__name__

        # TaskCreated: task is registered; backend not yet assigned.
        if self._telemetry is not None:
            self._telemetry._on_task_created(task)

        # Routing decision
        target_name = task.get("backend")
        if not target_name:
            # If no backend specified, use the first task-executing one as
            # default (DataBackend instances registered in the same
            # Session are never eligible here).
            target_name = next(iter(self._exec_backends))
            task["backend"] = target_name  # Ensure it's recorded

        # Emit TaskSubmitted AFTER routing so task["backend"] is always set.
        if self._telemetry is not None:
            self._telemetry._on_task_submitted(task)

        if target_name not in self._exec_backends:
            available = list(self._exec_backends.keys())
            raise ValueError(
                f"Backend '{target_name}' requested by task {uid} not found in Session. "
                f"Available backends: {available}"
            )

        tasks_by_backend.setdefault(target_name, []).append(task)
        return fut

    async def wait_tasks(
        self,
        tasks: list[dict | BaseTask],
        timeout: float | None = None,
    ) -> list[dict | BaseTask]:
        """Wait for tasks to reach a terminal state.

        Args:
            tasks: List of tasks to wait for.
            timeout: Maximum time to wait in seconds.

        Returns:
            The list of completed task objects.

        Raises:
            asyncio.TimeoutError: If timeout is reached.
        """
        if not tasks:
            return []

        futures = []
        for task in tasks:
            uid = task["uid"]
            futures.append(self._state_manager.get_wait_future(uid, task))

        # Wait for all futures; return_exceptions=True prevents task failures from
        # propagating — callers inspect task.state / task.exception directly.
        try:
            await asyncio.wait_for(
                asyncio.gather(*futures, return_exceptions=True), timeout=timeout
            )
        except asyncio.TimeoutError:
            # Check how many finished
            finished = sum(
                1 for t in tasks if t.get("state") in self._state_manager._terminal_states
            )
            raise asyncio.TimeoutError(
                f"Timeout after {timeout}s: {finished}/{len(tasks)} tasks completed"
            )

        return tasks

    async def start_telemetry(
        self,
        resource_poll_interval: float = 5.0,
        checkpoint_interval: float | None = None,
        checkpoint_path: str | None = None,
        span_processors: list | None = None,
        metric_readers: list | None = None,
        resource: object | None = None,
        drain_on_stop: bool = True,
    ) -> TelemetryManager:
        """Enable and start telemetry collection for this session in one call.

        Creates a :class:`~rhapsody.telemetry.manager.TelemetryManager`, wires it
        into the task state manager, registers backend-specific adapters, and starts
        the async dispatch loop — all in a single ``await``.

        Telemetry stops automatically when :meth:`close` is called. There is no need
        to call ``stop()`` on the returned manager separately.

        Must be called **before** ``await session.submit_tasks()``.

        Args:
            resource_poll_interval: Seconds between resource metric polls (default: 5.0).
            checkpoint_interval:    Seconds between metric and span snapshots in the file.
                                    None = snapshots only at stop. Events reach the
                                    file about once a second either way.
            checkpoint_path:        Directory for the JSONL checkpoint file.
                                    None = no file output.
            span_processors:        Optional list of
                                    ``opentelemetry.sdk.trace.SpanProcessor`` instances
                                    (e.g. ``BatchSpanProcessor(OTLPSpanExporter())``)
                                    added to RHAPSODY's TracerProvider alongside the
                                    internal SpanBuffer. Callers own exporter construction
                                    and configuration.
            metric_readers:         Optional list of
                                    ``opentelemetry.sdk.metrics.export.MetricReader``
                                    instances (e.g.
                                    ``PeriodicExportingMetricReader(OTLPMetricExporter())``)
                                    added to RHAPSODY's MeterProvider alongside the
                                    internal InMemoryMetricReader.
            resource:               Optional ``opentelemetry.sdk.resources.Resource``.
                                    When None (default), ``Resource.create()`` is called
                                    automatically and reads ``OTEL_SERVICE_NAME`` /
                                    ``OTEL_RESOURCE_ATTRIBUTES`` from the environment.
            drain_on_stop:          When True (default), :meth:`close` processes every
                                    queued telemetry event before shutting telemetry down,
                                    however long that takes. When False, events still
                                    queued at close are discarded with a warning, so
                                    shutdown is fast (e.g. close to a job walltime).

        Returns:
            The active :class:`~rhapsody.telemetry.manager.TelemetryManager`.
            Use it for optional advanced operations: ``subscribe()``, ``summary()``,
            ``task_spans()``, ``read_metrics()``, ``read_traces()``.
            Or retrieve it later via :meth:`get_telemetry`.
        """
        from rhapsody.telemetry.manager import TelemetryManager  # deferred import

        self._resource_poll_interval = resource_poll_interval
        self._telemetry = TelemetryManager(
            session_id=self.uid,
            checkpoint_interval=checkpoint_interval,
            checkpoint_path=checkpoint_path,
            span_processors=span_processors,
            metric_readers=metric_readers,
            resource=resource,
            drain_on_stop=drain_on_stop,
        )
        self._state_manager._telemetry_observer = self._telemetry._on_task_state_change

        for backend in self.backends.values():
            self._attach_telemetry(backend)

        await self._telemetry.start()

        # Scheduled, not awaited: callers subscribe right after this returns and
        # must still see SessionStarted and the layouts (nothing yields before).
        for backend in self._exec_backends.values():
            self._schedule_resource_layout(backend)

        return self._telemetry

    def _attach_telemetry(self, backend: BaseBackend | DataBackend) -> None:
        """Hand the backend its emitter and attach its resource telemetry adapter, if any."""
        self._telemetry.attach_backend(
            backend,
            session_id=self.uid,
            backend_name=backend.name,
            interval=self._resource_poll_interval,
        )

    def _schedule_resource_layout(self, backend: BaseBackend) -> None:
        """Emit the backend's layout from a task on the running loop.

        The (possibly blocking) topology probe must not hold up :meth:`start_telemetry` or the
        synchronous :meth:`add_backend`.
        """
        if id(backend) in self._layout_backends:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            logger.warning(
                "no running event loop: no ResourceLayout for late backend %s", backend.name
            )
            return
        self._layout_backends.add(id(backend))
        task = loop.create_task(self._emit_resource_layout(backend))
        self._layout_tasks.add(task)
        task.add_done_callback(self._layout_tasks.discard)

    async def _emit_resource_layout(self, backend: BaseBackend) -> None:
        """Emit the backend's ResourceLayout so viewers can size their grid.

        ``topology()`` may block (Dragon runtime calls, NVML), so it runs in a thread. A failed
        probe is logged and the event goes out with no nodes — viewers fall back to a default.
        """
        from rhapsody.telemetry.events import ResourceLayout
        from rhapsody.telemetry.events import make_event

        try:
            nodes = await asyncio.to_thread(backend.topology)
        except Exception:
            logger.warning("backend.topology() failed for %s", backend.name, exc_info=True)
            nodes = []
        if self._telemetry is None:
            return  # telemetry stopped while the probe ran
        self._telemetry.emit(
            make_event(
                ResourceLayout,
                session_id=self.uid,
                backend=backend.name,
                attributes={"nodes": nodes},
            )
        )

    def get_telemetry(self) -> TelemetryManager:
        """Return the active TelemetryManager.

        Raises:
            RuntimeError: If telemetry has not been started via :meth:`start_telemetry`.
        """
        if self._telemetry is None:
            raise RuntimeError(
                "Telemetry not started. Call `await session.start_telemetry()` first."
            )
        return self._telemetry

    async def close(self) -> None:
        """Shutdown telemetry (if enabled) then all backends."""
        for task in list(self._layout_tasks):
            task.cancel()
        if self._telemetry is not None:
            await self._telemetry.stop()
            self._telemetry = None
        for backend in self.backends.values():
            await backend.shutdown()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()
