"""Delivers the completions of one Dragon Batch handle to an asyncio event loop."""

import asyncio
import logging
import threading
import time
from collections import deque
from typing import Any
from typing import Callable
from typing import Optional

try:
    from dragon.workflows.batch import TaskCancelledError
except ImportError:  # pragma: no cover - environment without Dragon
    TaskCancelledError = None


class BatchMonitor:
    """Delivers the completions of one Batch handle to an asyncio event loop.

    One instance per Batch handle: Batch.poll() returns only the completions of the handle
    that submitted the tasks, so a cloned handle needs its own monitor.

    ``register``, ``discard``, ``start`` and ``stop`` run on the event-loop thread. The monitor
    thread only polls the handle, resolves the tasks and pops its own dicts; ``deliver`` and
    ``deliver_cancelled`` always run on the event loop, through ``call_soon_threadsafe``, and never
    after :meth:`stop` has returned. Every shared access is a single dict, set or deque operation,
    so no lock is needed.

    A result is handed over as ``get()`` returned it, never interpreted; an exception ``get()``
    raises, ``StopIteration`` included, is delivered with ``raised=True``, except Dragon's
    ``TaskCancelledError``, which goes to ``deliver_cancelled``. :meth:`register` and
    :meth:`discard` cost O(1).

    Args:
        batch: The Batch handle whose ``poll()`` it drains; nothing else is called on it.
        logger: The owner's logger; log records keep its name.
        thread_name: Name of the monitor thread.
        pending_timeout: Max seconds a polled tuid may stay unregistered before it is dropped,
            and a discarded tuid is remembered.
        report_cancel_errors: False (the default) hands ``deliver_cancelled`` the uids; True
            hands it ``(uid, exception)`` pairs, the exception being the ``TaskCancelledError``
            that ``get()`` raised.
        unregistered_level: The log level of the line for a polled tuid dropped unregistered:
            WARNING by default; DEBUG for an owner that expects such completions, as the Dragon
            batch agent backend does for the start tasks Dragon's ``start_agents`` never returns.
    """

    def __init__(
        self,
        batch: Any,
        logger: logging.Logger,
        *,
        thread_name: str = "dragon_monitor_loop",
        pending_timeout: float = 30.0,
        report_cancel_errors: bool = False,
        unregistered_level: int = logging.WARNING,
    ) -> None:
        self._batch = batch
        self._logger = logger
        self._thread_name = thread_name
        self._pending_timeout = pending_timeout
        self._report_cancel_errors = report_cancel_errors
        # The level of "never registered" for a completion no task of this monitor's owner made.
        self._unregistered_level = unregistered_level

        # Dragon tuid -> (batch_task, uid, read_logs) for tasks dispatched and not yet completed.
        self._monitored_batches: dict = {}
        # Tuids polled before registration landed; retried each sweep. tuid -> first-seen time.
        self._pending_tuids: dict[str, float] = {}
        # Dragon tuids confirmed cancelled, so _monitor_loop discards them instead of retrying.
        self._cancelled_tuids: set = set()
        # (time discarded, tuid), oldest first: a discarded tuid that is never polled is forgotten
        # after pending_timeout, so the set stays bounded.
        self._cancelled_at: deque = deque()
        # uid -> Dragon tuid, so discard() can find a task by the owner's uid.
        self._tuid_of: dict[str, Any] = {}
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._deliver: Optional[Callable[[list], None]] = None
        self._deliver_cancelled: Optional[Callable[[list], None]] = None

        # Drain, then exit: the loop runs on while tasks are tracked.
        self._shutdown_event = threading.Event()
        # Set by stop() once the grace period is over: the thread then exits even if tasks are
        # still tracked (stop() returns those).
        self._monitor_stop = threading.Event()
        self._stopped = False
        # Set when stop() returns; a delivery the thread hands over later is dropped.
        self._delivery_closed = False

    def register(self, batch_task: Any, uid: str, read_logs: bool) -> None:
        """Start tracking a dispatched task.

        Args:
            batch_task: The Batch task; its ``uid`` is the tuid ``poll()`` returns.
            uid: The owner's task uid, as handed to ``deliver``.
            read_logs: True to read stdout/stderr from Dragon's task logs on completion; False
                to report ``batch_task.stdout_path`` and ``stderr_path`` instead.
        """
        # The map first: the tracked-dict write is what the monitor thread sees.
        self._tuid_of[uid] = batch_task.uid
        self._monitored_batches[batch_task.uid] = (batch_task, uid, read_logs)

    def discard(self, uid: str) -> None:
        """Stop tracking a task; a later poll() of it is dropped without a warning.

        Safe at any time. A completion the monitor has already taken may still be delivered, so
        the owner must ignore a uid it no longer tracks. The discarded tuid is remembered until it
        is polled or for ``pending_timeout`` seconds, whichever comes first.

        Args:
            uid: The owner's task uid. Unknown, or already taken by the monitor: no-op.
        """
        tuid = self._tuid_of.pop(uid, None)
        if tuid is None:
            return
        if self._monitored_batches.pop(tuid, None) is None:
            return  # the monitor thread took it first
        self._cancelled_tuids.add(tuid)
        self._cancelled_at.append((time.monotonic(), tuid))

    def start(
        self,
        loop: asyncio.AbstractEventLoop,
        deliver: Callable[[list], None],
        deliver_cancelled: Callable[[list], None],
    ) -> None:
        """Start the monitor thread, unless it is already running.

        Args:
            loop: The event loop the deliveries run on.
            deliver: Called with the sweep's ``(uid, result, traceback, raised, stdout,
                stderr)`` tuples, once per sweep.
            deliver_cancelled: Called with the uids (or ``(uid, exception)`` pairs, see
                ``report_cancel_errors``) whose ``get()`` raised ``TaskCancelledError``, once per
                sweep.

        Raises:
            RuntimeError: If :meth:`stop` has run.
        """
        if self._thread is not None and self._thread.is_alive():
            return
        if self._stopped:
            raise RuntimeError("BatchMonitor is stopped")
        self._loop = loop
        self._deliver = deliver
        self._deliver_cancelled = deliver_cancelled
        self._shutdown_event.clear()
        self._thread = threading.Thread(
            target=self._monitor_loop, name=self._thread_name, daemon=True
        )
        self._thread.start()

    async def stop(
        self,
        deadline: float,
        *,
        busy: Optional[Callable[[], bool]] = None,
        join_timeout: float = 5.0,
    ) -> list[str]:
        """Let tracked tasks finish until ``deadline``, then stop the thread.

        No delivery runs after it returns, even one a thread that failed to stop hands over
        later. It reports nothing as cancelled itself: it returns the unfinished uids.

        Args:
            deadline: ``time.monotonic()`` value at which the grace wait ends.
            busy: The grace wait goes on while this returns True; default: while tasks are
                tracked.
            join_timeout: Seconds to wait for the thread to exit once told to stop.

        Returns:
            The uids still registered and not completed, in registration order. A second call
            returns ``[]``.
        """
        self._stopped = True
        # The monitor loop keeps running while tasks are tracked; deliveries reach the loop.
        self._shutdown_event.set()
        thread = self._thread
        if busy is None:

            def busy() -> bool:
                return bool(self._monitored_batches)

        while busy() and thread is not None and thread.is_alive() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)

        self._monitor_stop.set()
        if thread is not None and thread.is_alive():
            await asyncio.to_thread(thread.join, join_timeout)
            if thread.is_alive():
                self._logger.warning(f"Batch monitor thread did not stop within {join_timeout} s")
        # Run any delivery the monitor handed to this loop before it stopped.
        await asyncio.sleep(0)
        self._delivery_closed = True

        unfinished = [uid for _, uid, _ in self._monitored_batches.values()]
        self._monitored_batches.clear()
        self._pending_tuids.clear()
        self._cancelled_tuids.clear()
        self._cancelled_at.clear()
        self._tuid_of.clear()
        return unfinished

    def _run_deliver(self, completed: list) -> None:
        """Hand a sweep's completions to ``deliver``, on the loop, unless stop() has returned."""
        if self._delivery_closed:
            self._logger.debug(f"Dropped {len(completed)} completion(s) after the monitor stopped")
            return
        self._deliver(completed)

    def _run_deliver_cancelled(self, cancelled: list) -> None:
        """Hand a sweep's cancellations to ``deliver_cancelled``, unless stop() has returned."""
        if self._delivery_closed:
            self._logger.debug(
                f"Dropped {len(cancelled)} cancellation(s) after the monitor stopped"
            )
            return
        self._deliver_cancelled(cancelled)

    def _forget_expired_discards(self) -> None:
        """Forget discarded tuids older than ``pending_timeout``; O(expired)."""
        horizon = time.monotonic() - self._pending_timeout
        while self._cancelled_at and self._cancelled_at[0][0] < horizon:
            _, tuid = self._cancelled_at.popleft()
            self._cancelled_tuids.discard(tuid)

    def _monitor_loop(self) -> None:
        """Single thread to monitor all active tasks via event-driven Batch.poll().

        Blocks on poll() at the OS queue level — zero CPU when idle. Drains all simultaneously
        available completions before waking the asyncio event loop, preserving O(sweeps) cross-
        thread wakeups instead of O(tasks).
        """
        self._logger.debug("Starting Dragon batch monitor loop (event-driven)")

        # Runs until shutdown, and after it while tracked tasks may still finish; stop() sets
        # _monitor_stop when its grace period ends, so the loop cannot outlive its owner.
        while not self._monitor_stop.is_set() and (
            not self._shutdown_event.is_set() or self._monitored_batches or self._pending_tuids
        ):
            try:
                if self._cancelled_at:
                    self._forget_expired_discards()
                tuid = self._batch.poll(timeout=0.05)

                tuids = []
                if tuid is not None:
                    tuids.append(tuid)
                    # Drain all already-queued completions in one pass
                    while True:
                        nxt = self._batch.poll(timeout=0)
                        if nxt is None:
                            break
                        tuids.append(nxt)

                # Retry tuids not yet registered when last seen.
                if self._pending_tuids:
                    tuids = list(self._pending_tuids.keys()) + tuids

                if not tuids:
                    continue

                completed = []
                cancelled = []
                # Deliver what this sweep resolved even if a later tuid raises below.
                try:
                    for t in tuids:
                        entry = self._monitored_batches.pop(t, None)
                        if entry is None:
                            if t in self._cancelled_tuids:
                                self._cancelled_tuids.discard(t)
                                self._pending_tuids.pop(t, None)
                                continue
                            # Not registered yet; keep retrying instead of assuming cancellation.
                            first_seen = self._pending_tuids.setdefault(t, time.monotonic())
                            if time.monotonic() - first_seen > self._pending_timeout:
                                self._logger.log(
                                    self._unregistered_level,
                                    f"Dragon tuid {t} never registered; dropping",
                                )
                                self._pending_tuids.pop(t, None)
                            continue
                        self._pending_tuids.pop(t, None)
                        batch_task, uid, read_logs = entry
                        self._tuid_of.pop(uid, None)

                        try:
                            # Block until the result is fully committed to the DDict.
                            # poll() and the DDict write are not atomic; block=True here
                            # ensures get_stdout(block=False) is safe afterward.
                            result = batch_task.get(block=True)
                            raised, tb = False, None
                        except TaskCancelledError as exc:
                            # Dragon-side timeout / upstream cancel (not a user cancel_task call)
                            cancelled.append((uid, exc) if self._report_cancel_errors else uid)
                            continue
                        except Exception as exc:
                            result, raised, tb = exc, True, batch_task.traceback

                        # Exit codes of process/job tasks pass through unchanged;
                        # _deliver_batch maps them to exit_code and DONE/FAILED.
                        if not read_logs:
                            stdout = batch_task.stdout_path or ""
                            stderr = batch_task.stderr_path or ""
                        else:
                            try:
                                stdout = batch_task.get_stdout(block=False) or ""
                                stderr = batch_task.get_stderr(block=False) or ""
                            except OSError:
                                stdout, stderr = "", ""
                        completed.append((uid, result, tb, raised, stdout, stderr))
                finally:
                    if completed:
                        self._loop.call_soon_threadsafe(self._run_deliver, completed)
                    if cancelled:
                        self._loop.call_soon_threadsafe(self._run_deliver_cancelled, cancelled)

            except Exception as e:
                self._logger.exception(f"Critical error in monitor loop: {e}")

        self._logger.debug("Dragon batch monitor loop stopped")
