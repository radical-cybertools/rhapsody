"""Concurrent distributed execution backend for parallel and distributed computing.

This module provides a backend that executes tasks on local or single node HPC resources.
"""

import asyncio
import logging
import os
import shutil
import signal
import uuid
from concurrent.futures import Executor
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from typing import Callable

from ..base import BaseBackend
from ..constants import BackendMainStates
from ..constants import StateMapper
from . import _measure
from . import _peak

# Run by path, as DragonExecutionBackend does: a launch does not import rhapsody.
PEAK_LAUNCHER = os.path.abspath(_peak.__file__)

try:
    import cloudpickle

    from ._function_pickles import FunctionPickles
except ImportError:
    cloudpickle = None
    FunctionPickles = None


def _get_logger() -> logging.Logger:
    """Get logger for concurrent backend module.

    This function provides lazy logger evaluation, ensuring the logger is created after the user has
    configured logging, not at module import time.
    """
    return logging.getLogger(__name__)


class ConcurrentExecutionBackend(BaseBackend):
    """Simple async-only concurrent execution backend.

    Args:
        executor: A ``ThreadPoolExecutor`` (the default) or ``ProcessPoolExecutor`` for
            function tasks.
        name: The backend's name.
        observe_peaks: Report what each task used as ``task["observed"]`` before its DONE or
            FAILED callback, for AsyncFlow's ``ResourcePolicy`` and telemetry. Off by default.

            - Executable tasks run under the peak launcher
              (:mod:`rhapsody.backends.execution._peak`): ``host_mem`` (peak RSS, GiB, from
              ``wait4``), ``gpu_mem`` (with ``pynvml``), ``cpu_seconds``, and the command's
              ``started``/``ended`` wall-clock times and ``host``. A command that is not found
              exits 127 instead of raising.
            - Function tasks report the call's ``started``/``ended`` times in the worker,
              ``host`` and ``cpu_seconds`` (the worker process's, or in a thread the calling
              thread's only, marked ``"approximate": True``);
              in a ``ProcessPoolExecutor`` on Linux also ``host_mem``, the worker's RSS growth
              during the call, marked ``"approximate": True``. Threads share one process, so
              they report no memory. A function that raises reports what was measured until
              then.

    Attributes:
        term_grace: Seconds a cancelled command has to exit after SIGTERM, before SIGKILL.
        kill_wait: Seconds to wait for a command to finish after SIGKILL.
    """

    term_grace: float = 5.0
    kill_wait: float = 1.0

    def __init__(
        self,
        executor: Executor = None,
        name: str = "concurrent",
        *,
        observe_peaks: bool = False,
    ):
        super().__init__(name=name)

        self.logger = _get_logger()

        if not executor:
            executor = ThreadPoolExecutor()
            self.logger.info("No executor was provided. Falling back to default ThreadPoolExecutor")

        if not isinstance(executor, Executor):
            err = "Executor must be ThreadPoolExecutor or ProcessPoolExecutor"
            raise TypeError(err)

        if isinstance(executor, ProcessPoolExecutor) and cloudpickle is None:
            raise ImportError(
                "ProcessPoolExecutor requires 'cloudpickle'. "
                "Install it with: pip install cloudpickle"
            )

        self.executor = executor
        self._observe_peaks = observe_peaks
        # Launcher output goes to <work_dir>/rhapsody-peaks.<tag>/<uid>/; shutdown removes the
        # roots with what cancelled tasks left there.
        self._peak_tag = uuid.uuid4().hex[:8]
        self._peak_roots: set[str] = set()
        # A process pool's tasks' functions, each pickled once while it stays the same.
        self._functions = FunctionPickles() if isinstance(executor, ProcessPoolExecutor) else None
        self.tasks: dict[str, asyncio.Task] = {}
        self._callback_func: Callable = lambda t, s: None
        self._initialized = False
        self._backend_state = BackendMainStates.INITIALIZED

    def __await__(self):
        """Make backend awaitable."""
        return self._async_init().__await__()

    async def _async_init(self):
        """Unified async initialization with backend and task state registration.

        Pattern:
        1. Register backend states first
        2. Register task states
        3. Set backend state to INITIALIZED
        4. Initialize backend components (if needed)
        """
        if not self._initialized:
            try:
                # Step 1: Register backend states
                self.logger.debug("Registering backend states...")
                StateMapper.register_backend_states_with_defaults(backend=self)

                # Step 2: Register task states
                self.logger.debug("Registering task states...")
                StateMapper.register_backend_tasks_states_with_defaults(backend=self)

                # Step 3: Set backend state to INITIALIZED
                self._backend_state = BackendMainStates.INITIALIZED
                self.logger.debug(f"Backend state set to: {self._backend_state.value}")

                # Step 4: Initialize backend components (already done in __init__)
                self._initialized = True

                executor_name = type(self.executor).__name__
                self.logger.info(f"{executor_name} execution backend started successfully")

            except Exception as e:
                self.logger.exception(f"Concurrent backend initialization failed: {e}")
                self._initialized = False
                raise
        return self

    def get_task_states_map(self):
        return StateMapper(backend=self)

    def topology(self):
        """Single node: local GPU count, cores capped at the executor's worker count."""
        import socket

        cores, gpus = self._probe_local_resources()
        max_workers = getattr(self.executor, "_max_workers", None)
        if max_workers:
            cores = min(cores, max_workers) if cores else max_workers
        return [{"id": socket.gethostname(), "cores": cores, "gpus": gpus}]

    async def _execute_task(self, task: dict) -> tuple[dict, str]:
        """Execute a single task."""
        try:
            if "function" in task and task["function"]:
                return await self._execute_function(task)
            else:
                return await self._execute_command(task)
        except Exception as e:
            # A measured function that raised: its error, and what it used until then
            error, observed = _measure.split_error(e)
            task.update(
                {
                    "stderr": str(error),
                    "stdout": "",
                    "exit_code": 1,
                    "exception": error,
                    "return_value": None,
                }
            )
            if self._observe_peaks and isinstance(observed, dict):
                task["observed"] = observed
            return task, "FAILED"

    @staticmethod
    def _run_in_process(func, args, kwargs):
        """Execute function (sync or async) in isolated executor process."""
        func = cloudpickle.loads(func)
        if asyncio.iscoroutinefunction(func):
            return asyncio.run(func(*args, **kwargs))
        return func(*args, **kwargs)

    @staticmethod
    def _run_in_thread(func, args, kwargs):
        """Execute function (sync or async) in isolated executor thread."""
        if asyncio.iscoroutinefunction(func):
            return asyncio.run(func(*args, **kwargs))
        return func(*args, **kwargs)

    async def _execute_function(self, task: dict) -> tuple[dict, str]:
        """Execute async function task in Process/Thread PoolExecutor."""
        func = task["function"]
        args = task.get("args", [])
        kwargs = task.get("kwargs", {})

        # Serialize the function: the kept pickle while it stays the same
        if isinstance(self.executor, ProcessPoolExecutor):
            func = self._functions.dumps(func)
            exec_wrapper = self._run_in_process
        else:
            exec_wrapper = self._run_in_thread

        loop = asyncio.get_running_loop()

        if self._observe_peaks:
            # Times always; memory only where the worker runs one call at a time
            measured = await loop.run_in_executor(
                self.executor,
                _peak.measured_call,
                exec_wrapper,
                (func, args, kwargs),
                {},
                isinstance(self.executor, ProcessPoolExecutor),
            )
            result = measured.value
            task["observed"] = measured.observed
        else:
            # Submit to the executor
            result = await loop.run_in_executor(
                self.executor,
                exec_wrapper,
                func,
                args,
                kwargs,
            )

        task.update({"return_value": result, "stdout": str(result), "exit_code": 0})
        return task, "DONE"

    async def _execute_command(self, task: dict) -> tuple[dict, str]:
        """Execute command task."""
        executable = task["executable"]
        arguments = task.get("arguments", [])
        backend_kwargs = task.get("task_backend_specific_kwargs", {})
        execute_in_shell = backend_kwargs.get("shell", False)
        cwd = backend_kwargs.get("cwd")
        env = backend_kwargs.get("env")  # None inherits the parent process environment

        redirect = task.get("capture_stdio")
        peak_dir = None
        if self._observe_peaks:
            peak_root = os.path.abspath(
                os.path.join(self._work_dir, f"rhapsody-peaks.{self._peak_tag}")
            )
            self._peak_roots.add(peak_root)
            peak_dir = _peak.make_peak_dir(peak_root, task["uid"])
        stdout_f = stderr_f = process = None
        stdout_val = stderr_val = None
        exit_code = 1

        if redirect:
            uid = task["uid"]
            stdout_path = os.path.join(self._work_dir, f"{uid}.stdout")
            stderr_path = os.path.join(self._work_dir, f"{uid}.stderr")
        else:
            stdout_path = stderr_path = None

        try:
            if redirect:
                stdout_f = open(stdout_path, "wb")
                stderr_f = open(stderr_path, "wb")
                stdout_arg = stdout_f
                stderr_arg = stderr_f
            else:
                stdout_arg = asyncio.subprocess.PIPE
                stderr_arg = asyncio.subprocess.PIPE

            # Each command starts a session of its own, so that _stop_process can reach the
            # processes it starts
            if peak_dir is not None:
                # The launcher runs the command (or the shell) and records its peaks. The
                # command stays in the launcher's group, which _stop_process signals as a whole:
                # the launcher outlives the SIGTERM, and SIGKILL ends them all
                command = (
                    ["/bin/sh", "-c", " ".join([executable] + arguments)]
                    if execute_in_shell
                    else [executable, *arguments]
                )
                start = asyncio.create_subprocess_exec(
                    *_peak.launcher_argv(peak_dir, shared_group=True),
                    *command,
                    stdout=stdout_arg,
                    stderr=stderr_arg,
                    cwd=cwd,
                    env=env,
                    start_new_session=True,
                )
            elif execute_in_shell:
                # Shell mode: join executable and arguments into single command string
                cmd = " ".join([executable] + arguments)
                start = asyncio.create_subprocess_shell(
                    cmd,
                    stdout=stdout_arg,
                    stderr=stderr_arg,
                    cwd=cwd,
                    env=env,
                    start_new_session=True,
                )
            else:
                # Exec mode: pass executable and arguments separately (no shell)
                start = asyncio.create_subprocess_exec(
                    executable,
                    *arguments,
                    stdout=stdout_arg,
                    stderr=stderr_arg,
                    cwd=cwd,
                    env=env,
                    start_new_session=True,
                )

            # Shielded because asyncio answers a cancel during the start by killing the shell
            # alone, which leaves the children it has already started
            starting = asyncio.ensure_future(start)
            try:
                process = await asyncio.shield(starting)

                if redirect:
                    await process.wait()
                    stdout_val = stdout_path
                    stderr_val = stderr_path
                else:
                    raw_out, raw_err = await process.communicate()
                    stdout_val = raw_out.decode()
                    stderr_val = raw_err.decode()
            except asyncio.CancelledError:
                await self._stop_process(starting)
                raise

            exit_code = process.returncode
        finally:
            if stdout_f is not None:
                stdout_f.close()
            if stderr_f is not None:
                stderr_f.close()

        task.update(
            {
                "stdout": stdout_val,
                "stderr": stderr_val,
                "exit_code": exit_code,
            }
        )
        if peak_dir is not None:
            observed = _peak.read_peaks(peak_dir, 1)
            if observed is not None:
                task["observed"] = observed

        state = "DONE" if task["exit_code"] == 0 else "FAILED"
        return task, state

    @staticmethod
    def _signal_group(pgid: int, sig: int) -> bool:
        """Signal a process group.

        Returns:
            bool: False if no process is left in the group.
        """
        try:
            os.killpg(pgid, sig)
        except (ProcessLookupError, PermissionError):
            # macOS answers PermissionError for a group of zombies
            return False
        return True

    async def _stop_process(self, starting: asyncio.Future) -> None:
        """Stop a cancelled command and the processes it started.

        Killing the command alone is not enough: the children of a shell run on, and keep its
        output pipes open. SIGTERM goes to the whole group first, which lets it clean up and lets
        a launcher such as mpirun or srun stop its remote ranks. SIGKILL ends what is left after
        `term_grace` seconds, or at a second cancel.

        Args:
            starting: The future of the subprocess, which may not have started yet.
        """
        try:
            process = await starting
        except Exception:
            return  # It never started

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.term_grace
        try:
            self._signal_group(process.pid, signal.SIGTERM)
            while self._signal_group(process.pid, 0) and loop.time() < deadline:
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            pass  # A second cancel ends the grace period
        self._signal_group(process.pid, signal.SIGKILL)

        # Reading the pipes to their end lets asyncio reap the process and close them
        try:
            await asyncio.wait_for(process.communicate(), self.kill_wait)
        except TimeoutError:
            self.logger.warning(
                f"Process {process.pid} was killed but did not finish: it is stuck, or a "
                "process that left its group holds its output"
            )
            return

        # The processes it started are not ours to reap (under the peak launcher, the command
        # itself): CANCELED waits until they are gone, for at most kill_wait
        deadline = loop.time() + self.kill_wait
        while self._signal_group(process.pid, 0) and loop.time() < deadline:
            await asyncio.sleep(0.01)

    async def _handle_task(self, task: dict) -> None:
        """Handle task execution with callback."""
        try:
            self._callback_func(task, "RUNNING")
            result_task, state = await self._execute_task(task)
            # Set state on the task object itself before callback
            self._callback_func(result_task, state)
        except Exception as e:
            self.logger.exception(f"Error handling task {task.get('uid')}: {e}")
            raise
        finally:
            self._release(task, asyncio.current_task())

    def _release(self, task: dict, handler: asyncio.Task) -> None:
        """Forget a task that has ended, and take its handler out of the task.

        The caller keeps the task, and with it its results. The backend keeps neither the task
        nor its handler: one that did would keep every task it ever ran. A task submitted again
        while it ran, or another task with its uid, has taken its place and stays.
        """
        if task.get("future") is not handler:
            return
        del task["future"]
        if self.tasks.get(task["uid"]) is task:
            del self.tasks[task["uid"]]

    async def submit_tasks(self, tasks: list[dict[str, Any]]) -> list[asyncio.Task]:
        """Submit tasks for execution.

        The backend keeps a task in ``tasks``, and its handler in the task's ``"future"``, until
        the task ends.
        """
        # Set backend state to RUNNING when tasks are submitted
        if self._backend_state != BackendMainStates.RUNNING:
            self._backend_state = BackendMainStates.RUNNING
            self.logger.debug(f"Backend state set to: {self._backend_state.value}")

        submitted_tasks = []

        for task in tasks:
            future = asyncio.create_task(self._handle_task(task))
            submitted_tasks.append(future)
            if future.done():
                continue  # an eager task factory ran it to its end: there is nothing to keep

            self.tasks[task["uid"]] = task
            task["future"] = future

        return submitted_tasks

    async def cancel_task(self, uid: str) -> bool:
        """Cancel a task by its UID.

        Args:
            uid (str): The UID of the task to cancel.

        Returns:
            bool: True if the task was found and cancellation was attempted,
                  False otherwise.
        """
        if uid in self.tasks:
            task = self.tasks[uid]
            future = task["future"]
            if future and future.cancelling():
                # The call that cancelled it reports it
                return not future.done()
            if future and future.cancel():
                # A cancelled command stops before the task ends, so CANCELED means that it
                # has stopped
                await asyncio.wait([future])
                # Set state on the task object itself before callback
                self._callback_func(task, "CANCELED")
                # A task cancelled before its handler started never ran the handler's release
                self._release(task, future)
                return True
        return False

    async def cancel_all_tasks(self) -> int:
        """Cancel all running tasks, and wait for their commands to stop."""
        cancelled_count = 0
        cancelling = []
        for task in self.tasks.values():
            future = task["future"]
            if future.cancel():
                cancelling.append((task, future))
            cancelled_count += 1
        self.tasks.clear()
        if cancelling:
            await asyncio.wait([future for _, future in cancelling])
            for task, future in cancelling:
                self._release(task, future)
        return cancelled_count

    async def shutdown(self) -> None:
        """Shutdown the executor."""
        # Set backend state to SHUTDOWN
        self._backend_state = BackendMainStates.SHUTDOWN
        self.logger.debug(f"Backend state set to: {self._backend_state.value}")

        await self.cancel_all_tasks()
        self.executor.shutdown(wait=True)
        for peak_root in self._peak_roots:
            shutil.rmtree(peak_root, ignore_errors=True)
        self._peak_roots.clear()
        if self._functions is not None:
            self._functions.clear()
        self.logger.info("Concurrent execution backend shutdown complete")

    def build_task(self, uid, task_desc, task_specific_kwargs):
        pass

    def link_explicit_data_deps(self, src_task=None, dst_task=None, file_name=None, file_path=None):
        pass

    def link_implicit_data_deps(self, src_task, dst_task):
        pass

    async def state(self) -> str:
        """Get backend state.

        Returns:
            str: Current backend state (INITIALIZED, RUNNING, SHUTDOWN)
        """
        return self._backend_state.value

    def task_state_cb(self):
        pass

    async def __aenter__(self):
        """Async context manager entry."""
        if not self._initialized:
            await self._async_init()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.shutdown()

    @classmethod
    async def create(
        cls, executor: Executor, *, observe_peaks: bool = False
    ) -> "ConcurrentExecutionBackend":
        """Alternative factory method for creating initialized backend.

        Args:
            executor: A concurrent.Executor instance (ThreadPoolExecutor
                      or ProcessPoolExecutor).
            observe_peaks: Report each task's usage as ``task["observed"]`` (see the class).

        Returns:
            Fully initialized ConcurrentExecutionBackend instance.
        """
        backend = cls(executor, observe_peaks=observe_peaks)
        return await backend
