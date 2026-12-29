"""Base classes and interfaces for Rhapsody execution backends.

This module defines the abstract base class and core interfaces that all execution backends must
implement.
"""

from __future__ import annotations

import logging
import os
from abc import ABC
from abc import abstractmethod
from typing import TYPE_CHECKING
from typing import Any
from typing import Callable

from rhapsody.telemetry.emitter import NoopEmitter

if TYPE_CHECKING:
    from rhapsody.telemetry.emitter import Emitter

logger = logging.getLogger(__name__)


class BaseBackend(ABC):
    """Abstract base class for backends that manage task execution and state.

    This class defines the interface for backends that handle task submission, state management, and
    lifecycle in a distributed or parallel execution environment.

    Attributes:
        _work_dir: Output directory for capture_stdio files. Defaults to cwd;
            overwritten by Session.add_backend / WorkflowEngine._attach_backend.
        is_attached: True once this backend has been registered with a session
            or workflow engine.
        attached_to: Ordered list of session/engine UIDs this backend has been
            attached to (most recent last).
        supports_implicit_data_linking: Class attribute. True if the backend
            implements `link_implicit_data_deps`. Workflow engines such as
            AsyncFlow only call that hook on backends that declare it.
        supports_explicit_data_linking: Class attribute. True if the backend
            implements `link_explicit_data_deps` and returns a data-dependency
            descriptor from it. Workflow engines such as AsyncFlow only call
            that hook on backends that declare it.
    """

    # Data-linking capabilities. Backends that share a filesystem (or move no
    # files) leave these False: there is nothing to link, and callers skip the
    # hooks entirely. The two are independent: a backend may support one kind
    # of linking without the other.
    supports_implicit_data_linking: bool = False
    supports_explicit_data_linking: bool = False

    # Telemetry handle. The TelemetryManager hands the backend a real emitter through
    # ``register_emitter`` when it attaches the backend; until then (and whenever telemetry is
    # off) it is a no-op emitter, so backends never check for None. A backend only calls
    # ``self.telemetry.emit(...)``: it never sees the manager and never imports OpenTelemetry.
    # See rhapsody.telemetry.emitter.
    telemetry: Emitter = NoopEmitter()

    # Name of the telemetry domain whose instrumentation the manager hosts for this backend
    # (a plain string, looked up in rhapsody.telemetry.instrumentation.registry), or None.
    telemetry_domain: str | None = None

    # The name a backend of this class has when the caller gives none; None: its class name.
    default_name: str | None = None

    def __init__(self, name: str | None = None):
        """Initialize the backend.

        Args:
            name: Name of the backend. When None or empty, ``default_name`` is used and
                ``name_is_explicit`` is False.
        """
        # Lets a consumer of several backends require that each one was named
        self.name_is_explicit: bool = bool(name)
        self._name = name or self.default_name
        # Default output directory for capture_stdio tasks; overridden by Session.add_backend
        self._work_dir: str = os.getcwd()
        self.is_attached: bool = False
        self.attached_to: list[str] = []

    @property
    def name(self) -> str:
        """Name of the backend."""
        if self._name:
            return self._name
        return self.__class__.__name__

    @abstractmethod
    async def submit_tasks(self, tasks: list[dict]) -> None:
        """Submit a list of tasks for execution.

        Args:
            tasks: A list of task dictionaries containing task definitions.
                Task objects (ComputeTask, AITask) inherit from dict and can be
                passed directly. Each task should contain the necessary information
                for task execution.
        """
        pass

    @abstractmethod
    async def shutdown(self) -> None:
        """Gracefully shutdown the execution backend.

        This method should clean up resources, terminate running tasks if necessary, and prepare the
        backend for termination.
        """
        pass

    @abstractmethod
    def state(self) -> str:
        """Get the current state of the execution backend.

        Returns:
            A string representing the current state of the backend (e.g., 'running',
            'idle', 'shutting_down', 'error').
        """
        pass

    @abstractmethod
    def task_state_cb(self, task: dict, state: str) -> None:
        """Callback function invoked when a task's state changes.

        Args:
            task: Dictionary containing task information and metadata.
            state: The new state of the task (e.g., 'pending', 'running', 'completed',
                'failed').
        """
        pass

    def register_callback(self, func: Callable[[dict[str, Any], str], None]) -> None:
        """Register a callback function for task state changes.

        This chains the user's callback with the internal callback used by wait_tasks().
        Both callbacks will be invoked on every state change.

        Args:
            func: A callable that will be invoked when task states change.
                The function should accept task and state parameters.
        """
        self._callback_func = func

    def register_emitter(self, emitter: Emitter) -> None:
        """Receive the telemetry emitter, like :meth:`register_callback` receives the callback.

        The :class:`~rhapsody.telemetry.manager.TelemetryManager` calls this when the backend is
        attached to a session or workflow engine that has telemetry (it is called again, with a
        new emitter, if the backend is attached to another manager). The default stores the
        emitter in ``self.telemetry``, which the backend then uses to report plain data. Override
        it to react to the handoff and call ``super().register_emitter(emitter)``.

        Args:
            emitter: The handle with ``enabled`` and ``emit(...)``.
        """
        self.telemetry = emitter

    @abstractmethod
    def get_task_states_map(self) -> Any:
        """Retrieve the mapping of this backend's task states.

        ``Session`` calls it when the backend joins, which may be before the backend is awaited.

        Returns:
            An object such as a ``StateMapper`` that maps the main task states to the backend's
            states and gives the backend's ``terminal_states``.
        """
        pass

    @abstractmethod
    def build_task(self, task: dict) -> None:
        """Build or prepare a task for execution.

        Args:
            task: Dictionary containing task definition, parameters, and metadata
                required for task construction.
        """
        pass

    def link_implicit_data_deps(self, src_task: dict[str, Any], dst_task: dict[str, Any]) -> None:  # noqa: B027
        """Link implicit data dependencies between two tasks.

        Creates a dependency relationship where the destination task depends on
        data produced by the source task, with the dependency being inferred
        automatically.

        Only called on backends that set `supports_implicit_data_linking = True`.

        Args:
            src_task: The source task that produces data.
            dst_task: The destination task that depends on the source task's output.
        """
        pass

    def link_explicit_data_deps(  # noqa: B027
        self,
        src_task: dict[str, Any] | None = None,
        dst_task: dict[str, Any] | None = None,
        file_name: str | None = None,
        file_path: str | None = None,
    ) -> dict[str, Any] | None:
        """Link explicit data dependencies between tasks or files.

        Creates explicit dependency relationships based on specified file names
        or paths, allowing for more precise control over task execution order.

        Only called on backends that set `supports_explicit_data_linking = True`.

        Args:
            src_task: The source task that produces the dependency.
            dst_task: The destination task that depends on the source.
            file_name: Name of the file that represents the dependency.
            file_path: Full path to the file that represents the dependency.

        Returns:
            Backends declaring `supports_explicit_data_linking` must return a
            data-dependency descriptor containing at least ``"target"``: the
            file's name or path at the destination. Callers such as AsyncFlow
            use it to avoid staging the same file twice. Backends may add their
            own keys (e.g. a staging ``"source"`` or ``"action"``).
        """
        pass

    @abstractmethod
    async def cancel_task(self, uid: str) -> bool:
        """Cancel a task in the execution backend.

        Args:
            uid: Task identifier

        Raises:
            NotImplementedError: If the backend doesn't support cancellation
        """
        raise NotImplementedError("Not implemented in the base backend")

    @classmethod
    def is_available(cls) -> bool:
        """Return True if this backend's runtime dependencies are importable.

        Used by :func:`rhapsody.backends.discover_backends`. A backend module imports even when
        its optional runtime (Dragon, Dask, Orbit, ...) is missing, so backends with
        optional dependencies override this to report whether they can actually be created.
        """
        return True

    def topology(self) -> list[dict[str, Any]]:
        """Best-effort description of the resources this backend has access to.

        Consumed by the telemetry layer to emit a one-shot ResourceLayout event
        at session start, so external viewers can size their node-grid to the
        actual cluster shape instead of hardcoding it.

        Returns:
            A list of node descriptors, each a dict with ``id`` (str, node identifier),
            ``cores`` (int, CPU cores on the node) and ``gpus`` (int, GPUs on the node).

        Default implementation returns an empty list. Backends that know their
        layout should override; the telemetry layer treats ``[]`` as "topology
        unknown" and the viewer falls back to a generic default.
        """
        return []

    def _probe_local_resources(self) -> tuple[int, int]:
        """Return ``(cores, gpus)`` of the local node.

        No pynvml, or no NVIDIA library or driver, means no NVIDIA GPUs: ``gpus`` is 0. Any other
        NVML failure is logged and raised, so a detection failure is not reported as "no GPUs".
        """
        cores = os.cpu_count() or 0
        try:
            import pynvml  # type: ignore[import-not-found]
        except ImportError:
            return cores, 0
        try:
            pynvml.nvmlInit()
        except (pynvml.NVMLError_LibraryNotFound, pynvml.NVMLError_DriverNotLoaded):
            return cores, 0
        except pynvml.NVMLError:
            logger.exception("NVML initialization failed; GPU count unknown")
            raise
        try:
            return cores, int(pynvml.nvmlDeviceGetCount())
        except pynvml.NVMLError:
            logger.exception("NVML device count failed; GPU count unknown")
            raise
        finally:
            pynvml.nvmlShutdown()
