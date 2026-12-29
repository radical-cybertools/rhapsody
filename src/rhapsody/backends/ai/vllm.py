"""Dragon VLLM Inference Service with Request Batching Accumulates incoming requests and submits as
batches to pipeline for efficiency."""

import asyncio
import contextlib
import logging
import math
import queue as stdlib_queue
import socket
import threading
import time
import uuid
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Callable
from typing import Optional

from aiohttp import web

try:
    import dragon
    from dragon.native.queue import Queue as DragonQueue
except ImportError:
    dragon = None
    DragonQueue = None

from rhapsody.backends.ai.config import BatchingConfig
from rhapsody.backends.ai.config import DynamicWorkerConfig
from rhapsody.backends.ai.config import GuardrailsConfig
from rhapsody.backends.ai.config import HardwareConfig
from rhapsody.backends.ai.config import Inference
from rhapsody.backends.ai.config import InferenceConfig
from rhapsody.backends.ai.config import ModelConfig
from rhapsody.backends.base import BaseBackend
from rhapsody.backends.constants import StateMapper

logger = logging.getLogger(__name__)

# Global registry for queues (to avoid serialization)
_QUEUE_REGISTRY = {}

# Seconds the batch processor waits for the responses of one batch (a module constant so tests
# can shorten it).
_BATCH_RESPONSE_TIMEOUT_S = 300

# Late response queues: how often and how much of them is read, and when to warn about many.
_DRAIN_INTERVAL_S = 0.1
_DRAIN_MAX_ITEMS_PER_TICK = 50
_WARN_LATE_QUEUES = 8

# Seconds shutdown() waits for Inference.destroy() before it gives up and goes on.
_DESTROY_TIMEOUT_S = 120

# Seconds the cleanup of a start that did not finish waits for the thread that builds the pipeline
# (vLLM loading its model) before it gives up; that thread then destroys the pipeline when it is up.
_PIPELINE_START_WAIT_S = 600


_STOPPED_DURING_START = "shutdown() was called while the backend was starting"


def _log_error_nobody_reads(error: BaseException) -> None:
    """Log the error of a start whose caller was cancelled: that caller raises CancelledError."""
    logger.warning(f"The start whose caller was cancelled ended with {error!r}", exc_info=error)


class _PipelineBuild:
    """The pipeline one start builds in a thread (vLLM loading its model), and who destroys it.

    The cleanup of a start that did not finish waits for that thread, then destroys the pipeline.
    If it stops waiting (``_PIPELINE_START_WAIT_S``), it calls ``abandon()``: the thread then cleans
    up when it ends, by itself; so it does if the event loop closed meanwhile, since no cleanup can
    run there any more. That thread is one of the loop's default executor, which ``asyncio.run()``
    and the interpreter wait for at exit, so its ``destroy()`` is not cut short (it waits for that at
    most ``_DESTROY_TIMEOUT_S``); and it needs no event loop.
    """

    def __init__(self, config: InferenceConfig, input_queue: Any, loop: asyncio.AbstractEventLoop):
        self.config = config
        self.input_queue = input_queue
        self.pipeline: Any = None  # once Inference() returned
        self._loop = loop
        self._lock = threading.Lock()
        self._ended = False  # the thread is past Inference.initialize(), or failed before
        self._abandoned = False  # the cleanup stopped waiting: the thread cleans up

    def build(self) -> None:
        """Build the pipeline and start it; runs in the thread."""
        error = None
        try:
            self.pipeline = Inference(self.config, self.input_queue)
            self.pipeline.initialize()
        except BaseException as exc:
            error = exc
            raise
        finally:
            with self._lock:
                self._ended = True
                left_to_this_thread = self._abandoned or self._loop.is_closed()
            if left_to_this_thread:
                self._clean_up_late(error)

    def abandon(self) -> bool:
        """Leave the cleanup to the thread; False if the thread already ended (nothing to leave)."""
        with self._lock:
            if self._ended:
                return False
            self._abandoned = True
            return True

    def _clean_up_late(self, error: Optional[BaseException]) -> None:
        """Destroy the pipeline (it closes the input queue), or close the input queue if there is no
        pipeline or ``destroy()`` failed: as the teardown does, and with the same time limit."""
        if error is not None:
            logger.warning("A vLLM start that nobody waited for any more failed", exc_info=error)
        logger.warning("A vLLM start whose cleanup stopped waiting for it ended; cleaning up")
        if self.pipeline is not None:
            failures: list = []

            def destroy():
                try:
                    self.pipeline.destroy()
                except BaseException as exc:
                    failures.append(exc)

            # A daemon thread, as in the teardown, so a stuck destroy() cannot keep the program
            # from exiting.
            worker = threading.Thread(target=destroy, name="rhapsody-destroy-late", daemon=True)
            worker.start()
            worker.join(_DESTROY_TIMEOUT_S)
            if worker.is_alive():
                logger.error(f"Inference.destroy() did not return within {_DESTROY_TIMEOUT_S}s")
                return  # its workers may still use the input queue
            if not failures:
                return
            logger.warning(
                "Destroying a vLLM pipeline that started late failed", exc_info=failures[0]
            )
        try:
            self.input_queue.close()
        except Exception:
            logger.warning("Cannot close the input queue of a late vLLM start", exc_info=True)


def _unwrap_assistant_response(response: Any) -> Any:
    """Extract generated text from an ``Inference.query()`` response.

    ``Inference.query()`` responses are dicts keyed by ``"assistant"`` plus
    latency/throughput metrics; the batch processor's own timeout/error
    sentinel strings pass through unchanged.
    """
    if isinstance(response, dict):
        return response.get("assistant", response)
    return response


def _dragon_fields(response: Any) -> dict:
    """Batch-level numbers from one raw Dragon response dict, for telemetry.

    In pre-batch mode one ``query()`` is one LLM call, so every response of the batch carries the
    same model latency and worker host; the first one is enough. Only a finite number and a
    non-empty string are accepted, and never the prompt or response text.
    """
    fields: dict = {}
    if not isinstance(response, dict):
        return fields
    latency = response.get("model_inference_latency")
    if isinstance(latency, (int, float)) and not isinstance(latency, bool):
        if math.isfinite(latency):
            fields["dragon_model_duration_s"] = float(latency)
    host = response.get("hostname")
    if isinstance(host, str) and host:
        fields["dragon_worker_host"] = host
    return fields


def _timed_out_in_range(start: int, size: int, first_timeout: Optional[int], total: int) -> int:
    """Prompts of the request ``[start, start + size)`` at or after the first unanswered prompt."""
    if first_timeout is None:
        return 0
    end = min(start + size, total)
    return max(0, end - max(start, first_timeout))


class ResponseQueues:
    """The response queues of one backend.

    Dragon answers each prompt into the queue given to ``Inference.query()`` and expects the owner
    of that queue to read every answer. A batch that gives up at its deadline stops reading while
    the workers still answer later. Reusing that queue would hand the late answers to the next
    batch, and its 100 slots can fill up so a worker blocks in ``put()`` for good.

    So: normal batches reuse one *current* queue. A batch that gave up hands its queue back with the
    number of answers still missing; that queue becomes a *late queue*: it is never given out again,
    a background task reads and discards its late answers, and it is closed when all arrived. The
    next batch gets a new current queue.

    Assumes Dragon puts exactly one answer per prompt. A worker that puts fewer leaves its late
    queue open until ``close()``; extra answers put after the count reached 0 are not read.
    """

    def __init__(self, queue_factory: Callable[[], Any]):
        self._queue_factory = queue_factory
        self._current = None
        self.late_queues: dict = {}  # queue -> missing_answers
        self.created_queue_count = 0
        self._drainer: Optional[asyncio.Task] = None
        self._unreadable: set = set()  # late queues whose read failed (warned once each)

    @property
    def late_queue_count(self) -> int:
        return len(self.late_queues)

    async def queue_for_batch(self):
        """The queue the next batch reads: the current one, or a new one (made in a thread: a Dragon
        queue allocates shared memory and calls Dragon services)."""
        if self._current is None:
            if len(self.late_queues) >= _WARN_LATE_QUEUES:
                logger.warning(
                    f"{len(self.late_queues)} response queues still wait for late answers "
                    "(workers slow or gone); each holds Dragon shared memory"
                )
            loop = asyncio.get_running_loop()
            self._current = await loop.run_in_executor(None, self._queue_factory)
            self.created_queue_count += 1
        return self._current

    def give_up(self, queue, missing: int) -> None:
        """A batch stopped reading ``queue`` with ``missing`` answers not read yet."""
        if missing <= 0:
            return
        if queue is self._current:
            self._current = None
        self.late_queues[queue] = missing
        if self._drainer is None or self._drainer.done():
            self._drainer = asyncio.get_running_loop().create_task(self._drain_late_queues())

    async def _drain_late_queues(self):
        while self.late_queues:
            budget = _DRAIN_MAX_ITEMS_PER_TICK  # one budget for all queues: the loop is shared
            for queue, missing in list(self.late_queues.items()):
                if budget <= 0:
                    break
                try:
                    taken = _discard_answers(queue, min(missing, budget))
                except Exception:
                    # Not counted: the queue stays and is tried again, and closed by close().
                    if queue not in self._unreadable:
                        self._unreadable.add(queue)
                        logger.warning("Cannot read a late response queue", exc_info=True)
                    taken = 0
                budget -= taken
                del self.late_queues[queue]  # re-added last: queues take turns when budget is short
                if missing - taken > 0:
                    self.late_queues[queue] = missing - taken
                else:
                    self._unreadable.discard(queue)
                    self._close_queue(queue)
            await asyncio.sleep(_DRAIN_INTERVAL_S)

    async def close(self, workers_gone: bool) -> None:
        """Stop draining and close the queues.

        ``workers_gone``: ``Inference.destroy()`` ended, so no answer can arrive any more: what is
        left is discarded and every queue is closed. Otherwise a worker may still use them and they
        are left open.
        """
        drainer, self._drainer = self._drainer, None
        if drainer is not None:
            drainer.cancel()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await drainer  # whatever it died of, the queues below must still be closed
        if not workers_gone:
            if self.late_queues:
                logger.warning(f"Leaving {len(self.late_queues)} late response queues open")
            return
        queues = [*self.late_queues, *([self._current] if self._current is not None else [])]
        self.late_queues.clear()
        self._unreadable.clear()
        self._current = None
        for queue in queues:
            try:
                _discard_answers(queue, math.inf)
            except Exception:
                logger.warning("Cannot read a response queue before closing it", exc_info=True)
            self._close_queue(queue)

    @staticmethod
    def _close_queue(queue) -> None:
        try:
            queue.close()
        except Exception:
            logger.warning("Cannot close a response queue", exc_info=True)


def _discard_answers(queue, limit) -> int:
    """Read and drop up to ``limit`` answers; returns how many.

    Not ``empty()``: Dragon documents it
    as unreliable, so it reads until ``queue.Empty``.
    """
    taken = 0
    try:
        while taken < limit:
            queue.get_nowait()
            taken += 1
    except stdlib_queue.Empty:
        pass
    return taken


@dataclass
class PendingRequest:
    """Represents a pending inference request."""

    prompts: list[str]
    future: asyncio.Future
    timestamp: float = field(default_factory=time.time)
    task_uid: Optional[str] = None  # UID of the AITask if applicable
    # Monotonic enqueue time: queue wait = dispatch time - enqueued_at.
    enqueued_at: float = field(default_factory=time.perf_counter)


class DragonVllmInferenceBackend(BaseBackend):
    """Server-side batching VLLM inference backend.

    Key Features:
    - Accumulates individual requests into batches
    - Submits batches to pipeline (efficient for VLLM)
    - Async polling (non-blocking)
    - Serialization-safe (lazy queue initialization)

    Batching Strategy:
    - Collects requests for max_batch_wait_ms milliseconds
    - OR until batch reaches max_batch_size requests
    - Then submits entire batch to pipeline
    - Distributes responses back to individual waiting requests

    This is MUCH more efficient than sending 1000 individual requests to pipeline!

    Telemetry: the backend reports plain data (numbers and strings, never prompt or response text)
    through ``self.telemetry``, the emitter it is handed when it is attached to a session: one
    ``rhapsody.inference.BatchStarted`` when a batch is sent and, when its responses are in, one
    ``BatchDone`` (every prompt was answered) or ``BatchFailed`` (a prompt got no answer or an
    exception as its answer, or the batch processor failed; ``error_type`` names the exception
    class). A batch cancelled while in flight gets neither. It never imports OpenTelemetry:
    RHAPSODY does not own the execution events
    here (the model runs inside Dragon's pipeline), so the backend translates what Dragon reports
    into plain data and the inference instrumentation
    (``rhapsody.telemetry.instrumentation.inference``) turns it into spans and metrics.
    """

    default_name = "vllm"

    telemetry_domain = "inference"

    def __init__(
        self,
        model: ModelConfig,
        hardware: Optional[HardwareConfig] = None,
        batching: Optional[BatchingConfig] = None,
        guardrails: Optional[GuardrailsConfig] = None,
        dynamic_worker: Optional[DynamicWorkerConfig] = None,
        port: int = 8000,
        use_service: bool = True,
        max_batch_size: int = 1024,
        max_batch_wait_ms: int = 500,
        name: Optional[str] = None,
    ):
        if dragon is None:
            raise ImportError("Dragon is required for DragonVllmInferenceBackend.")

        if Inference is None:
            raise ImportError("dragon.ai.inference is required for DragonVllmInferenceBackend.")

        super().__init__(name=name)

        # Register states in StateMapper
        StateMapper.register_backend_tasks_states_with_defaults(self.name)

        # Dragon AI config objects, re-imported as-is (see rhapsody.backends.ai.config)
        self.model = model
        self.model_name = model.model_name  # convenience field for HTTP handlers
        self.hardware = hardware or HardwareConfig()
        self.batching = batching or BatchingConfig(enabled=True, batch_type="pre-batch")
        self.guardrails = guardrails or GuardrailsConfig(enabled=False)
        self.dynamic_worker = dynamic_worker or DynamicWorkerConfig(enabled=False)

        if self.batching.batch_type != "pre-batch":
            raise NotImplementedError(
                f"DragonVllmInferenceBackend only supports batching.batch_type='pre-batch' "
                f"today, got {self.batching.batch_type!r}. 'dynamic' batch_type requires "
                f"per-prompt query submission and is not yet supported by this backend."
            )

        self.port = port
        self.use_service = use_service

        # Batching parameters (RHAPSODY's own client-side accumulator, distinct from
        # self.batching.max_batch_size which controls vLLM's internal max_num_seqs)
        self.max_batch_size = max_batch_size
        self.max_batch_wait_ms = max_batch_wait_ms

        # Generate unique ID for this instance
        self._instance_id = uuid.uuid4().hex

        # These will be lazily initialized
        self.inference_pipeline = None
        self.is_initialized = False
        self.hostname = socket.gethostname()

        # A start runs as a task of its own and a teardown too, one at a time (see initialize() and
        # shutdown()). The pipeline is built in a thread, which a cancel cannot stop: its future,
        # and the build (the pipeline once Inference() returned), are kept for the cleanup.
        self._start_task: Optional[asyncio.Task] = None
        self._teardown_task: Optional[asyncio.Task] = None
        self._pipeline_thread: Optional[asyncio.Future] = None
        self._pipeline_build: Optional[_PipelineBuild] = None
        self._stop_requested = False  # shutdown() cancelled the start in progress
        self._start_caller_cancelled = False  # nobody reads the error of the start in progress
        # A start whose caller was cancelled ends cancelled; the error it would have raised is kept
        # here for the other calls that wait for it: (that start's task, its error).
        self._error_of_cancelled_start: Optional[tuple] = None
        self._destroy_ended: Optional[asyncio.Future] = None  # of the last destroy() started
        self._destroy_deadline = 0.0  # loop time after which nobody waits for that destroy()

        # HTTP components (only used if use_service=True)
        self.app = None
        self.runner = None
        self.site = None

        # Request batching
        self._pending_requests: list[PendingRequest] = []
        self._batch_lock = asyncio.Lock()
        self._batch_processor_task = None
        self._new_request_event = asyncio.Event()  # Signal when requests arrive

        # Callbacks and state tracking
        self._callback_func = None
        self._tasks_in_flight = {}  # UID -> AITask
        self._batch_seq = 0  # batch ids for telemetry

        # The queue each batch reads its answers from (made lazily, DragonQueue needs Dragon)
        self._response_queues = ResponseQueues(DragonQueue)

    def __await__(self):
        """Enable `backend = await DragonVllmInferenceBackend(...)`, consistent with the other
        execution backends.

        Delegates to the same initialize() used by __aenter__ and the explicit two-step construction
        pattern — no behavior change for existing callers.
        """
        return self.initialize().__await__()

    def _build_inference_config(self) -> InferenceConfig:
        """Assemble the Dragon AI InferenceConfig from the stored config objects."""
        return InferenceConfig(
            model=self.model,
            hardware=self.hardware,
            batching=self.batching,
            guardrails=self.guardrails,
            dynamic_worker=self.dynamic_worker,
        )

    def _get_or_create_queues(self):
        """Get the input queue from the registry or create it.

        The response queues are not here: ``self._response_queues`` makes one per batch that gave up.
        """
        if self._instance_id not in _QUEUE_REGISTRY:
            _QUEUE_REGISTRY[self._instance_id] = {"input": DragonQueue()}
        return _QUEUE_REGISTRY[self._instance_id]

    def _get_input_queue(self):
        """Get input queue (lazy)"""
        return self._get_or_create_queues()["input"]

    def register_callback(self, func: Callable[[dict, str], None]) -> None:
        """Register a callback for task state changes."""
        self._callback_func = func

    async def submit_tasks(self, tasks: list[dict]) -> None:
        """Submit AITask objects for inference.

        Each task is decomposed into prompts and added to the batching queue. An ``AITask`` always
        has a prompt (its constructor refuses an empty one); a plain dict task is not validated.
        """
        if not self.is_initialized:
            await self.initialize()

        for task in tasks:
            uid = task["uid"]
            self._tasks_in_flight[uid] = task

            # Report RUNNING state
            if self._callback_func:
                self._callback_func(task, "RUNNING")

            # Extract prompts (can be single str or list[str])
            prompt = task.get("prompt")
            prompts = [prompt] if isinstance(prompt, str) else prompt

            # Create a future to track this specific task's completion in batch processor
            completion_future = asyncio.Future()
            request = PendingRequest(prompts=prompts, future=completion_future, task_uid=uid)

            # Add to pending queue
            async with self._batch_lock:
                self._pending_requests.append(request)

            # Signal processor
            self._new_request_event.set()

            # We don't await here; the batch processor will update task state and results

    async def initialize(self):
        """Start the vLLM pipeline, the batch processor and, if ``use_service``, the HTTP server.

        Returns when the backend is ready. The start runs as a task of its own. When it fails or is
        cancelled it cleans up before it raises: it stops the batch processor and the HTTP server,
        waits for the thread that builds the pipeline (a cancel cannot stop that thread; at most
        ``_PIPELINE_START_WAIT_S``, after which the pipeline is destroyed when the thread ends),
        then destroys the pipeline. So a failed or cancelled call returns only after that cleanup.
        A second cancel of this call ends the wait, not the cleanup.

        A call made while a start runs (``submit_tasks()`` starts the backend too) waits for that
        start instead of building a second pipeline, and raises ``RuntimeError`` if it fails; a
        call made while a stop runs waits for it, then starts. ``shutdown()`` during a start stops
        it, and this call then raises ``RuntimeError``.
        """
        if self.is_initialized:
            logger.warning("Service already initialized")
            return self

        while not self.is_initialized:
            start, teardown = self._start_task, self._teardown_task
            if start is not None and not start.done():
                # A start is running (submit_tasks() starts the backend too): wait for it rather
                # than build a second pipeline. A cancel of this call does not cancel that start.
                abandoned = start.cancelling() > 0 and not self._stop_requested
                await asyncio.wait([start])
                if not self.is_initialized and not abandoned:
                    raise RuntimeError(
                        "The backend did not start: the start in progress failed or was stopped"
                    ) from self._error_of(start)
            elif teardown is not None and not teardown.done():
                await asyncio.wait([teardown])  # a stop is running: let it finish first
            else:
                break
        if self.is_initialized:
            return self

        self._stop_requested = False
        self._start_caller_cancelled = False
        self._error_of_cancelled_start = None
        start = self._start_task = asyncio.create_task(self._start_or_clean_up())
        try:
            await asyncio.shield(start)
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling() == 0:
                # Not this call: shutdown() cancelled the start before its first step.
                raise RuntimeError(_STOPPED_DURING_START) from None
            # This call was cancelled: cancel the start, which cleans up after itself, and wait for
            # that. A second cancel of this call ends the wait, not the cleanup. This call raises
            # CancelledError whatever the start's end: the start ends cancelled too.
            self._start_caller_cancelled = True
            start.cancel()
            await asyncio.wait([start])
            if not start.cancelled() and start.exception() is not None:
                _log_error_nobody_reads(start.exception())  # it ended before it saw the cancel
            if self.is_initialized:  # it had just finished: nobody gets this backend, so stop it
                try:
                    await asyncio.shield(self._teardown_once())
                except Exception:
                    logger.exception("Stopping the backend of a cancelled start failed")
            raise
        return self

    async def _start_or_clean_up(self):
        """Run ``_start()``; when it fails or is cancelled, clean up what it started, then raise.

        The cleanup must end, or vLLM is left running: this task absorbs the cancels that come
        while it waits for the cleanup. If the cleanup itself is cancelled (``asyncio.run()``
        cancels every task at exit), this task runs it again when it stopped before its end, and
        waits for a ``destroy()`` under way (at most ``_DESTROY_TIMEOUT_S``) when it stopped in it.

        If the caller of ``initialize()`` was cancelled, this task ends cancelled after the cleanup,
        whatever its error: that caller raises ``CancelledError`` anyway, and asyncio would report
        an error nobody read (at the end of ``asyncio.run()`` too). The error is logged, and kept for
        the other calls that wait for this start (see ``_error_of()``).
        """
        self.inference_pipeline = None  # the pipeline of an earlier start was destroyed
        self._pipeline_thread = None
        self._pipeline_build = None
        try:
            await self._start()
        except BaseException as error:
            if isinstance(error, GeneratorExit):
                raise  # closed with its event loop: nothing runs here, the loading thread cleans up
            logger.warning(f"The start did not finish ({type(error).__name__}); cleaning up")
            cleanup = self._teardown_once()
            while True:
                try:
                    if not cleanup.done():
                        await asyncio.shield(cleanup)
                    elif cleanup.cancelled() and self._left_behind():
                        cleanup = self._teardown_once()  # it stopped before its end: run it again
                    elif cleanup.cancelled() and self._destroy_running():
                        await self._wait_for_destroy()  # it stopped while destroy() ran
                    else:
                        break
                except asyncio.CancelledError:
                    pass  # this task or the cleanup was cancelled: the cleanup must still end
                except Exception:
                    logger.exception("Cleaning up after the start failed")
            stopped = self._stop_requested and isinstance(error, asyncio.CancelledError)
            if self._start_caller_cancelled:
                if stopped:
                    error = RuntimeError(_STOPPED_DURING_START)
                elif not isinstance(error, asyncio.CancelledError):
                    _log_error_nobody_reads(error)
                if not isinstance(error, asyncio.CancelledError):
                    self._error_of_cancelled_start = (asyncio.current_task(), error)
                raise asyncio.CancelledError
            if stopped:
                raise RuntimeError(_STOPPED_DURING_START) from None
            raise
        finally:
            with contextlib.suppress(RuntimeError):  # closed with its event loop: no current task
                if self._start_task is asyncio.current_task():
                    self._start_task = None

    def _error_of(self, start: asyncio.Task) -> Optional[BaseException]:
        """The error a finished start ended with, or would have, had its caller not been cancelled;
        None if it succeeded, or was cancelled with no error of its own."""
        if not start.cancelled():
            return start.exception()
        kept = self._error_of_cancelled_start
        return kept[1] if kept is not None and kept[0] is start else None

    def _teardown_once(self) -> asyncio.Task:
        """The teardown in progress, or a new one: one at a time, shared by every caller."""
        task = self._teardown_task
        if task is None or task.done():
            task = self._teardown_task = asyncio.create_task(self._teardown())
        return task

    def _left_behind(self) -> bool:
        """Whether a teardown that was cancelled left something to stop: run it again."""
        return (
            self.is_initialized
            or self._pipeline_thread is not None
            or self._instance_id in _QUEUE_REGISTRY
        )

    def _destroy_running(self) -> bool:
        """Whether a ``destroy()`` whose teardown was cancelled still runs, within its deadline."""
        ended = self._destroy_ended
        if ended is None or ended.done() or ended.get_loop() is not asyncio.get_running_loop():
            return False
        return ended.get_loop().time() < self._destroy_deadline

    async def _wait_for_destroy(self) -> None:
        """Wait for a ``destroy()`` whose teardown was cancelled, until its deadline."""
        if not self._destroy_running():
            return
        remaining = self._destroy_deadline - asyncio.get_running_loop().time()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.shield(self._destroy_ended), remaining)

    async def _wait_for_pipeline_thread(self) -> bool:
        """Wait for the thread that builds the pipeline, then take the pipeline it built.

        Returns False if the thread did not end within ``_PIPELINE_START_WAIT_S``: it is left
        running, and it destroys its pipeline when it ends, or closes the input queue if it built
        none (see ``_PipelineBuild``).
        """
        thread, build = self._pipeline_thread, self._pipeline_build
        try:
            await asyncio.wait_for(asyncio.shield(thread), _PIPELINE_START_WAIT_S)
        except TimeoutError:
            # Its error, if any, is read here and logged by the thread (see _PipelineBuild).
            thread.add_done_callback(lambda done: done.cancelled() or done.exception())
            if build.abandon():
                logger.error(
                    f"The vLLM pipeline did not finish starting within {_PIPELINE_START_WAIT_S}s; "
                    "it will be destroyed when it does"
                )
                return False
            # The thread ended just now (or raised TimeoutError itself): go on as if in time.
        except Exception:  # the start's error, already raised to the caller of initialize()
            logger.debug("The thread that built the vLLM pipeline failed", exc_info=True)
        if build.pipeline is not None and self.inference_pipeline is None:
            self.inference_pipeline = build.pipeline
        return True

    def _close_input_queue(self) -> None:
        """Close the input queue when no ``Inference.destroy()`` did (it closes it)."""
        queues = _QUEUE_REGISTRY.get(self._instance_id)
        if queues is None:
            return
        try:
            queues["input"].close()
        except Exception:
            logger.warning("Cannot close the input queue", exc_info=True)

    async def _start(self):
        """The steps of a start, in order; ``_start_or_clean_up()`` runs them."""
        mode = "service" if self.use_service else "engine"
        logger.info(f"Initializing VLLM {mode} on {self.hostname}...")
        logger.info(
            f"Batching: max_size={self.max_batch_size}, max_wait={self.max_batch_wait_ms}ms"
        )

        config = self._build_inference_config()

        # Get queues from registry (lazy initialization)
        input_queue = self._get_input_queue()

        # Initialize pipeline
        logger.info("Initializing VLLM pipeline...")

        loop = asyncio.get_running_loop()
        build = self._pipeline_build = _PipelineBuild(config, input_queue, loop)

        # Run in thread pool to avoid blocking. A cancel cannot stop the thread: the shield keeps its
        # future, which the cleanup awaits before it destroys the pipeline.
        self._pipeline_thread = loop.run_in_executor(None, build.build)
        await asyncio.shield(self._pipeline_thread)
        self.inference_pipeline = build.pipeline

        logger.info("VLLM pipeline initialized!")

        # Start batch processor
        self._batch_processor_task = asyncio.create_task(self._batch_processor())

        # Start HTTP server only if use_service=True
        if self.use_service:
            await self._start_http_server()
            logger.info(f"Service ready at http://{self.hostname}:{self.port}")
            logger.info(f"GET  http://{self.hostname}:{self.port}/health")
            logger.info(f"POST http://{self.hostname}:{self.port}/generate")
        else:
            logger.info("Engine ready (no HTTP server)")
            logger.info("Use engine.generate() for direct pipeline access")

        self.is_initialized = True
        return self

    async def _batch_processor(self):
        """Background task that processes batches of requests.

        Strategy:
        1. Wait for at least one request to arrive
        2. Accumulate more requests for up to max_batch_wait_ms
        3. OR process immediately if batch reaches max_batch_size
        4. Submit combined batch to pipeline
        5. Distribute responses back to individual futures
        """
        while True:
            # Where this batch got to: BatchStarted emitted (telemetry was on and the emit was
            # attempted) and its end event (BatchDone or BatchFailed) emitted. Only a batch that
            # started gets an end event, and only one, also on the failure path.
            batch_started = batch_result_sent = False
            try:
                # Wait for at least one request to arrive
                await self._new_request_event.wait()
                self._new_request_event.clear()

                # Now accumulate requests for a short time
                accumulation_start = asyncio.get_event_loop().time()
                accumulation_deadline = accumulation_start + (self.max_batch_wait_ms / 1000.0)

                while asyncio.get_event_loop().time() < accumulation_deadline:
                    async with self._batch_lock:
                        # If we hit max batch size, stop accumulating
                        if len(self._pending_requests) >= self.max_batch_size:
                            break
                    # Short sleep to allow more requests to arrive
                    await asyncio.sleep(0.001)

                # Collect pending requests
                async with self._batch_lock:
                    if not self._pending_requests:
                        continue  # Race condition: all requests cancelled

                    # Take up to max_batch_size requests
                    batch = self._pending_requests[: self.max_batch_size]
                    self._pending_requests = self._pending_requests[self.max_batch_size :]

                    # If there are still more pending, signal to process next batch
                    if self._pending_requests:
                        self._new_request_event.set()

                # Combine all prompts
                all_prompts = []
                request_sizes = []
                for req in batch:
                    all_prompts.extend(req.prompts)
                    request_sizes.append(len(req.prompts))

                if not all_prompts:
                    continue

                logger.info(
                    f"Processing batch: {len(batch)} requests, {len(all_prompts)} total prompts"
                )

                # Submit to pipeline
                logger.debug("Submitting batch to Inference pipeline...")

                # The queue this batch reads: taken after the empty-prompt check above (a batch
                # without prompts sends nothing) and before BatchStarted (creating a queue can fail).
                response_queue = await self._response_queues.queue_for_batch()
                sent = answers_read = 0  # prompts sent to Dragon, answers read from the queue
                first_response: Any = None  # first raw Dragon response: batch-level numbers

                self._batch_seq += 1
                batch_id = self._batch_seq
                dispatch_mono = time.perf_counter()
                # Why the batch was sent: full ("size") or the accumulation window ended.
                batch_trigger = "size" if len(batch) == self.max_batch_size else "deadline"
                if self.telemetry.enabled:
                    self._emit_telemetry(
                        "rhapsody.inference.BatchStarted",
                        {
                            "batch_id": batch_id,
                            # TELEMETRY-LIMITATION(L14): `model` is the configured model name and
                            # may be a local filesystem path; it appears as is in telemetry.
                            # Why not now: it is the only stable model identifier the backend
                            # has. Planned: documented only.
                            # See docs/telemetry/reference.md#known-limitations.
                            "model": self.model_name,
                            "batch_prompts": len(all_prompts),
                            "batch_requests": len(batch),
                            "batch_trigger": batch_trigger,
                            "task_ids": [req.task_uid for req in batch if req.task_uid],
                        },
                    )
                    batch_started = True

                try:
                    # TELEMETRY-LIMITATION(L2): no trace context is passed to Dragon here, so if the
                    # Dragon team enables vLLM's native tracing, its spans form separate traces that
                    # can only be matched to ours by time, model and host.
                    # Why not now: Dragon's query() takes no trace context and RHAPSODY cannot change
                    # Dragon. Planned: Tier 1 of the telemetry refactor plus a Dragon feature request
                    # (accept and forward `traceparent`, enable vLLM tracing).
                    # See docs/telemetry/reference.md#known-limitations.
                    self.inference_pipeline.query((all_prompts, response_queue))
                    # No await between query() and here: cancellation cannot fall in between.
                    sent = len(all_prompts)

                    logger.debug("Batch submitted, waiting for responses...")
                    # Collect responses
                    all_results = []
                    prompt_errors: dict[int, BaseException] = {}  # prompt index -> its exception
                    first_timeout = None  # index of the first prompt that got no response
                    deadline = asyncio.get_event_loop().time() + _BATCH_RESPONSE_TIMEOUT_S

                    for i in range(len(all_prompts)):
                        logger.debug(f"Waiting for response {i + 1}/{len(all_prompts)}...")
                        response_received = False
                        poll_count = 0

                        while True:
                            poll_count += 1
                            try:
                                raw_response = response_queue.get_nowait()
                            except stdlib_queue.Empty:
                                # No answer yet. Not asked with empty(): Dragon documents it as
                                # unreliable, so get_nowait() can raise Empty right after it.
                                pass
                            else:
                                # Count it now, before anything that could raise or await.
                                answers_read += 1
                                if isinstance(raw_response, BaseException):
                                    # Dragon's worker failed this prompt and answered with the
                                    # exception itself.
                                    prompt_errors[i] = raw_response
                                    response = (
                                        f"ERROR: {type(raw_response).__name__}: {raw_response}"
                                    )
                                else:
                                    if first_response is None:
                                        first_response = raw_response
                                    response = _unwrap_assistant_response(raw_response)
                                all_results.append(response)
                                logger.debug(
                                    f"Received response {i + 1}/{len(all_prompts)} after {poll_count} polls"
                                )
                                response_received = True
                                break

                            if asyncio.get_event_loop().time() > deadline:
                                error_msg = (
                                    f"Timeout waiting for response {i + 1}/{len(all_prompts)} "
                                    f"after {_BATCH_RESPONSE_TIMEOUT_S}s ({poll_count} polls)"
                                )
                                logger.error(error_msg)
                                all_results.append(f"ERROR: {error_msg}")
                                first_timeout = i
                                break

                            # Log every 10 seconds
                            if poll_count % 10000 == 0:
                                elapsed = asyncio.get_event_loop().time() - (
                                    deadline - _BATCH_RESPONSE_TIMEOUT_S
                                )
                                logger.debug(
                                    f"Still waiting for response {i + 1}/{len(all_prompts)} after {elapsed:.1f}s ({poll_count} polls)"
                                )

                            await asyncio.sleep(0.001)  # Async polling

                        if not response_received and asyncio.get_event_loop().time() > deadline:
                            logger.error(
                                f"Batch processing timed out at response {i + 1}/{len(all_prompts)}"
                            )
                            # Fill remaining responses with errors
                            for j in range(i + 1, len(all_prompts)):
                                all_results.append(
                                    f"ERROR: Batch timeout, response {j + 1} not received"
                                )
                            break
                finally:
                    # Answers still missing (timeout, cancellation, an error while reading) will
                    # arrive later: the queue goes to the late queues and is drained, so the next
                    # batch never reads them and no worker blocks on a full queue.
                    self._response_queues.give_up(response_queue, sent - answers_read)

                total_prompts = len(all_prompts)
                # Unanswered prompts of each request (see B1 below), computed once.
                timed_outs = []
                offset = 0
                for size in request_sizes:
                    timed_outs.append(
                        _timed_out_in_range(offset, size, first_timeout, total_prompts)
                    )
                    offset += size

                # The first failure in prompt order names the batch's failure. An exception
                # answer always comes before the timeouts, which are the tail of the batch.
                if prompt_errors:
                    batch_error_type = type(prompt_errors[min(prompt_errors)]).__name__
                elif first_timeout is not None:
                    batch_error_type = "TimeoutError"
                else:
                    batch_error_type = None

                # Emitted before the tasks are reported, so their spans are still open when the
                # instrumentation handles it.
                if batch_started:
                    batch_result_sent = True
                    self._emit_batch_result(
                        batch_id=batch_id,
                        batch_trigger=batch_trigger,
                        batch=batch,
                        request_sizes=request_sizes,
                        timed_outs=timed_outs,
                        dispatch_mono=dispatch_mono,
                        first_response=first_response,
                        error_type=batch_error_type,
                    )

                # Distribute results back to individual requests
                offset = 0
                for req, size, timed_out in zip(batch, request_sizes, timed_outs):
                    req_results = all_results[offset : offset + size]

                    # Store results in future (for direct generate() calls)
                    if not req.future.done():
                        req.future.set_result(req_results)

                    # If this was part of an AITask, update task state and trigger callback
                    if req.task_uid and req.task_uid in self._tasks_in_flight:
                        task = self._tasks_in_flight.pop(req.task_uid)
                        task["response"] = req_results  # AITask uses .response for model output

                        # A task with a prompt that Dragon answered with an exception, or that got
                        # no answer, failed. It keeps its partial response (the answers, plus
                        # "ERROR: ..." strings). generate() and HTTP callers still get the
                        # strings in their result.
                        state = "DONE"
                        request_error = (
                            next(
                                (
                                    prompt_errors[j]
                                    for j in range(offset, offset + size)
                                    if j in prompt_errors
                                ),
                                None,
                            )
                            if prompt_errors
                            else None
                        )
                        if request_error is not None:
                            task["exception"] = request_error
                            state = "FAILED"
                        elif timed_out:
                            task["exception"] = TimeoutError(
                                f"{timed_out} of {size} prompts got no response within "
                                f"{_BATCH_RESPONSE_TIMEOUT_S}s"
                            )
                            state = "FAILED"
                        if self._callback_func:
                            self._callback_func(task, state)

                    offset += size

                logger.info(f"Batch complete: {len(all_prompts)} prompts processed")

            except Exception as e:
                logger.error(f"Batch processor error: {e}", exc_info=True)

                # A batch that started and has no end event yet ends here, once. The tasks are
                # reported FAILED below, after this, so their spans are still open.
                if batch_started and not batch_result_sent:
                    batch_result_sent = True
                    self._emit_batch_result(
                        batch_id=batch_id,
                        batch_trigger=batch_trigger,
                        batch=batch,
                        request_sizes=request_sizes,
                        timed_outs=[0] * len(batch),
                        dispatch_mono=dispatch_mono,
                        first_response=first_response,
                        error_type=type(e).__name__,
                    )

                # Fail the requests of the batch being processed. The requests still waiting in
                # the queue are not touched: they go into the next batch.
                if "batch" in locals():
                    for req in batch:
                        if not req.future.done():
                            req.future.set_exception(e)

                        if req.task_uid and req.task_uid in self._tasks_in_flight:
                            task = self._tasks_in_flight.pop(req.task_uid)
                            task["exception"] = e
                            if self._callback_func:
                                self._callback_func(task, "FAILED")

    def _emit_batch_result(
        self,
        *,
        batch_id: int,
        batch_trigger: str,
        batch: list,
        request_sizes: list,
        timed_outs: list,
        dispatch_mono: float,
        first_response: Any,
        error_type: Optional[str],
    ) -> None:
        """Emit how a batch ended: ``BatchDone``, or ``BatchFailed`` when ``error_type`` is given.

        ``error_type`` is the class name of the exception, never its message (a message can hold
        prompt text). Telemetry must never break inference: building the payload is guarded like
        the emit itself.
        """
        if not self.telemetry.enabled:
            return
        name = "BatchDone" if error_type is None else "BatchFailed"
        try:
            payload = {
                "batch_id": batch_id,
                "model": self.model_name,
                "batch_trigger": batch_trigger,
                "batch_prompts": sum(request_sizes),
                "batch_requests": len(batch),
                "batch_duration_s": time.perf_counter() - dispatch_mono,
                "timed_out_prompts": sum(timed_outs),
                "requests": [
                    {
                        "task_id": req.task_uid,
                        "prompt_count": size,
                        "queue_duration_s": max(dispatch_mono - req.enqueued_at, 0.0),
                        "timed_out_prompts": timed_out,
                    }
                    for req, size, timed_out in zip(batch, request_sizes, timed_outs)
                ],
            }
            if error_type is not None:
                payload["error_type"] = error_type
            payload.update(_dragon_fields(first_response))
        except Exception:
            logger.debug("Could not build %s", name, exc_info=True)
            return
        self._emit_telemetry(f"rhapsody.inference.{name}", payload)

    def _emit_telemetry(self, name: str, attributes: dict) -> None:
        """Emit one inference event; telemetry must never break inference."""
        try:
            self.telemetry.emit(name, attributes, event_time=time.time())
        except Exception:
            logger.debug("Could not emit %s", name, exc_info=True)

    async def _start_http_server(self):
        """Start the HTTP server (only called if use_service=True)"""
        self.app = web.Application()

        # Add routes
        self.app.router.add_get("/health", self._handle_health)
        self.app.router.add_post("/generate", self._handle_generate)

        # Ad OpenAI Client endpoints
        self.app.router.add_post("/v1/chat/completions", self._handle_chat_completions)
        self.app.router.add_get("/v1/models", self._handle_models)

        # Start server
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, self.hostname, self.port)
        await self.site.start()

        logger.info(f"HTTP server started on {self.hostname}:{self.port}")

        logger.info("Available endpoints:")
        logger.info("GET  /health")
        logger.info("POST /generate")
        logger.info("POST /v1/chat/completions (OpenAI compatible)")
        logger.info("GET  /v1/models (OpenAI compatible)")

    async def generate(self, prompts: list[str], timeout: int = 300) -> list[str]:
        """Generate responses for given prompts.

        Queues request for batching instead of immediate submission. ``prompts`` must hold at least
        one prompt (``ValueError`` otherwise): a request without prompts is never sent, so nothing
        would ever answer it.
        """
        if not prompts:
            raise ValueError("generate() needs at least one prompt")

        if not self.is_initialized:
            raise RuntimeError("Not initialized. Call await initialize() first.")

        # Create future for this request
        future = asyncio.Future()
        request = PendingRequest(prompts=prompts, future=future)

        # Add to pending queue
        async with self._batch_lock:
            self._pending_requests.append(request)
            logger.debug(
                f"Queued request with {len(prompts)} prompts. Queue size: {len(self._pending_requests)}"
            )

        # Signal batch processor that new request arrived
        self._new_request_event.set()

        # Wait for result
        try:
            results = await asyncio.wait_for(future, timeout=timeout)
            return results
        except asyncio.TimeoutError:
            raise TimeoutError(f"Request timed out after {timeout}s")

    async def shutdown(self):
        """Shut the service/engine down.

        Also during a start, which it stops (``initialize()`` then raises ``RuntimeError``), and
        after one that did not finish: it waits for the start's cleanup. One teardown runs at a
        time: a call made during one waits for it, and a call after it does nothing. A cancelled
        call stops waiting; if it began the teardown, the state is cleared at once and a
        ``destroy()`` under way goes on in its thread. The other calls waiting for that teardown
        then finish it, and wait for that ``destroy()`` (at most ``_DESTROY_TIMEOUT_S``).
        """
        while (start := self._start_task) is not None and not start.done():
            self._stop_requested = True
            start.cancel()  # a start that is cleaning up absorbs this
            await asyncio.wait([start])
        while True:
            teardown = self._teardown_task
            began = teardown is None or teardown.done()
            if began:
                if not self._left_behind():
                    return
                teardown = self._teardown_once()
            try:
                await asyncio.shield(teardown)
                return
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling() == 0 and teardown.cancelled():
                    # Not this call: the one that began the teardown was cancelled. Finish the job.
                    await self._wait_for_destroy()
                    continue
                if began and not teardown.done():
                    teardown.cancel()
                    await asyncio.wait([teardown])
                raise

    async def _teardown(self):
        """Stop what is running, in order; also what a start that did not finish left behind.

        Runs as a task, one at a time: see ``_teardown_once()``.
        """
        mode = "service" if self.use_service else "engine"
        logger.info(f"Shutting down {mode}...")

        # Cancel batch processor
        if self._batch_processor_task:
            self._batch_processor_task.cancel()
            try:
                await self._batch_processor_task
            except asyncio.CancelledError:
                pass

        # Stop HTTP server (only if use_service=True)
        if self.use_service:
            if self.site:
                await self.site.stop()
                self.site = None
            if self.runner:
                await self.runner.cleanup()
                self.runner = None

        # A start that was cancelled or failed may have left the thread that builds the pipeline
        # running: wait for it to end, then destroy what it built.
        pipeline_left_starting = False
        if self._pipeline_thread is not None:
            pipeline_left_starting = not await self._wait_for_pipeline_thread()

        # Shutdown pipeline. Inference.destroy() already closes the input queue internally. It
        # runs off the event loop so the response queues keep being drained meanwhile (a worker
        # blocked on a full response queue would never let destroy() return).
        workers_gone = False
        input_queue_closed = False
        try:
            if self.inference_pipeline:
                try:
                    workers_gone = await self._destroy_pipeline_off_loop()
                    input_queue_closed = workers_gone
                except Exception:
                    workers_gone = True  # destroy() ended, with an error: it waits for nobody
                    raise
            else:
                workers_gone = True
        finally:
            if workers_gone and not input_queue_closed and not pipeline_left_starting:
                self._close_input_queue()  # no pipeline, or a destroy() that failed
            await self._response_queues.close(workers_gone)
            _QUEUE_REGISTRY.pop(self._instance_id, None)
            self.is_initialized = False
            self._pipeline_thread = None

        logger.info(f"{mode.capitalize()} shutdown complete")

    async def _destroy_pipeline_off_loop(self) -> bool:
        """Run ``Inference.destroy()`` in a daemon thread and wait at most ``_DESTROY_TIMEOUT_S``.

        Returns True when destroy() ended (an exception from it is raised here) and False when the
        wait ran out and the thread is left running. A daemon thread, not the default executor, so a
        stuck destroy() cannot keep the interpreter from exiting.
        """
        loop = asyncio.get_running_loop()
        ended = self._destroy_ended = loop.create_future()  # a cancelled teardown leaves it pending
        self._destroy_deadline = loop.time() + _DESTROY_TIMEOUT_S
        pipeline = self.inference_pipeline  # the thread may run after a new start replaced it

        def finish(error):
            if not ended.done():
                ended.set_result(error)

        def run():
            error = None
            try:
                pipeline.destroy()
            except BaseException as exc:
                error = exc
            with contextlib.suppress(RuntimeError):  # the loop is already closed
                loop.call_soon_threadsafe(finish, error)

        threading.Thread(target=run, name="rhapsody-destroy", daemon=True).start()
        try:
            error = await asyncio.wait_for(asyncio.shield(ended), _DESTROY_TIMEOUT_S)
        except asyncio.TimeoutError:
            logger.error(f"Inference.destroy() did not return within {_DESTROY_TIMEOUT_S}s")
            return False
        if error is not None:
            raise error
        return True

    async def _handle_chat_completions(self, request):
        """OpenAI-compatible chat completions endpoint.

        Converts OpenAI format to VLLM /generate format.
        """
        try:
            data = await request.json()

            # Extract OpenAI-style parameters
            messages = data.get("messages", [])

            # FIXME pass to self.generate() if Inference supports these params
            data.get("max_tokens", 1000)
            data.get("temperature", 0.7)
            model = data.get("model", self.model_name)

            # Convert messages to single prompt
            prompt_parts = []
            for msg in messages:
                role = msg.get("role", "user")
                content = msg.get("content", "")

                if role == "system":
                    prompt_parts.append(f"System: {content}")
                elif role == "user":
                    prompt_parts.append(f"User: {content}")
                elif role == "assistant":
                    prompt_parts.append(f"Assistant: {content}")

            # Combine into single prompt
            prompt = "\n\n".join(prompt_parts) + "\n\nAssistant:"

            # Call internal generate method
            time.time()
            results = await self.generate([prompt], timeout=300)
            time.time()

            response_text = results[0] if results else ""

            # FIX: Normalize response_text to handle dict or string
            def normalize_response(text):
                """Handle both string and dict responses from vLLM."""
                if isinstance(text, dict):
                    # Try common dict keys ("assistant" is what Inference.query() uses)
                    return text.get(
                        "assistant",
                        text.get(
                            "text", text.get("content", text.get("generated_text", str(text)))
                        ),
                    )
                return str(text) if text else ""

            # Normalize the response
            response_text_normalized = normalize_response(response_text)

            # Return in OpenAI format to support integration with agentic frameworks
            return web.json_response(
                {
                    "id": f"chatcmpl-{uuid.uuid4().hex[:8]}",
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": response_text_normalized,  # Use normalized version
                            },
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": len(prompt.split()),
                        "completion_tokens": len(
                            response_text_normalized.split()
                        ),  # Use normalized version
                        "total_tokens": len(prompt.split())
                        + len(response_text_normalized.split()),  # Use normalized version
                    },
                }
            )

        except Exception as e:
            logger.error(f"Chat completions error: {e}", exc_info=True)
            return web.json_response(
                {"error": {"message": str(e), "type": "internal_error", "code": "internal_error"}},
                status=500,
            )

    async def _handle_models(self, request):
        """OpenAI-compatible models list endpoint."""
        return web.json_response(
            {
                "object": "list",
                "data": [
                    {
                        "id": self.model_name,
                        "object": "model",
                        "created": int(time.time()),
                        "owned_by": "organization-owner",
                        "permission": [],
                        "root": self.model_name,
                        "parent": None,
                    }
                ],
            }
        )

    # HTTP Handlers (only used if use_service=True)
    async def _handle_health(self, request):
        """Health check endpoint."""
        async with self._batch_lock:
            queue_size = len(self._pending_requests)

        return web.json_response(
            {
                "status": "healthy",
                "hostname": self.hostname,
                "initialized": self.is_initialized,
                "endpoint": f"http://{self.hostname}:{self.port}",
                "mode": "service",
                "batch_config": {
                    "max_batch_size": self.max_batch_size,
                    "max_batch_wait_ms": self.max_batch_wait_ms,
                    "pending_requests": queue_size,
                },
            }
        )

    async def _handle_generate(self, request):
        """Generate responses via HTTP."""
        try:
            data = await request.json()
            prompts = data.get("prompts", [])
            timeout = data.get("timeout", 300)

            if not prompts:
                return web.json_response(
                    {"status": "error", "message": "No prompts provided"}, status=400
                )

            start_time = time.time()
            results = await self.generate(prompts, timeout)
            end_time = time.time()

            return web.json_response(
                {
                    "status": "success",
                    "hostname": self.hostname,
                    "results": results,
                    "num_prompts": len(prompts),
                    "total_time": end_time - start_time,
                    "avg_time_per_prompt": (end_time - start_time) / len(prompts),
                }
            )

        except Exception as e:
            logger.error(f"Generation error: {e}", exc_info=True)
            return web.json_response(
                {"status": "error", "message": str(e), "hostname": self.hostname}, status=500
            )

    def get_endpoint(self):
        """Get the service endpoint URL Returns None if use_service=False."""
        if not self.use_service:
            logger.warning("Engine mode: No HTTP endpoint available")
            return None
        return f"http://{self.hostname}:{self.port}"

    async def __aenter__(self):
        """Async context manager entry."""
        await self.initialize()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.shutdown()

    # Serialization support
    def __getstate__(self):
        """Control pickling - exclude non-serializable objects"""
        state = self.__dict__.copy()
        # Remove non-serializable items
        state["inference_pipeline"] = None
        state["app"] = None
        state["runner"] = None
        state["site"] = None
        state["_batch_processor_task"] = None
        state["_start_task"] = None
        state["_teardown_task"] = None
        state["_pipeline_thread"] = None
        state["_pipeline_build"] = None  # holds a lock
        state["_error_of_cancelled_start"] = None
        state["_destroy_ended"] = None
        state["_pending_requests"] = []
        state["_batch_lock"] = None
        state["_new_request_event"] = None
        state["_response_queues"] = None  # holds an asyncio task and Dragon queues
        return state

    def __setstate__(self, state):
        """Control unpickling - restore state"""
        self.__dict__.update(state)
        # These will be lazily re-initialized if needed
        self._batch_lock = asyncio.Lock()
        self._new_request_event = asyncio.Event()
        self._response_queues = ResponseQueues(DragonQueue)

    # BaseBackend abstract methods
    def state(self) -> str:
        return "RUNNING" if self.is_initialized else "INITIALIZED"

    def task_state_cb(self, task: dict, state: str) -> None:
        if self._callback_func:
            self._callback_func(task, state)

    def get_task_states_map(self) -> Any:
        # The states are registered under this backend's name (see __init__).
        return StateMapper(self.name)

    def build_task(self, task: dict) -> None:
        pass

    async def cancel_task(self, uid: str) -> bool:
        # vLLM/Inference doesn't easily support cancellation of single queries
        return False
