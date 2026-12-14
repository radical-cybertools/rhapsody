"""Host-local synchronous task pools inside an existing Dragon runtime (experimental)."""

import importlib
import inspect
from contextlib import ExitStack
from contextlib import contextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any


def _dragon():
    from dragon.infrastructure.policy import Policy
    from dragon.native.machine import Node
    from dragon.native.machine import System
    from dragon.native.process import ProcessTemplate
    from dragon.native.process_group import ProcessGroup
    from dragon.native.queue import Queue

    return SimpleNamespace(
        Policy=Policy,
        Node=Node,
        System=System,
        ProcessTemplate=ProcessTemplate,
        ProcessGroup=ProcessGroup,
        Queue=Queue,
    )


def allocation_hosts():
    """Return the existing runtime's hosts in allocation order; launch no runtime."""
    d = _dragon()
    return tuple(d.Node(uid).hostname for uid in d.System().nodes)


def _resolve(task):
    if not isinstance(task, str):
        raise ValueError("task must be module:function")
    module, separator, name = task.partition(":")
    if not separator or not module or not name:
        raise ValueError("task must be module:function")
    target = importlib.import_module(module)
    for attr in name.split("."):
        target = getattr(target, attr)
    if not callable(target) or inspect.iscoroutinefunction(target):
        raise TypeError("task must name a synchronous callable")
    return target


def serve_tasks(task, queue):
    """Execute (keyword_arguments, reply_handle) requests until STOP.

    Task exceptions return an error dictionary. Reply delivery/worker failures are
    not retried. The task must be synchronous and must not reserve the error key
    in successful dictionary results. Tasks may continue after a client cancels.
    """
    target = _resolve(task)
    while True:
        request = queue.get()
        if request == "STOP":
            return
        kwargs, reply = request
        try:
            value = target(**kwargs)
        except Exception as exc:  # noqa: BLE001 -- deliver task failures to the requesting agent
            value = {"error": f"{type(exc).__name__}: {exc}"}
        reply.put(value)


@dataclass(frozen=True)
class TaskPools:
    """Live service handles; queues are owned by the pool context, not its clients."""

    hosts: tuple[str, ...]
    queues: dict[str, Any]


@contextmanager
def dragon_task_pools(task, workers_per_node=96):
    """Own one host-local request queue and worker pool per runtime node.

    One ProcessGroup spans all nodes. No storage, inference or runtime is created.
    Normal exit drains queued requests before STOP; exceptional exit closes workers.
    No task accounting, admission, deduplication or recovery is promised here.
    """
    if type(workers_per_node) is not int or workers_per_node < 1:
        raise ValueError("workers_per_node must be a positive integer")
    _resolve(task)  # Fail on a bad reference before creating any Dragon resources.
    d = _dragon()
    hosts = tuple(d.Node(uid).hostname for uid in d.System().nodes)
    if not hosts:
        raise ValueError("The Dragon runtime has no nodes")
    with ExitStack() as stack:
        queues, policies = {}, {}
        for host in hosts:
            policy = d.Policy(placement=d.Policy.Placement.HOST_NAME, host_name=host)
            queue = d.Queue(policy=policy)
            stack.callback(queue.destroy)
            queues[host], policies[host] = queue, policy
        pool = d.ProcessGroup()
        successful = started = False

        def shutdown():
            try:
                if successful and started:
                    for queue in queues.values():
                        for _ in range(workers_per_node):
                            queue.put("STOP", timeout=5)
                    try:
                        pool.join(timeout=30)
                    except TimeoutError:
                        pool.stop(patience=5)
            finally:
                pool.close(patience=5)

        stack.callback(shutdown)
        for host, queue in queues.items():
            pool.add_process(
                nproc=workers_per_node,
                template=d.ProcessTemplate(
                    target=serve_tasks, args=(task, queue), policy=policies[host]
                ),
            )
        pool.init()
        pool.start()
        started = True
        yield TaskPools(hosts, queues)
        successful = True
