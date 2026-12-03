"""DragonAgentBackend under the Dragon runtime: real Batch, real agent sessions, fake model.

The agents run Dragon's own ``agent_session`` in Batch generator sessions, with the default model
client (Dragon's ``DragonQueueLLMProxy``). Their model calls go to the input queue of a real
``DragonVllmInferenceBackend`` in dynamic-batching mode, which is never initialised, so no vLLM
runs. A fake pipeline (``fake_agent_pipeline.serve``, a Dragon process) answers that queue and
rejects any request whose shape differs from what the proxy sends, so a protocol change fails the
turns loudly.

Run under the Dragon launcher, with this directory on ``PYTHONPATH``: the Batch managers and the
pipeline process import ``fake_agent_pipeline`` by name::

    PYTHONPATH=$PWD/src:$PWD/tests/integration dragon python -m pytest \\
        tests/integration/test_dragon_agents_runtime.py -m dragon

Skipped without ``dragon.ai.agent.batch`` (Dragon's lux-integration line) and outside the Dragon
launcher, so CI (PyPI Dragon, plain pytest) skips it. Each test bounds its own time
(``RHAPSODY_AGENTS_IT_TIMEOUT``, default 180 s) and dumps every thread's stack when it runs over.
"""

import asyncio
import contextlib
import faulthandler
import importlib.util
import os
import queue
import sys
import time
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.dragon

pytest.importorskip(
    "dragon.ai.agent.batch", reason="needs Dragon's agent package (dragon.ai.agent.batch)"
)

import dragon  # noqa: E402

if not getattr(dragon, "in_dragon", lambda: False)():
    pytest.skip(
        "runs only under the Dragon launcher (dragon python -m pytest ...)",
        allow_module_level=True,
    )

import fake_agent_pipeline as fake  # noqa: E402

from rhapsody.api import AITask  # noqa: E402
from rhapsody.api import ComputeTask  # noqa: E402
from rhapsody.api import Session  # noqa: E402
from rhapsody.api.errors import TaskExecutionError  # noqa: E402
from rhapsody.backends.agents._experimental import ModelClientConfig  # noqa: E402
from rhapsody.backends.agents.config import AgentSpec  # noqa: E402
from rhapsody.backends.agents.config import TurnResult  # noqa: E402
from rhapsody.backends.agents.dragon import AgentState  # noqa: E402
from rhapsody.backends.agents.dragon import DragonAgentBackend  # noqa: E402
from rhapsody.backends.agents.dragon import DragonAgentOptions  # noqa: E402
from rhapsody.backends.agents.dragon import RuntimeOptions  # noqa: E402
from rhapsody.backends.execution.dragon import DragonExecutionBackend  # noqa: E402

TEST_TIMEOUT = float(os.environ.get("RHAPSODY_AGENTS_IT_TIMEOUT", "180"))
TURN_TIMEOUT = 60.0  # AgentSpec.turn_timeout: a turn stuck in Dragon ends with an error
LEFTOVER_TIMEOUT = 30.0  # seconds processes and /dev/shm entries may take to go after a close
PIPELINE_STOP_TIMEOUT = 30.0
WORKERS_PER_NODE = 4
FAKES_DIR = os.path.dirname(os.path.abspath(__file__))


# ============================================================================
# Helpers
# ============================================================================


async def bounded(coro, what: str, timeout: float = TEST_TIMEOUT):
    """Run ``coro``; past ``timeout``, dump every thread's stack and fail with a message.

    ``asyncio.wait`` instead of ``wait_for``: a hung Dragon call must not also hang the
    cancellation.
    """
    task = asyncio.ensure_future(coro)
    done, _ = await asyncio.wait({task}, timeout=timeout)
    if task in done:
        return task.result()
    print(
        f"\n### {what}: still running after {timeout} s; stacks of every thread:", file=sys.stderr
    )
    sys.stderr.flush()
    try:
        faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
    except (AttributeError, ValueError, OSError):  # a captured stderr without a file descriptor
        faulthandler.dump_traceback(file=sys.__stderr__, all_threads=True)
    task.cancel()
    pytest.fail(f"{what} did not finish within {timeout} s (thread stacks are in stderr)")


def agent_spec(agent_id: str, queues: dict, runtime=None) -> AgentSpec:
    """RHAPSODY's spec; the backend maps it to Dragon's ``AgentSpec`` when the agent starts."""
    if runtime is None:
        runtime = RuntimeOptions(max_concurrent_llm_requests=8)
    options = DragonAgentOptions(inference_queues=queues, runtime=runtime)
    return AgentSpec(agent_id=agent_id, turn_timeout=TURN_TIMEOUT, options=options)


async def start_all(agents: DragonAgentBackend, specs: list[AgentSpec]) -> None:
    """Start the agents; every one must start."""
    failed = await agents.start_agents(specs)
    assert failed == {}, f"agents did not start: {failed}"


def turn(uid: str, agent_id: str, prompt: str | None = None) -> AITask:
    return AITask(prompt=prompt or f"question {uid}", uid=uid, backend="agents", agent_id=agent_id)


def expected_usage(messages: int) -> dict:
    """The usage of a turn that made one successful model call on ``messages`` messages."""
    return {
        "prompt_tokens": fake.PROMPT_TOKENS_PER_MESSAGE * messages,
        "output_tokens": fake.OUTPUT_TOKENS,
        "cached_prompt_tokens": fake.CACHED_PROMPT_TOKENS,
        "model_calls": 1,
        "partial": False,
    }


async def settle(futures: list) -> None:
    """Wait for every future; failures stay on the tasks (``state``, ``exception``)."""
    await asyncio.gather(*futures, return_exceptions=True)


def assert_done(task) -> None:
    assert task["state"] == "DONE", f"{task['uid']}: {task['state']}: {task.get('exception')!r}"


def assert_failed(task, *texts: str) -> None:
    assert task["state"] == "FAILED", f"{task['uid']} ended {task['state']}, expected FAILED"
    error = task["exception"]
    assert isinstance(error, TaskExecutionError), repr(error)
    for text in texts:
        assert text in str(error), f"{task['uid']}: {text!r} not in {str(error)!r}"


def check_turn_answer(task, number: int) -> None:
    """Turn ``number`` (0-based) of an agent whose earlier turns all succeeded."""
    assert_done(task)
    messages = 2 * number + 1  # every earlier question and answer, plus this question
    result = task["return_value"]
    assert isinstance(result, TurnResult), type(result)
    assert (result.turn, result.error) == (number, None)
    assert task["response"] == result.answer == f"answer:{task['prompt']}|users={number + 1}"
    assert task["usage"] == expected_usage(messages)


def _cgroup(pid) -> str | None:
    try:
        with open(f"/proc/{pid}/cgroup") as f:
            return f.read()
    except OSError:
        return None


def our_processes() -> dict[int, str]:
    """Live (not zombie) processes of this user in this process's cgroup: pid -> command line."""
    uid, mine = str(os.getuid()), _cgroup("self")
    found = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/status") as f:
                fields = dict(line.split(":", 1) for line in f if ":" in line)
            if fields["Uid"].split()[0] != uid or fields["State"].strip().startswith("Z"):
                continue
            if mine is not None and _cgroup(entry) != mine:
                continue
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                found[int(entry)] = f.read().replace(b"\0", b" ").decode(errors="replace").strip()
        except (OSError, KeyError, IndexError):
            continue
    return found


def our_shm() -> set[str]:
    """Names of this user's entries in /dev/shm."""
    names = set()
    for name in os.listdir("/dev/shm"):
        try:
            if os.stat(os.path.join("/dev/shm", name)).st_uid == os.getuid():
                names.add(name)
        except OSError:
            continue
    return names


async def leftovers(procs_before: dict, shm_before: set) -> tuple[dict, set]:
    """Processes and /dev/shm entries made since the snapshot that are still there after
    ``LEFTOVER_TIMEOUT`` (empty when everything went)."""
    deadline = time.monotonic() + LEFTOVER_TIMEOUT
    while True:
        procs = {p: c for p, c in our_processes().items() if p not in procs_before}
        shm = our_shm() - shm_before
        if (not procs and not shm) or time.monotonic() > deadline:
            return procs, shm
        await asyncio.sleep(0.5)


class Pipeline:
    """The fake pipeline process on a real dynamic-mode inference backend's input queue."""

    def __init__(self) -> None:
        from dragon.native.process import Process
        from dragon.native.queue import Queue

        from rhapsody.backends.ai.config import BatchingConfig
        from rhapsody.backends.ai.config import ModelConfig
        from rhapsody.backends.ai.vllm import DragonVllmInferenceBackend

        # Never awaited: no vLLM. Only its input_queue() is used, as the agent backend uses it.
        self.llm = DragonVllmInferenceBackend(
            model=ModelConfig(model_name="fake-model", hf_token="unused", tp_size=1),
            batching=BatchingConfig(enabled=True, batch_type="dynamic"),
            use_service=False,
            name="llm",
        )
        self.queue = self.llm.input_queue()
        self._done = Queue()
        self._process = Process(target=fake.serve, args=(self.queue, self._done))
        self._process.start()

    def stop(self) -> dict | None:
        """Stop the process; return its report, or None if it gave none."""
        self.queue.put(fake.STOP)
        try:
            report = self._done.get(timeout=PIPELINE_STOP_TIMEOUT)
        except queue.Empty:
            report = None
        self._process.join(timeout=PIPELINE_STOP_TIMEOUT)
        if self._process.is_alive:  # a property on dragon.native.process.Process
            self._process.kill()
        self._done.destroy()
        self.queue.destroy()
        return report


@pytest.fixture(autouse=True)
def _fakes_importable_by_dragon_processes():
    paths = [os.path.abspath(p) for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if FAKES_DIR not in paths:
        pytest.fail(
            f"put {FAKES_DIR} on PYTHONPATH before starting the Dragon launcher: the Batch "
            "managers and the fake pipeline import fake_agent_pipeline by name"
        )


@pytest.fixture
def pipeline():
    """A running fake pipeline; on teardown, it must have rejected no request."""
    fake_pipeline = Pipeline()
    yield fake_pipeline
    report = fake_pipeline.stop()
    assert report is not None, "the fake pipeline did not report when stopped"
    assert report["rejected"] == [], f"requests of an unexpected shape: {report['rejected']}"


@contextlib.asynccontextmanager
async def running(pipeline, *, separate: bool = False, model_client=None):
    """``hpc`` (+ ``hpc-agents`` if ``separate``) and ``agents`` on it, in one Session.

    On exit every backend is shut down, the agent backend first; a test may have shut them down
    already (shutdown is idempotent).
    """
    batch_kwargs = {"num_nodes": 1, "workers_per_node": WORKERS_PER_NODE}
    backends = []
    try:
        hpc = await DragonExecutionBackend(batch_kwargs=dict(batch_kwargs), name="hpc")
        backends.append(hpc)
        owner = hpc
        if separate:
            owner = await DragonExecutionBackend(batch_kwargs=dict(batch_kwargs), name="hpc-agents")
            backends.append(owner)
        agents = await DragonAgentBackend(
            "agents",
            execution_backend=owner,
            inference_backend=pipeline.llm if model_client is None else None,
            model_client=model_client,
        )
        backends.append(agents)
        yield SimpleNamespace(
            hpc=hpc,
            owner=owner,
            agents=agents,
            session=Session(backends=list(backends)),
        )
    finally:
        for backend in reversed(backends):
            await backend.shutdown()


# ============================================================================
# I1: default client, end to end
# ============================================================================


async def test_default_client_turns_end_to_end(pipeline):
    """4 agents x 3 turns, submitted at once: answers in order, TurnResult and usage set."""

    async def body():
        async with running(pipeline) as env:
            ids = [f"i1-{i}" for i in range(4)]
            await start_all(env.agents, [agent_spec(i, env.agents.inference_queues()) for i in ids])
            assert env.agents.agents == dict.fromkeys(ids, AgentState.ALIVE)

            turns = {(i, n): turn(f"{i}-t{n}", i) for i in ids for n in range(3)}
            await settle(await env.session.submit_tasks(list(turns.values())))

            for (_, number), task in turns.items():
                check_turn_answer(task, number)

    await bounded(body(), "I1 default client end to end")


# ============================================================================
# I3: agents beside compute tasks and jobs, on one Batch or on their own
# ============================================================================


@pytest.mark.parametrize("layout", ["shared", "separate"])
async def test_compute_job_and_turns_run_together(pipeline, layout):
    """A function task, a 2-rank Batch job and agent turns, all in flight at once.

    ``shared``: the agents use ``hpc``'s Batch. ``separate``: they use ``hpc-agents``; shutting
    ``hpc`` down then leaves them running.
    """

    async def body():
        async with running(pipeline, separate=layout == "separate") as env:
            ids = [f"i3-{layout}-{i}" for i in range(2)]
            await start_all(env.agents, [agent_spec(i, env.agents.inference_queues()) for i in ids])

            compute = ComputeTask(function=fake.square, args=(7,), backend="hpc")
            job = ComputeTask(
                executable="/bin/hostname",
                backend="hpc",
                task_backend_specific_kwargs={
                    "process_templates": [(2, {})],
                    "pmi": "none",  # not MPI processes: no PMI needed
                    "timeout": 120,
                },
            )
            turns = {(i, n): turn(f"{i}-t{n}", i) for i in ids for n in range(2)}
            await settle(await env.session.submit_tasks([compute, job, *turns.values()]))

            assert_done(compute)
            assert compute["return_value"] == 49
            assert_done(job)
            assert job["exit_code"] == 0
            for (_, number), task in turns.items():
                check_turn_answer(task, number)

            if layout == "separate":
                await env.hpc.shutdown()
                assert env.agents.state() == "running"
                after = turn(f"{ids[0]}-t2", ids[0])
                await settle(await env.session.submit_tasks([after]))
                check_turn_answer(after, 2)

    await bounded(body(), f"I3 compute, job and turns ({layout})")


@pytest.mark.skipif(
    importlib.util.find_spec("mpi4py") is None,
    reason="mpi4py is not installed here, so no real MPI job can run; the 2-rank Batch job "
    "beside agent turns runs in test_compute_job_and_turns_run_together",
)
@pytest.mark.parametrize("layout", ["shared", "separate"])
async def test_mpi_job_beside_agent_turns(pipeline, layout):
    """A 2-rank mpi4py allreduce on ``hpc`` while agents take turns.

    The PMI comes from ``RHAPSODY_TEST_MPI_PMI`` (default ``pmix``, Open MPI).
    """

    async def body():
        async with running(pipeline, separate=layout == "separate") as env:
            agent_id = f"i3-mpi-{layout}"
            await start_all(env.agents, [agent_spec(agent_id, env.agents.inference_queues())])
            mpi = ComputeTask(
                function=fake.mpi_allreduce_size,
                args=(3,),
                backend="hpc",
                task_backend_specific_kwargs={
                    "process_templates": [(2, {})],
                    "pmi": os.environ.get("RHAPSODY_TEST_MPI_PMI", "pmix"),
                    "timeout": 120,
                },
            )
            turns = [turn(f"{agent_id}-t{n}", agent_id) for n in range(2)]
            await settle(await env.session.submit_tasks([mpi, *turns]))

            assert_done(mpi)
            assert mpi["return_value"] == {"size": 2, "total": 6}
            for number, task in enumerate(turns):
                check_turn_answer(task, number)

    await bounded(body(), f"I3 MPI job beside agent turns ({layout})")


# ============================================================================
# I4: clean close, in both orders
# ============================================================================


@pytest.mark.parametrize("order", ["agents_first", "execution_first"])
async def test_close_ends_every_turn_and_leaves_nothing(pipeline, order):
    """Close with a turn in the model and two queued per agent, in either order.

    ``execution_first`` shuts ``hpc`` down, which must shut its dependent agent backend down first.
    The turn in the model ends DONE (it answers within ``stop_timeout``), the queued ones FAILED
    ("agent stopped"); afterwards no new process or /dev/shm entry of ours is left.
    """

    async def body():
        procs_before, shm_before = our_processes(), our_shm()
        async with running(pipeline) as env:
            ids = [f"i4-{order}-{i}" for i in range(3)]
            await start_all(env.agents, [agent_spec(i, env.agents.inference_queues()) for i in ids])
            slow = {i: turn(f"{i}-t0", i, f"{fake.SLOW_MARK} first question of {i}") for i in ids}
            queued = [turn(f"{i}-t{n}", i) for i in ids for n in (1, 2)]
            futures = await env.session.submit_tasks([*slow.values(), *queued])

            if order == "agents_first":
                await env.agents.shutdown()
                await env.hpc.shutdown()
            else:
                await env.hpc.shutdown()
                assert env.agents.state() == "shutdown", "hpc.shutdown() left its dependent up"

            assert env.agents.state() == "shutdown"
            assert all(f.done() for f in futures), "a turn had not ended when shutdown returned"
            for task in slow.values():
                assert_done(task)
            for task in queued:
                assert_failed(task, "agent stopped")

        procs, shm = await leftovers(procs_before, shm_before)
        assert not procs, f"processes left after the close: {procs}"
        assert not shm, f"/dev/shm entries left after the close: {sorted(shm)}"

    await bounded(body(), f"I4 close ({order})")


# ============================================================================
# I5: a failed model call fails only its turn
# ============================================================================


async def test_failed_model_call_fails_only_its_turn(pipeline):
    """The pipeline answers turn 0 with an error; turn 1, queued behind it, succeeds."""

    async def body():
        async with running(pipeline) as env:
            agent_id = "i5-0"
            await start_all(env.agents, [agent_spec(agent_id, env.agents.inference_queues())])
            failing = turn(f"{agent_id}-t0", agent_id, f"{fake.FAIL_MARK} first question")
            following = turn(f"{agent_id}-t1", agent_id, "second question")
            await settle(await env.session.submit_tasks([failing, following]))

            assert_failed(failing, "model call failed")
            result = failing["return_value"]
            assert isinstance(result, TurnResult) and result.turn == 0
            assert result.answer is None and "model call failed" in result.error
            assert failing["usage"]["model_calls"] == 1 and failing["usage"]["partial"] is True
            assert env.agents.agent_state(agent_id) is AgentState.ALIVE

            # Dragon drops the failed input, so the next turn sees one user message.
            assert_done(following)
            assert following["return_value"].turn == 1
            assert following["response"] == "answer:second question|users=1"
            assert following["usage"] == expected_usage(1)

    await bounded(body(), "I5 failed model call")


# ============================================================================
# I7: start failures are reported per agent
# ============================================================================


async def test_start_failures_reported_per_agent_others_start(pipeline):
    """In one start_agents call, a spec missing a Batch host and a spec whose session fails while
    starting in Dragon are reported; the other three start and take turns.

    A backend whose client factory cannot be loaded reports every agent, and does not raise.
    """

    async def body():
        async with running(pipeline) as env:
            agents, queues = env.agents, env.agents.inference_queues()
            good = [f"i7-ok-{i}" for i in range(3)]
            specs = [
                agent_spec(good[0], queues),
                agent_spec("i7-no-host", {"not-a-batch-host": pipeline.queue}),
                agent_spec(good[1], queues),
                agent_spec("i7-unusable", queues, runtime=fake.UnusableRuntimeOptions()),
                agent_spec(good[2], queues),
            ]
            failed = await agents.start_agents(specs)

            assert set(failed) == {"i7-no-host", "i7-unusable"}, failed
            assert isinstance(failed["i7-no-host"], LookupError)
            assert agents.agent_state("i7-no-host") is None
            unusable = f"{type(failed['i7-unusable']).__name__}: {failed['i7-unusable']}"
            assert "UnusableRuntimeOptions" in unusable or "unusable runtime" in unusable
            assert agents.agent_state("i7-unusable") is AgentState.DEAD
            assert all(agents.agent_state(i) is AgentState.ALIVE for i in good)

            turns = [turn(f"{i}-t0", i) for i in good]
            await settle(await env.session.submit_tasks(turns))
            for task in turns:
                check_turn_answer(task, 0)

            bad = await DragonAgentBackend(
                "agents-bad-factory",
                execution_backend=env.hpc,
                model_client=ModelClientConfig(factory="fake_agent_pipeline:no_such_factory"),
            )
            try:
                ids = ["i7-bad-factory-0", "i7-bad-factory-1"]
                failed = await bad.start_agents(
                    [agent_spec(i, bad.inference_queues()) for i in ids]
                )
                assert set(failed) == set(ids), failed
                assert all("no_such_factory" in str(error) for error in failed.values()), failed
                assert bad.agents == dict.fromkeys(ids, AgentState.DEAD)
            finally:
                await bad.shutdown()

    await bounded(body(), "I7 start failures")


# ============================================================================
# I8: a generator exception during a turn ends the agent
# ============================================================================


async def test_generator_exception_fails_turn_and_queue_agent_dead(pipeline):
    """The model client raises a BaseException in turn 1, which Dragon's agent session does not
    catch, so the agent's generator ends mid-turn: turn 1 and turns 2-3 queued behind it end FAILED
    with the cause, the agent is DEAD, and another agent of the backend goes on."""

    async def body():
        client = ModelClientConfig(factory="fake_agent_pipeline:fatal_on_mark_client")
        async with running(pipeline, model_client=client) as env:
            agents = env.agents
            # Not the default client, so inference_queues() would give placeholders; this client
            # wraps the default one and needs the pipeline's queue.
            queues = dict.fromkeys(agents.hosts, pipeline.queue)
            dies, lives = "i8-dies", "i8-lives"
            await start_all(agents, [agent_spec(dies, queues), agent_spec(lives, queues)])

            first = turn(f"{dies}-t0", dies)
            fatal = turn(f"{dies}-t1", dies, f"{fake.FATAL_MARK} second question")
            queued = [turn(f"{dies}-t{n}", dies) for n in (2, 3)]
            await settle(await env.session.submit_tasks([first, fatal, *queued]))

            check_turn_answer(first, 0)
            for task in (fatal, *queued):
                assert_failed(task, f"agent '{dies}' session ended", "FatalClientError")
            assert agents.agent_state(dies) is AgentState.DEAD

            late = turn(f"{dies}-t4", dies)
            other = turn(f"{lives}-t0", lives)
            await settle(await env.session.submit_tasks([late, other]))
            assert_failed(late, f"agent '{dies}' is dead")
            check_turn_answer(other, 0)

    await bounded(body(), "I8 generator exception")
