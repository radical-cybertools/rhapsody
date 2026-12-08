"""J3 (I6): DragonBatchAgentBackend at scale, on a Batch over two nodes, with Dragon's model client.

``RHAPSODY_AGENTS_SCALE_N`` agents (default 1000) take ``RHAPSODY_AGENTS_SCALE_TURNS`` turns each
(default 3), all submitted at once, on one Batch that spans two nodes. The agents use Dragon's
default model client, its queue proxy, as in I1. One fake pipeline (``fake_agent_pipeline.serve``)
answers for every host: ``inference_queues()`` maps every Batch host to the input queue of one
dynamic-mode inference backend, and a Dragon queue can be reached from any node, so the agents on
the second node send their calls across nodes. The pipeline tells the nodes apart by the node of
each sender's reply queue.

The test checks that every turn ends, once, DONE and in order per agent; that the pipeline answered
one model call per turn (Dragon's turn results carry no token counts, so the turns' assistant
messages count the calls); that the agents ran on both nodes; that the client's RSS stays bounded;
and that nothing is left behind on either node. Times, rates, RSS and placement go to the JSON file
``RHAPSODY_AGENTS_SCALE_METRICS`` (default ``agents_scale_metrics.json`` in the working directory),
under ``default``.

Run under the Dragon launcher on two nodes, with this directory on ``PYTHONPATH``::

    PYTHONPATH=$PWD/src:$PWD/tests/integration dragon -t tcp --network-prefix "$PREFIX" -N 2 \\
        python -m pytest tests/integration/test_dragon_batch_agents_scale.py -m dragon

Skipped without ``dragon.ai.agent.batch``, outside the Dragon launcher, and on fewer than two
nodes. Each test is bounded by ``RHAPSODY_AGENTS_SCALE_TIMEOUT`` (default 1080 s).
"""

import asyncio
import json
import os
import time
from collections import Counter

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

from dragon.native.machine import Node  # noqa: E402
from dragon.native.machine import System  # noqa: E402
from dragon.native.machine import current  # noqa: E402

NUM_NODES = 2
ALLOCATION_HOSTS = sorted(Node(h_uid).hostname for h_uid in System().nodes)

if len(ALLOCATION_HOSTS) < NUM_NODES:
    pytest.skip(
        f"needs a Dragon runtime on {NUM_NODES} nodes (dragon -N {NUM_NODES}); this one has "
        f"{len(ALLOCATION_HOSTS)}",
        allow_module_level=True,
    )

import fake_agent_pipeline as fake  # noqa: E402
from test_dragon_batch_agents_runtime import LEFTOVER_TIMEOUT  # noqa: E402
from test_dragon_batch_agents_runtime import Pipeline  # noqa: E402
from test_dragon_batch_agents_runtime import _fakes_importable_by_dragon_processes  # noqa: E402
from test_dragon_batch_agents_runtime import bounded  # noqa: E402
from test_dragon_batch_agents_runtime import check_turn_answer  # noqa: E402
from test_dragon_batch_agents_runtime import leftovers  # noqa: E402
from test_dragon_batch_agents_runtime import our_processes  # noqa: E402
from test_dragon_batch_agents_runtime import our_shm  # noqa: E402
from test_dragon_batch_agents_runtime import running  # noqa: E402
from test_dragon_batch_agents_runtime import settle  # noqa: E402
from test_dragon_batch_agents_runtime import turn  # noqa: E402

from rhapsody.backends.agents.config import AgentSpec  # noqa: E402
from rhapsody.backends.agents.dragon import DragonAgentOptions  # noqa: E402

N_AGENTS = int(os.environ.get("RHAPSODY_AGENTS_SCALE_N", "1000"))
N_TURNS = int(os.environ.get("RHAPSODY_AGENTS_SCALE_TURNS", "3"))
SCALE_TIMEOUT = float(os.environ.get("RHAPSODY_AGENTS_SCALE_TIMEOUT", "1080"))
RSS_GROWTH_LIMIT_MB = float(os.environ.get("RHAPSODY_AGENTS_SCALE_RSS_MB", "1024"))
METRICS_PATH = os.environ.get("RHAPSODY_AGENTS_SCALE_METRICS", "agents_scale_metrics.json")
SCALE_TURN_TIMEOUT = 300.0  # AgentSpec.turn_timeout; Dragon counts it from when the turn runs
STOP_TIMEOUT = 300.0  # running turns may take this long at stop_agents(); none should be left
PROBE_TIMEOUT = 60.0  # seconds a snapshot of another node may take
TERMINAL = {"DONE", "FAILED", "CANCELED"}
CASES = pytest.mark.parametrize(
    ("n_agents", "n_turns"), [(N_AGENTS, N_TURNS)], ids=[f"{N_AGENTS}x{N_TURNS}"]
)


# ============================================================================
# Helpers
# ============================================================================


def rss_mb() -> dict:
    """This process's resident memory now (``rss``) and at its peak (``hwm``), in MiB."""
    fields = {}
    with open("/proc/self/status") as f:
        for line in f:
            name, _, value = line.partition(":")
            if name in ("VmRSS", "VmHWM"):
                fields[name] = int(value.split()[0]) / 1024  # kB
    return {"rss": round(fields["VmRSS"], 1), "hwm": round(fields["VmHWM"], 1)}


def scale_spec(agent_id: str, queues: dict) -> AgentSpec:
    """An agent with Dragon's default ``RuntimeOptions`` (512 turns and 512 model calls in flight
    per process), which every agent of a process shares."""
    options = DragonAgentOptions(inference_queues=queues)
    return AgentSpec(agent_id=agent_id, turn_timeout=SCALE_TURN_TIMEOUT, options=options)


def count_terminal_reports(backend) -> Counter:
    """Count, per uid, the terminal states ``backend`` reports from now on."""
    ended: Counter = Counter()
    inner = backend._callback_func  # the Session's state manager, set by Session(backends=...)

    def callback(task, state):
        if state in TERMINAL:
            ended[task["uid"]] += 1
        inner(task, state)

    backend.register_callback(callback)
    return ended


def not_done(tasks, limit: int = 5) -> list[str]:
    """The first ``limit`` turns that did not end DONE, with their state and error."""
    found = []
    for task in tasks:
        if task["state"] != "DONE":
            found.append(f"{task['uid']}: {task['state']}: {task.get('exception')!r}")
            if len(found) == limit:
                break
    return found


def model_calls(tasks) -> int:
    """The turns' model calls: each call of an agent without tools adds one assistant message to its
    turn's ``new_messages``."""
    return sum(
        sum(message.get("role") == "assistant" for message in task["return_value"].new_messages)
        for task in tasks
    )


def probe_node(host: str) -> dict:
    """:func:`fake_agent_pipeline.node_snapshot` of ``host``, run there as a Dragon process."""
    from dragon.infrastructure.policy import Policy
    from dragon.native.process import Process
    from dragon.native.queue import Queue

    out = Queue()
    policy = Policy(placement=Policy.Placement.HOST_NAME, host_name=host)
    process = Process(target=fake.node_snapshot, args=(out,), policy=policy)
    process.start()
    try:
        return out.get(timeout=PROBE_TIMEOUT)
    finally:
        process.join(timeout=PROBE_TIMEOUT)
        if process.is_alive:  # a property on dragon.native.process.Process
            process.kill()
        out.destroy()


async def node_snapshots(hosts: list[str]) -> dict[str, dict]:
    return {host: await asyncio.to_thread(probe_node, host) for host in hosts}


async def remote_leftovers(before: dict[str, dict]) -> dict[str, dict]:
    """Per other node, processes and /dev/shm entries made since ``before`` and still there after
    ``LEFTOVER_TIMEOUT`` (empty when everything went)."""
    deadline = time.monotonic() + LEFTOVER_TIMEOUT
    while True:
        left = {}
        for host, old in before.items():
            now = await asyncio.to_thread(probe_node, host)
            old_pids = {pid for pid, _ in old["procs"]}
            procs = {pid: cmd for pid, cmd in now["procs"] if pid not in old_pids}
            shm = sorted(set(now["shm"]) - set(old["shm"]))
            if procs or shm:
                left[host] = {"procs": procs, "shm": shm}
        if not left or time.monotonic() > deadline:
            return left
        await asyncio.sleep(1.0)


def write_metrics(entry: dict) -> None:
    """Merge ``entry`` into the metrics file, under its client path."""
    try:
        with open(METRICS_PATH) as f:
            data = json.load(f)
    except (OSError, ValueError):
        data = {}
    data[entry["client"]] = entry
    with open(METRICS_PATH, "w") as f:
        json.dump(data, f, indent=2, sort_keys=True, default=repr)


# ============================================================================
# The run
# ============================================================================


async def run_scale(n_agents: int, n_turns: int, metrics: dict) -> None:
    """Run ``n_agents`` x ``n_turns`` with Dragon's default model client and one fake pipeline.

    Fills ``metrics`` as it goes, so a failed run still reports how far it got.
    """
    seconds, rss = metrics["seconds"], metrics["rss_mb"]
    rss["test_start"] = rss_mb()
    pipeline = Pipeline()
    local_host = current().hostname
    try:
        procs_before, shm_before = our_processes(), our_shm()
        remote_before = await node_snapshots([h for h in ALLOCATION_HOSTS if h != local_host])

        t0 = time.monotonic()
        async with running(pipeline, num_nodes=NUM_NODES, stop_timeout=STOP_TIMEOUT) as env:
            seconds["backends_up"] = time.monotonic() - t0
            rss["backends_up"] = rss_mb()
            agents = env.agents
            hosts = list(agents.hosts)
            metrics["batch_hosts"] = hosts
            assert len(hosts) == NUM_NODES, f"the Batch spans {hosts}, not {NUM_NODES} hosts"
            ended = count_terminal_reports(agents)
            queues = agents.inference_queues()
            assert sorted(queues) == hosts and all(q is not None for q in queues.values())

            ids = [f"j3-{i:05d}" for i in range(n_agents)]
            t = time.monotonic()
            failed = await agents.start_agents([scale_spec(i, queues) for i in ids])
            seconds["start"] = time.monotonic() - t
            rss["agents_started"] = rss_mb()
            metrics["agents_failed_to_start"] = len(failed)
            assert failed == {}, (
                f"{len(failed)} agents did not start, e.g. {list(failed.items())[:3]}"
            )

            # Turn-major: every agent's turn k is submitted before any agent's turn k + 1.
            turns = {(a, k): turn(f"{a}-t{k}", a) for k in range(n_turns) for a in ids}
            t = time.monotonic()
            await settle(await env.session.submit_tasks(list(turns.values())))
            seconds["turns"] = time.monotonic() - t
            rss["turns_done"] = rss_mb()

            uids = [task["uid"] for task in turns.values()]
            states = Counter(task["state"] for task in turns.values())
            metrics["states"] = dict(states)
            metrics["completions"] = {
                "submitted": len(uids),
                "terminal_reports": sum(ended.values()),
                "duplicates": sorted(u for u, n in ended.items() if n > 1)[:10],
                "missing": sorted(set(uids) - set(ended))[:10],
                "unknown": sorted(set(ended) - set(uids))[:10],
            }
            assert set(states) <= TERMINAL, f"turns not ended: {states}"
            assert len(set(uids)) == len(uids)
            assert set(ended) == set(uids), metrics["completions"]
            assert sum(ended.values()) == len(uids), metrics["completions"]
            bad = not_done(turns.values())
            assert not bad, f"{len(uids) - states['DONE']} turns not DONE, e.g. {bad}"
            for (_, number), task in turns.items():
                check_turn_answer(task, number)  # answer, TurnResult.turn and no usage, in order

            calls = model_calls(turns.values())
            metrics["model_calls"] = calls
            assert calls == len(uids), f"{calls} model calls for {len(uids)} turns"

            t = time.monotonic()
            not_closed = await agents.stop_agents(timeout=STOP_TIMEOUT)
            seconds["stop"] = time.monotonic() - t
            assert not_closed == {}, f"{len(not_closed)} sessions not closed"
            rss["stopped"] = rss_mb()
            t_teardown = time.monotonic()
        seconds["teardown"] = time.monotonic() - t_teardown
        rss["torn_down"] = rss_mb()

        growth = max(rss["turns_done"]["rss"], rss["stopped"]["rss"]) - rss["backends_up"]["rss"]
        metrics["rss_growth_mb"] = round(growth, 1)
        metrics["agents_per_s"] = round(n_agents / seconds["start"], 2)
        metrics["turns_per_s"] = round(len(uids) / seconds["turns"], 2)

        report, pipeline = pipeline.stop(), None
        assert report is not None, "the fake pipeline did not report when stopped"
        check_pipeline_report(report, calls, ids, metrics)

        assert growth < RSS_GROWTH_LIMIT_MB, (
            f"client RSS grew {growth:.0f} MiB over the run (limit {RSS_GROWTH_LIMIT_MB:.0f})"
        )

        procs, shm = await leftovers(procs_before, shm_before)
        remote = await remote_leftovers(remote_before)
        metrics["leftovers"] = {
            local_host: {"procs": procs, "shm": sorted(shm)},
            **remote,
        }
        assert not procs, f"processes left on {local_host}: {procs}"
        assert not shm, f"/dev/shm entries left on {local_host}: {sorted(shm)}"
        assert not remote, f"left on the other node(s): {remote}"
    finally:
        if pipeline is not None:
            pipeline.stop()


def check_pipeline_report(report: dict, calls: int, ids: list[str], metrics: dict) -> None:
    """The fake pipeline answered each of the turns' ``calls`` model calls, and saw both nodes."""
    metrics["fake_counts"] = {"handled": report["handled"], "usage": report["usage"]}
    assert report["rejected"] == [], f"requests of an unexpected shape: {report['rejected'][:5]}"
    assert report["handled"] == calls
    nodes = {a: report["first_prompt_nodes"].get(f"question {a}-t0") for a in ids}
    observable = all(node is not None for node in nodes.values())
    per_node = Counter(str(node) for node in nodes.values())
    metrics["placement"] = {
        "observable": observable,
        "by": "Dragon node index of the agent's reply queue, at its first model call",
        "agents_per_node": dict(per_node),
    }
    if observable:
        assert len(per_node) == NUM_NODES, f"agents ran on nodes {dict(per_node)} only"


def new_metrics(client: str, n_agents: int, n_turns: int) -> dict:
    return {
        "client": client,
        "agents": n_agents,
        "turns_per_agent": n_turns,
        "allocation_hosts": ALLOCATION_HOSTS,
        "seconds": {},
        "rss_mb": {},
        "ok": False,
    }


# ============================================================================
# I6: N agents x T turns over two nodes
# ============================================================================


@CASES
async def test_scale_default_client(n_agents, n_turns):
    """N agents x T turns over two nodes with Dragon's proxy client and one fake pipeline."""
    metrics = new_metrics("default", n_agents, n_turns)
    try:
        await bounded(
            run_scale(n_agents, n_turns, metrics), "J3 default client at scale", SCALE_TIMEOUT
        )
        metrics["ok"] = True
    finally:
        write_metrics(metrics)
