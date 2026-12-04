"""Long-lived LLM agents next to HPC tasks and plain inference, in one Session (experimental).

Three backends share one Dragon runtime:

* ``hpc``: DragonExecutionBackend runs the compute tasks (functions, executables, MPI jobs).
* ``vllm``: DragonVllmInferenceBackend serves the model in async-streaming mode, the mode
  recommended for agents: ``ModelConfig(use_async_streaming=True)`` with
  ``BatchingConfig(enabled=False)``.
* ``agents``: DragonAgentBackend runs Dragon's batch agents (``dragon.ai.agent.batch``) as
  sessions on hpc's Dragon Batch runtime, and sends their model calls to vllm.

An agent is started with ``start_agents`` and keeps its conversation between turns. One turn is
an ``AITask`` with ``agent_id`` set: its ``prompt`` is the message to the agent and its
``response`` the agent's answer.

The workflow:

1. ``hpc`` runs one "simulation" per agent (a Python function).
2. Each agent reads one simulation's result (turn 0), then answers a follow-up question about
   what it read (turn 1), which it can only answer from its memory of turn 0.
3. A plain ``AITask`` goes to ``vllm`` at the same time and shares its pipeline with the agents.

Requires: GPU access, ``rhapsody-py[dragon,ai]``, and a Dragon build that has
``dragon.ai.agent.batch`` (Dragon's ``lux-integration`` line). Run it with ``dragon
08-workload-ai-hpc-agents.py``. Set ``RHAPSODY_MODEL`` to a local model directory on nodes
without internet access (with ``HF_HUB_OFFLINE=1``).

See docs/execution/dragon-agents.md for the agent backend.
"""

import asyncio
import logging
import os
import random

import rhapsody
from rhapsody.api import AITask
from rhapsody.api import ComputeTask
from rhapsody.api import Session
from rhapsody.backends import DragonAgentBackend
from rhapsody.backends import DragonExecutionBackend
from rhapsody.backends import DragonVllmInferenceBackend
from rhapsody.backends.agents import AgentSpec
from rhapsody.backends.ai.config import BatchingConfig
from rhapsody.backends.ai.config import HardwareConfig
from rhapsody.backends.ai.config import ModelConfig

rhapsody.enable_logging(level=logging.INFO)

MODEL = os.environ.get("RHAPSODY_MODEL", "Qwen/Qwen3-8B")
NUM_AGENTS = 3

# "/no_think" is Qwen3's switch that turns its reasoning off (here and in the plain prompt
# below); drop it for other models.
ROLE = "You are a concise data analyst. Answer in one or two short sentences. /no_think"


def simulate(seed: int) -> dict:
    """A stand-in for a simulation: five temperature readings from one sensor."""
    rng = random.Random(seed)
    return {"sensor": f"S{seed}", "readings": [round(rng.uniform(15.0, 35.0), 1) for _ in range(5)]}


def answer_text(answer: str) -> str:
    """The answer without the model's (empty) reasoning block."""
    return (answer or "").split("</think>")[-1].strip()


async def main():
    hpc = await DragonExecutionBackend(name="hpc")

    vllm = await DragonVllmInferenceBackend(
        name="vllm",
        model=ModelConfig(
            model_name=MODEL,
            hf_token=os.environ.get("HF_TOKEN", ""),
            tp_size=1,
            max_tokens=1024,  # Dragon's agent loop answers in JSON: leave it room
            use_async_streaming=True,
        ),
        hardware=HardwareConfig(num_nodes=1, num_gpus=1),
        batching=BatchingConfig(enabled=False),
    )

    # The agents run on hpc's Dragon Batch runtime and send their model calls to vllm.
    agents = await DragonAgentBackend(name="agents", execution_backend=hpc, inference_backend=vllm)

    async with Session(backends=[hpc, vllm, agents]) as session:
        # Agents are resources of the backend, not tasks: start them before sending turns.
        agent_ids = [f"analyst-{i}" for i in range(NUM_AGENTS)]
        failed = await agents.start_agents(
            [AgentSpec(agent_id=agent_id, role=ROLE, turn_timeout=300.0) for agent_id in agent_ids]
        )
        if failed:  # {agent_id: exception} for each agent that did not start
            raise RuntimeError(f"agents not started: {failed}")
        print(f"Started agents: {agents.agents}", flush=True)

        # 1. HPC: one simulation per agent.
        sims = [
            ComputeTask(function=simulate, args=(seed,), backend="hpc")
            for seed in range(NUM_AGENTS)
        ]
        await session.submit_tasks(sims)
        await asyncio.gather(*sims, return_exceptions=True)
        if any(sim.state != "DONE" for sim in sims):
            raise RuntimeError(f"simulations failed: {[sim.get('exception') for sim in sims]}")

        # 2. Agents: two turns each. Turns of one agent run in submit order, one at a time, and
        #    different agents run in parallel, so all turns can be submitted together.
        # 3. Plain inference: an AITask without agent_id, served by the same vllm pipeline.
        turns = {}
        for agent_id, sim in zip(agent_ids, sims):
            data = sim.return_value
            turns[agent_id] = [
                AITask(
                    prompt=f"Sensor {data['sensor']} recorded {data['readings']} (degrees C). "
                    "Summarise these readings.",
                    agent_id=agent_id,
                    backend="agents",
                ),
                AITask(
                    prompt="Which sensor was that, and what was its highest reading?",
                    agent_id=agent_id,
                    backend="agents",
                ),
            ]
        plain = AITask(
            prompt="In one sentence, what is sensor calibration? /no_think", backend="vllm"
        )

        all_turns = [turn for agent_turns in turns.values() for turn in agent_turns]
        await session.submit_tasks([*all_turns, plain])
        await asyncio.gather(*all_turns, plain, return_exceptions=True)

        for agent_id, agent_turns in turns.items():
            for turn in agent_turns:
                if turn.state != "DONE":
                    print(f"[{agent_id}] {turn.state}: {turn.get('exception')}", flush=True)
                    continue
                result = turn.return_value  # RHAPSODY's TurnResult
                usage = turn["usage"]
                print(
                    f"[{agent_id} turn {result.turn}] {answer_text(turn.response)}\n"
                    f"    tokens: {usage['prompt_tokens']} in, {usage['output_tokens']} out, "
                    f"{usage['model_calls']} model call(s), {result.elapsed:.1f} s",
                    flush=True,
                )
        # A plain AITask's response is a list: one answer per prompt.
        if plain.state == "DONE":
            print(f"[vllm] DONE: {answer_text(plain.response[0])}", flush=True)
        else:
            print(f"[vllm] {plain.state}: {plain.get('exception')}", flush=True)

        # Stop the agents: turns still running get up to 60 s to finish.
        not_closed = await agents.stop_agents(timeout=60.0)
        print(f"Agents stopped: {agents.agents} (not closed: {not_closed or 'none'})", flush=True)

    # Leaving the Session shuts the backends down; hpc shuts the agent backend down first.


if __name__ == "__main__":
    asyncio.run(main())
