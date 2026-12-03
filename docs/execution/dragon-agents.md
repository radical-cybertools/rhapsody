# Dragon Agent Backend (experimental)

`DragonAgentBackend` runs long-lived Dragon agents (`dragon.ai.agent.batch`, Dragon's
`lux-integration` line) and takes their turns as RHAPSODY tasks. Each agent is one generator
session of the Batch that a `DragonExecutionBackend` already runs, so agents share the allocation
with that backend's functions and MPI jobs. A turn is an `AITask` with `agent_id` set: its
`prompt` is the one message sent to the agent, its `response` is the agent's answer, and the agent
keeps its conversation for its next turn.

```python
from rhapsody.api import AITask, Session
from rhapsody.backends import DragonAgentBackend, DragonExecutionBackend, DragonVllmInferenceBackend
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.ai.config import BatchingConfig

hpc = await DragonExecutionBackend()
llm = await DragonVllmInferenceBackend(model=..., batching=BatchingConfig(batch_type="dynamic"))
agents = await DragonAgentBackend(execution_backend=hpc, inference_backend=llm)

failed = await agents.start_agents(
    [
        AgentSpec(agent_id=f"analyst-{i}", inference_queues=agents.inference_queues(), role="...")
        for i in range(8)
    ]
)
assert not failed, failed  # {agent_id: exception} for each agent that did not start

async with Session(backends=[hpc, llm, agents]) as session:
    futures = await session.submit_tasks(
        [AITask(prompt="Summarise run 12", agent_id="analyst-0", backend="agents")]
    )
    turn = await futures[0]
    print(turn.response, turn["usage"])
```

Install it with the `dragon` extra and a Dragon that has `dragon.ai.agent.batch`, and start the
script with the Dragon launcher: `dragon my_workflow.py`.
`DragonAgentBackend.is_available()` reports whether the agent package imports.

## How it fits

```
  application ── AITask(agent_id=..., backend="agents") ──► Session ──► DragonAgentBackend
                                                                         │ one FIFO queue per agent,
                                                                         │ one turn in Dragon per agent
                                                     send(prompt)        ▼
  DragonExecutionBackend ── its Batch handle      cloned Batch handle ── poll() ──► BatchMonitor
        ▲      (client 0)                              (client N)                     │ deliver
        │ add_dependent: shuts the agent              │ one generator session         ▼
        │ backend down first                          ▼ per agent              DONE / FAILED
        └──────────────── shared Dragon runtime: client_agent_session ─► Dragon's agent_session
                                                                            │ model calls
                                                       DragonVllmInferenceBackend.input_queue()
```

- The backend clones the execution backend's Batch handle (a new Batch client) and registers
  itself with `add_dependent`, so `hpc.shutdown()` shuts the agents down before it closes its
  Batch, whatever order the `Session` holds the backends in.
- Completions of the clone are read by a `BatchMonitor` of its own: Batch hands a completion to
  the client that submitted it only.
- Each session runs with its output sent to `os.devnull` and, by default, as an `io_bound`
  generator: a running turn holds an I/O slot of its node, not a core.

## Hosts and inference queues

Dragon picks an agent's inference queue by the hostname of the node its session runs on, and
Batch may place a session on any of its nodes. So every `AgentSpec` needs a queue for every host
of the Batch: pass `inference_queues=agents.inference_queues()`.

- With the default model client, every host gets the inference backend's `input_queue()`. The
  inference backend must accept single requests through `input_queue()` (today:
  `DragonVllmInferenceBackend` with `batch_type='dynamic'`); otherwise `await
  DragonAgentBackend(...)` raises `BackendError` with that backend's reason.
- With another client (for example the fleet client), every host gets a placeholder the client
  does not read. The fleet client's `options["hosts"]` defaults to the Batch's hosts.

`start_agents` reports an agent whose map misses a host as not started (`LookupError`), instead
of letting each of its turns fail later.

Agents may share the Batch of the backend that runs your other tasks, or have their own
`DragonExecutionBackend` (say, `hpc-agents`). For runs with MPI jobs, give them their own: a
session holds its node from jobs that the scheduler places, and the two kinds of work then do not
compete for the same pools.

## Turns

- **One turn per agent in Dragon.** Later turns of the same agent wait in the backend, in submit
  order, and each is sent when the previous one ends. Agents run in parallel with each other. A
  queued turn is already reported RUNNING.
- **No cancel of one turn.** Dragon cancels whole sessions only, so `cancel_task(uid)` returns
  False and logs why. To end an agent, call `stop_agents([agent_id])`. A running turn is bounded
  by `AgentSpec.turn_timeout`.
- **Results.** `response` is the answer, `return_value` Dragon's `TurnResult`, and `usage` a dict
  with `prompt_tokens`, `output_tokens`, `cached_prompt_tokens`, `model_calls` and `partial`.
- **Uids.** A uid names one turn. The backend refuses a turn whose uid is still queued or running
  in it; a `Session` attaches such a repeat to the first turn instead of sending it. A `Session`
  remembers the last `retained_tasks` ended tasks (100,000 by default), each with its
  `TurnResult`; a turn submitted again with an older uid runs again, as a new turn of the agent.
  Lower `retained_tasks` for long agent runs whose results are large.

What ends a turn FAILED (`task["exception"]` is a `TaskExecutionError` with the reason):

| Cause | Message | The agent |
|---|---|---|
| The turn's `TurnResult` has an `error` (model error, `turn_timeout`, tool error) | the error | stays ALIVE |
| Dragon's agent session ended during the turn | `agent '<id>' session ended: ...` | DEAD; its queued turns fail with the same message |
| The Batch session raised or was cancelled by someone else, or the runtime was lost | `agent '<id>' session ended: ...` | DEAD; same |
| The session was already closed when the turn was sent | `agent '<id>' session ended: <reason>` | DEAD; same |
| The agent was stopped with the turn queued, or still running at the stop deadline | `agent stopped` | STOPPED |
| No `agent_id`; a uid still queued or running; a prompt that is not one string; an unknown, DEAD or stopped agent | the reason | unchanged |

A turn submitted while the backend is not running fails with `BackendError`. An agent is in one
of the `AgentState`s `STARTING`, `ALIVE`, `STOPPING`, `STOPPED` or `DEAD`
(`agents.agent_state(id)`, `agents.agents`). DEAD and STOPPED agents keep their state and cause
until shutdown, and their id may start again.

## Starting and stopping

- `start_agents(specs)` opens the sessions and waits until each agent has started, failed, or
  passed `start_timeout` (`None` by default: no limit). It returns `{agent_id: exception}` for the
  agents that did not start, and an empty dict when all did; it does not raise for them. Two specs
  with one `agent_id` raise `ValueError` and start nothing; an id whose agent is not DEAD or
  STOPPED is reported as not started.
- `stop_agents(agent_ids=None, timeout=None)` ends the agents' queued turns at once, lets running
  turns finish until `timeout` (default `stop_timeout`, 30 s), ends those still running FAILED,
  and closes the sessions. It returns `{agent_id: exception}` for the sessions it could not close:
  such a session stays open in Dragon until its turn ends, and the Batch handle's join closes it.
  Every turn has ended when `stop_agents` returns.
- `shutdown()` stops every agent, then joins the cloned handle (it only detaches while the
  execution backend's handle is attached) and removes the handle's log directory. If the join
  fails, the handle is kept and the failure logged; it is never terminated, which would end the
  runtime for every client. Calling it again is a no-op.

## Experimental model client

The agents' model client is installed by `rhapsody.backends.agents._experimental`, a workaround
until Dragon lets each agent choose its client and returns token usage. While it is in use:

- one client configuration per Batch run;
- no other Dragon agents in that Batch;
- the agents placed in one process start one at a time: each holds the module's install lock
  while Dragon starts it.
