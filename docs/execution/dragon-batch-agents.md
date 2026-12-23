# Dragon Batch Agent Backend (experimental)

`DragonBatchAgentBackend` runs long-lived Dragon agents through Dragon's own agent batch API
(`dragon.ai.agent.batch`: `agent_session`, the session's `send`, `stop_agents`) and takes their
turns as RHAPSODY tasks. Each agent is one generator
session on the Dragon Batch runtime that a `DragonExecutionBackend` already runs, so agents share
the allocation with that backend's functions and MPI jobs. A turn is an `AITask` with `agent_id`
set: its `prompt` is the one message sent to the agent, its `response` is the agent's answer, and
the agent keeps its conversation for its next turn.

It is an engine of the [agent contract](agent-backends.md), next to the
[Dragon agent backend](dragon-agents.md): it takes RHAPSODY's `AgentSpec`, with the same
`DragonAgentOptions`, and returns RHAPSODY's `TurnResult`, and builds Dragon's own types when an
agent starts.

## How it differs from `DragonAgentBackend`

| | `DragonAgentBackend` | `DragonBatchAgentBackend` |
|---|---|---|
| Starts and stops agents | its own session wrapper around Dragon's `agent_session` | Dragon's `agent_session`, opened as Dragon's `start_agents` opens it; Dragon's `stop_agents` |
| Model client | RHAPSODY's, installed in Dragon's agent runtime (`model_client=`) | Dragon's own `DragonQueueLLMProxy` |
| `usage` of a turn | token counts | None: Dragon's `TurnResult` has none |
| A session that ends during a turn | the turn has a `TurnResult` with `session_ended=True` | the turn fails with no `return_value` |
| `inference_backend` | required | optional when every agent gives its own `inference_queues` |

Both take the same `DragonAgentOptions`. Do not run both on one Batch runtime:
`DragonAgentBackend` installs its model client in Dragon's agent runtime for the whole process
(`AgentRuntime.set_factories`), so a batch agent placed in a process where it ran would use that
client and ignore its `inference_queues`, and, the other way round, `DragonAgentBackend`'s agents
fail to start in a process where a batch agent made the runtime first. Give each its own
`DragonExecutionBackend`. A `DragonBatchAgentBackend` refuses to start (`BackendError`) on an
execution backend that already runs a `DragonAgentBackend`; the other order is not checked.

```python
from rhapsody.api import AITask, Session
from rhapsody.backends import DragonBatchAgentBackend, DragonExecutionBackend, DragonVllmInferenceBackend
from rhapsody.backends.agents import AgentSpec
from rhapsody.backends.ai.config import BatchingConfig, ModelConfig

hpc = await DragonExecutionBackend()
llm = await DragonVllmInferenceBackend(
    model=ModelConfig(model_name=..., use_async_streaming=True),  # async streaming
    batching=BatchingConfig(enabled=False),
)
agents = await DragonBatchAgentBackend(execution_backend=hpc, inference_backend=llm)

failed = await agents.start_agents([AgentSpec(agent_id=f"analyst-{i}", role="...") for i in range(8)])
assert not failed, failed  # {agent_id: exception} for each agent that did not start

async with Session(backends=[hpc, llm, agents]) as session:
    futures = await session.submit_tasks(
        [AITask(prompt="Summarise run 12", agent_id="analyst-0", backend="agents")]
    )
    turn = await futures[0]
    print(turn.response)  # turn["usage"] is None: Dragon's turns report no token counts
```

Install it with the `dragon` extra and a Dragon that has `dragon.ai.agent.batch`, and start the
script with the Dragon launcher: `dragon my_workflow.py`.
`DragonBatchAgentBackend.is_available()` reports whether the agent package imports.
A complete script, with compute tasks, agents and a plain `AITask` in one `Session`, is
[`examples/08-workload-ai-hpc-agents.py`](https://github.com/radical-cybertools/rhapsody/blob/main/examples/08-workload-ai-hpc-agents.py),
written for `DragonAgentBackend`: replace the class (its turns then report no `usage`).

## How it fits

```
  application ── AITask(agent_id=..., backend="agents") ──► Session ──► DragonBatchAgentBackend
                                                                         │ one FIFO queue per agent,
                                                                         │ one turn in Dragon per agent
                                                     send(prompt)        ▼
  DragonExecutionBackend ── its Batch handle      cloned Batch handle ── poll() ──► BatchMonitor
        ▲      (client 0)                              (client N)                     │ deliver
        │ add_dependent: shuts the agent              │ one generator session         ▼
        │ backend down first                          ▼ per agent              DONE / FAILED
        └──────────────── shared Dragon runtime: one generator session ─► Dragon's agent_session
                                                                            │ model calls
                                                       DragonVllmInferenceBackend.input_queue()
```

- The backend clones the execution backend's handle of the Dragon Batch runtime (a new client of
  that runtime) and registers itself with `add_dependent` before it clones, so `hpc.shutdown()`
  shuts the agents down before it closes its Batch runtime, whatever order the `Session` holds
  the backends in, and even while the agent backend is still being set up.
- Completions of the clone are read by a `BatchMonitor` of its own: the Batch runtime hands a
  completion to the client that submitted it only.
- Each agent is Dragon's own `dragon.ai.agent.batch.agent_session`, opened as a generator session
  of the Batch runtime and primed as Dragon's `start_agents` does it, by default `io_bound`: a
  running turn holds an I/O slot of its node, not a core. The backend does those few lines itself
  so that it keeps the priming task, which Dragon's `start_agents` does not return: it is how
  `start_agents` learns that an agent started, or why it did not. The sessions' output goes to
  `/dev/null`. A turn is the session's `send(prompt)`, and a stop Dragon's `stop_agents`. The
  backend installs no model client and runs no session code of its own.

## Agent specs and Dragon's options

`start_agents` takes RHAPSODY's `AgentSpec` (`rhapsody.backends.agents`). Settings only Dragon
has go in `AgentSpec.options`, as a `DragonAgentOptions`; `None` means its defaults.

```python
from rhapsody.backends.agents import AgentSpec, MCPServer
from rhapsody.backends.agents.dragon import DragonAgentOptions, MemoryConfig, RuntimeOptions

spec = AgentSpec(
    agent_id="analyst-0",
    role="You are a careful analyst.",
    tools="mytools:registry",  # Dragon's "package.module:attribute" of a ToolRegistry
    mcp_servers=[MCPServer(url="http://sim-host:8000/mcp", alias="sim")],
    turn_timeout=300.0,  # None: no limit
    options=DragonAgentOptions(
        runtime=RuntimeOptions(max_concurrent_llm_requests=64),
        max_history_messages=40,
    ),
)
```

| `DragonAgentOptions` field | Default | Dragon's `AgentSpec` field |
|---|---|---|
| `inference_queues` | `None`: the backend's `inference_queues()` | `inference_queues` |
| `pipeline` | `"default"` | `pipeline` |
| `memory` | `None` | `memory` (a Dragon `MemoryConfig`) |
| `runtime` | `None`: Dragon's default `RuntimeOptions()` | `runtime` |
| `max_history_messages` | `None`: keep all | `max_history_messages` |
| `tool_context` | `None` | `tool_context` |
| `reply_format_prompt` | `None`: Dragon's default | `reply_format_prompt`, in some Dragon builds |
| `chat_template_kwargs` | `None`: none sent | `chat_template_kwargs`, in some Dragon builds |

The other fields of RHAPSODY's spec map to Dragon's fields of the same name, and `MCPServer` to
Dragon's `MCPServerConfig`, with one change for `timeout` (see [MCP servers](#mcp-servers)).
`RuntimeOptions` and `MemoryConfig` are re-exported from `rhapsody.backends.agents.dragon` (`None`
without Dragon's agent package). Only Dragon's spec, built in the client, goes to the Dragon Batch
runtime's workers.

`start_agents` reports an agent as not started, without starting its session, when:

- its `options` is not a `DragonAgentOptions` (`TypeError`);
- it has `initial_messages` (`NotImplementedError`): Dragon's `AgentSpec` takes no starting
  history yet (upstream request U11), and the contract's D5 says a backend refuses what it cannot
  honour;
- it sets `reply_format_prompt` or `chat_template_kwargs` and the installed Dragon's `AgentSpec`
  has no such field (`NotImplementedError`, D5; see below);
- Dragon's `AgentSpec` refuses a value (`ValueError` or `TypeError`), for example
  `max_history_messages=0`.

### Chat template arguments and the reply-format prompt

Two fields exist only in Dragon builds whose `AgentSpec` has them. RHAPSODY passes each to Dragon
only when it is set, so earlier Dragon builds, whose `AgentSpec` lacks them, keep running
agents that leave them unset.

```python
options = DragonAgentOptions(
    reply_format_prompt=None,  # Dragon's default reply-format prompt
    chat_template_kwargs={"enable_thinking": False},  # with every model call of this agent
)
```

- `reply_format_prompt`: the text that tells the model Dragon's JSON reply format, added after the
  agent's role in its tool loop. `None` means Dragon's default. `""` is a value, not unset: Dragon
  then adds no reply-format prompt, so the role must describe the format itself. An agent without
  tools makes plain model calls, which carry no reply-format prompt. In builds with this field,
  Dragon's default for batch agents is a prompt on the reply format only, after the role; Dragon's
  `DEFAULT_REASONING_PROMPT` (`dragon.ai.agent.reasoning`) is the earlier prompt, if a role relies
  on its wording.
- `chat_template_kwargs`: arguments for the model's chat template, such as
  `{"enable_thinking": False}`. Dragon sends them with every model call the agent makes, and the
  inference pipeline passes them to the chat template. `None` and `{}` send none, and RHAPSODY
  leaves both out of Dragon's spec. A mapping is passed as a plain `dict` of the agent's own.
- Dragon checks the values when the agent starts, and `start_agents` reports what it refuses for
  that agent, for example a `chat_template_kwargs` that is not a dict (`TypeError`) or that sets a
  key Dragon fills itself, such as `messages` (`ValueError`).
- On a Dragon whose `AgentSpec` lacks a field that an agent sets, the agent does not start:
  `start_agents` reports a `NotImplementedError` naming the field (contract decision D5). The
  backend finds out by reading the keywords of Dragon's `AgentSpec` constructor, once per
  process; a constructor that takes any keyword (`**kwargs`) gets the field, and Dragon decides.
- Dragon's own model client sends an agent's `chat_template_kwargs` with each of its calls.

## MCP servers

Dragon hands `MCPServerConfig.timeout` to `fastmcp.Client(timeout=...)`, and fastmcp bounds every
request on the connection with it: `initialize`, the tool listing, and every tool call, since
Dragon gives a call no timeout of its own. A tool call that takes longer fails. So:

- `MCPServer(timeout=None)`, the default, becomes the agent's `turn_timeout` (600 s by default): a
  tool call may take as long as its turn. With `turn_timeout=None` too, Dragon gets `None`, which
  fastmcp reads as no bound per request. Over Streamable HTTP (fastmcp's transport for a URL that
  does not end in `/sse`), its HTTP client still ends a response that sends nothing for 300 s; a
  `timeout` above 300 s raises that limit too.
- A `timeout` you set goes to Dragon as it is. Set it no shorter than the longest tool call.
- Each Dragon process opens one connection per server (`alias` and `url`), shared by the agents
  it runs, with the settings of the agent whose turn opened it. So an agent can get another
  agent's shorter bound: give agents that share a server the same `timeout`, or the same
  `turn_timeout` if they leave `timeout` unset.
- Dragon connects at the first turn that needs the server, before that turn's `turn_timeout`
  starts, one turn at a time per server. It tries `max_retries` times, and a failed connection is
  not kept: the next turn that needs the server tries again. Each try is fastmcp's handshake (a
  `server/discover` probe with its own 10 s bound, then `initialize`) and the tool listing. A
  server that accepts connections but never answers holds each such turn for about
  `max_retries` × (10 s + `timeout`): with the defaults, half an hour. To bound connecting on
  its own, set `FASTMCP_CLIENT_INIT_TIMEOUT` (seconds, the whole handshake) in the environment
  the Dragon processes start with.

## Hosts and inference queues

Dragon picks an agent's inference queue by the hostname of the node its session runs on, and the
Dragon Batch runtime may place a session on any of its nodes. So every agent needs a queue for
every host of the Batch runtime. By default an agent gets the backend's `inference_queues()`; to
give it another map, set `DragonAgentOptions(inference_queues=...)`.

- `inference_queues()` gives every host the inference backend's `input_queue()`. The
  inference backend must accept single requests through `input_queue()`; otherwise `await
  DragonBatchAgentBackend(...)` raises `BackendError` with that backend's reason. Use
  `DragonVllmInferenceBackend` in async streaming: `ModelConfig(use_async_streaming=True)` with
  `BatchingConfig(enabled=False)`. Dragon's `AsyncLLM` loop then runs the agents' model calls
  concurrently, next to any plain `AITask`s sent to the same backend, and cancels on the worker a
  call that a `turn_timeout` ends. Dynamic batching (`BatchingConfig(batch_type="dynamic")`) also
  works, but it cannot cancel a call on the worker: a call that a `turn_timeout` ends still runs
  to its end there. See [Inference Modes](../ai/index.md#inference-modes).
- To send each host's agents to a pipeline on their own node, give each agent a map of its own,
  host by host. With one Batch runtime per node, the backend's map has that one host.
- Dragon keeps one model client per `(pipeline, host)` in each process for as long as the process
  runs any agent, made from the first agent that asks for it. Agents whose maps differ need
  different `DragonAgentOptions.pipeline` names (default `"default"`): otherwise later agents would
  use the first agent's client, and its queue. So a backend keeps each pipeline's first map, and
  `start_agents` reports an agent as not started (`ValueError`) when its pipeline's map holds
  another queue object for a host; use a new pipeline name for a new map. The check covers one
  backend: two `DragonBatchAgentBackend`s on one Batch runtime are not checked against each other.

`start_agents` reports an agent whose map misses a host as not started (`LookupError`), instead
of letting each of its turns fail later.

Agents may share the Batch runtime of the backend that runs your other tasks, or have their own
`DragonExecutionBackend` (say, `hpc-agents`). For runs with MPI jobs, give them their own: a
session holds its node from jobs that the scheduler places, and the two kinds of work then do not
compete for the same pools.

## Turns

- **One turn per agent in Dragon.** Later turns of the same agent wait in the backend, in submit
  order, and each is sent when the previous one ends. Agents run in parallel with each other. A
  queued turn is already reported RUNNING.
- **No suspended turns.** Dragon runs an agent's tools inside its turn, so a long tool holds the
  agent's session until it ends. A turn never ends suspended on tool calls (contract D3), and a
  turn with `tool_results` is refused.
- **No cancel of one turn.** Dragon cancels whole sessions only, so `cancel_task(uid)` returns
  False and logs why. To end an agent, call `stop_agents([agent_id])`; until U11 that also loses
  its conversation (see [Starting and stopping](#starting-and-stopping)). A running turn is
  bounded by `AgentSpec.turn_timeout`, once its MCP servers are connected (see
  [MCP servers](#mcp-servers)).
- **Results.** `response` is the answer, and `return_value` RHAPSODY's `TurnResult` (answer,
  error, `new_messages`, `elapsed`). Dragon's `TurnResult` has no token counts, so `usage` and
  `TurnResult.usage` are None. An owner that needs the model calls can count the assistant
  messages in `new_messages`, one per call of a turn that ends: a lower bound, as a failed turn
  returns no messages. `session_ended` stays False: a session that ends fails the turn
  instead (below). A turn
  that failed before it reached Dragon (refused, or queued when its agent stopped or died) has
  no `return_value`. `TurnResult.turn` counts from 0 at each start of the agent.
  `TurnResult.new_messages` start after the turn's prompt, as the contract says: if Dragon's
  own result starts with the prompt, the backend leaves it out.
- **Uids.** A uid names one turn. The backend refuses a turn whose uid is still queued or running
  in it; a `Session` attaches such a repeat to the first turn instead of sending it. A `Session`
  remembers the last `retained_tasks` ended tasks (100,000 by default), and a repeat of one of
  them gets its outcome: its state, `TurnResult` and `response`, or its failure. To run a turn again
  on purpose, give it a new uid, for example a turn that failed because its agent stopped. Lower
  `retained_tasks` for long agent runs whose results are large.
- **Resent turns.** A turn sent again runs again, as a new turn of the agent, model calls and
  tools included, when the `Session` no longer keeps its uid, or when it goes through a new
  `Session`, for example in a new process after the owner restarts. Dragon's `send` takes no
  key, so neither the backend nor Dragon can tell a resent turn from a new one (contract D4).

What ends a turn FAILED (`task["exception"]` is a `TaskExecutionError` with the reason):

| Cause | Message | The agent |
|---|---|---|
| The turn's `TurnResult` has an `error` (model error, `turn_timeout`, tool error) | the error | stays ALIVE |
| Dragon's agent session ended during the turn | `agent '<id>' session ended: ...` | DEAD; its queued turns fail with the same message |
| The agent's session on the Dragon Batch runtime raised or was cancelled by someone else, or the runtime was lost | `agent '<id>' session ended: ...` | DEAD; same |
| The agent's session did not start, with the turn queued during the start | `agent '<id>' did not start: ...` | DEAD; same |
| The session was already closed when the turn was sent | `agent '<id>' session ended: closed`, or Batch's own error | DEAD; same |
| The agent was stopped with the turn queued, or still running at the stop deadline | `agent stopped` | STOPPED |
| No `agent_id`; a uid still queued or running; `tool_results`; a prompt that is not one string; an unknown, DEAD or stopped agent | the reason | unchanged |

A turn submitted while the backend is not running fails with `BackendError`. An agent is in one
of the `AgentState`s `STARTING`, `ALIVE`, `STOPPING`, `STOPPED` or `DEAD`
(`agents.agent_state(id)`, `agents.agents`). DEAD and STOPPED agents keep their state and cause
until shutdown, and their id may start again.

## Starting and stopping

- `start_agents(specs)` opens the sessions and waits until each agent has started, failed, or
  passed `start_timeout` (`None` by default: no limit). A session that raises while starting, such
  as Dragon's agent runtime failing to start (`AgentRuntime.acquire`), is reported with that error;
  Dragon loads an agent's tools at its first turn, so a bad `tools` entry fails turns instead. It
  returns `{agent_id: exception}` for the agents that did not start, such as a spec Dragon refuses
  or a host missing from `inference_queues`, and an empty dict when all did; it does not raise for
  them. Two specs
  with one `agent_id` raise `ValueError` and start nothing; an id whose agent is not DEAD or
  STOPPED is reported as not started.
- `stop_agents(agent_ids=None, timeout=None)` ends the agents' queued turns at once, lets running
  turns finish until `timeout` (default `stop_timeout`, 30 s), ends those still running FAILED,
  and closes the sessions. Dragon closes a session once the calls sent to it, its start or a turn,
  have ended. It returns `{agent_id: exception}` for the sessions it could not close in time, and
  `shutdown()` tries to close them again.
  Every turn has ended when `stop_agents` returns.
- `shutdown()` stops every agent, closes again within `stop_timeout` the sessions that a stop could
  not close, then joins the cloned handle (it only detaches while the
  execution backend's handle is attached) and removes the handle's log directory. If the join
  fails, the handle is kept and the failure logged; it is never terminated, which would end the
  runtime for every client. The teardown runs to its end even if its caller is cancelled: a call
  made meanwhile waits for it, and a call after it ended returns at once, even if it failed (its
  error is logged, and raised to the callers that waited). A shutdown while `await` sets the
  backend up waits for the set-up to undo itself. A clone made for an `await` that was cancelled is
  joined by `shutdown()`; a program that ends without calling it leaves that clone to the runtime.
- **A stop loses the conversation, until U11.** A stopped agent's id may start again, but only
  with a new, empty conversation: Dragon's `AgentSpec` takes no starting history yet (upstream
  request U11), so the backend refuses `initial_messages`. An agent whose session ended (DEAD)
  loses its conversation too, and `shutdown()` loses every agent's. An owner that wants to
  rebuild an agent later keeps its conversation as its turns end DONE (Dragon drops the input of
  a failed turn): each turn's prompt, as a user message, then its `TurnResult.new_messages`. It
  starts the agent again with that as `AgentSpec.initial_messages` once Dragon takes a starting
  history.

## Model client

The agents use Dragon's own model client, `DragonQueueLLMProxy`, on the input queue that their
spec's `inference_queues` gives for the node their session runs on. An agent's
`chat_template_kwargs` and `reply_format_prompt` go in Dragon's `AgentSpec`, and Dragon sends the
first on every model call. `inference_backend` is optional when every agent gives its own
`DragonAgentOptions.inference_queues`; without it, `inference_queues()` raises `ValueError`.

The [Dragon agent backend](dragon-agents.md) is the one that installs a client of RHAPSODY's
(`model_client=`); this backend takes none.
