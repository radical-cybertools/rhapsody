# Agent Backends: the Contract (experimental)

An agent backend starts long-lived agents and runs their turns. A turn is an `AITask` with
`agent_id` set, submitted through a `Session` like any other task. RHAPSODY owns the contract and
its types. Each engine implements it by subclassing `AgentBackend`. Dragon's agents on the Dragon
Batch runtime ([Dragon Agent Backend](dragon-agents.md)) are the first engine; a Flowgentic or
LangGraph engine can be the next.

This page is for whoever builds the next engine, whether a person or an agent. The decisions
D1–D7 are also in the docstring of `rhapsody.backends.agents.contract`.

```
  application ── AITask(prompt, agent_id, backend="agents") ──► Session
                                                                   │ submit_tasks, callbacks
                                                                   ▼
  rhapsody.backends.agents (no engine imports)        ┌────────────────────────────┐
    config.py    AgentSpec, TurnResult, MCPServer ──► │ AgentBackend  contract.py  │
    contract.py  AgentBackend, AgentState,            │ start_agents, stop_agents, │
                 USAGE_KEYS, decisions D1-D7          │ agent_state, agents        │
                                                      └──────┬──────────────┬──────┘
                                                   subclass  │              │  subclass
                              ┌──────────────────────────────▼─┐          ┌─▼──────────────────────────┐
                              │ DragonAgentBackend  (dragon.py)│          │ FlowgenticAgentBackend     │
                              │ AgentSpec -> Dragon's AgentSpec│          │ in Flowgentic's package;   │
                              │ Dragon's result -> TurnResult  │          │ RHAPSODY never imports it  │
                              └───────────────┬────────────────┘          └─────────────┬──────────────┘
                                              ▼                                         ▼
                                    dragon.ai.agent.batch                    LoopRunner / LangGraph
```

A second Dragon engine, `DragonBatchAgentBackend` (`dragon_batch.py`), subclasses the contract the
same way and runs Dragon's agents through Dragon's own agent batch API, with Dragon's own model
client: [Dragon Batch Agent Backend](dragon-batch-agents.md).

## The types

```python
from rhapsody.backends.agents import AgentSpec, MCPServer, ToolCall, TurnResult
```

| Type | Fields |
|---|---|
| `AgentSpec` | `agent_id`, `role` (the system prompt), `tools`, `mcp_servers`, `max_tool_call_iterations` (20), `turn_timeout` (600 s; `None` is no limit), `initial_messages` (a starting history), `options` (engine-only settings) |
| `TurnResult` | `agent_id`, `turn`, `answer`, `error`, `new_messages`, `elapsed`, `usage`, `session_ended`, `pending_tool_calls`; the properties `ok` and `suspended` |
| `ToolCall` | `id`, `name`, `arguments` (a dict): a call a suspended turn waits on (D3) |
| `MCPServer` | `url`, `alias`, `token`, `max_retries` (3), `retry_delay` (0.5 s), `timeout` (seconds one request to the server may take, a tool call included; `None`, the default, leaves it to the backend: Dragon uses the agent's `turn_timeout`) |

`AgentSpec` checks, when it is built, what every engine relies on:

- `agent_id` is a non-empty string;
- every message of `initial_messages` is a dict whose `role` is `user`, `assistant` or `tool`. A
  system message is refused: the system prompt is `role`. An assistant message may have
  `content: None`, or no `content`, with `tool_calls`; each call has an `id` and a function
  name. A tool message has a `tool_call_id` and may carry `name`.

`MCPServer` checks that `alias` is not empty and that `timeout` is `None` or a finite number of
seconds greater than 0.

A turn's `TurnResult.new_messages` are the messages it added after its input: its prompt, or the
tool results it handed back (D3). They hold the assistant's tool calls, the results of the tools
it ran and the final answer. So an owner saves a conversation as each turn's input (its prompt
as a user message, or its `tool_results` as given), then its `new_messages`, and an agent started
with that as `initial_messages` holds the same conversation. A backend keeps the messages as
given: tool-call ids from another engine stay as they are. The last assistant message may have
tool calls whose results have not come yet: an engine that suspends turns then waits for them,
and one that never does refuses the history (D3).

## The decisions

**D1 Types.** RHAPSODY owns `AgentSpec`, `TurnResult` and `MCPServer`. A backend maps them to its
engine and never exposes the engine's types. Settings only one engine has go in a typed options
object of that backend, passed as `AgentSpec.options` (for Dragon, `DragonAgentOptions`).

**D2 Turns.**

- One turn per agent is in flight; later turns of the agent wait in submit order. Agents run in
  parallel with each other.
- Every turn ends DONE or FAILED; a FAILED turn has `task["exception"]`.
- `task["response"]` is the answer. `task["usage"]` is a dict with the keys `USAGE_KEYS`:
  `prompt_tokens`, `output_tokens`, `cached_prompt_tokens`, `model_calls`, `partial`, or None
  for an engine that reports no token counts, as the Dragon batch backend's agents report none.
- `task["return_value"]` is a RHAPSODY `TurnResult` only for a turn the engine ran. It is `None`
  for a turn refused, or failed before or outside the engine.

**D3 Status.** A turn's status is its task's final state. `TurnResult` has no status field;
`ok` is `error is None`. A turn the engine ran ends answered, failed, or suspended on tool calls
for the owner to run (as Flowgentic's `Suspended`).

- A suspended turn ends DONE with `TurnResult.pending_tool_calls` set, so `suspended` is True:
  one `ToolCall` (`id`, `name`, `arguments`) per call. Its `answer`, `error` and
  `task["response"]` are `None`, and `session_ended` is False. Its `new_messages` end with the
  assistant's message that made the calls, then the results of those the engine ran: the
  pending calls are that message's calls with no result, with the same ids.
- A pending call's id is unique within the agent's conversation, also after a restart from it,
  so a result never matches a later call. `arguments` are the model's JSON, parsed as an object.
  An engine never suspends on a call whose arguments are not a JSON object: it sends the error
  back to the model, or fails the turn.
- The agent then waits for the results, for as long as the owner takes. The suspended turn has
  ended, so a waiting agent holds no turn slot and costs only memory: `turn_timeout` bounds a turn,
  not the wait, and the owner ends a wait with `stop_agents`. The agent's next turn hands the
  results back: an `AITask` with `prompt=None` and `tool_results`, one tool message per pending
  call (`{"role": "tool", "tool_call_id": <id>, "content": <str>}`), in any order. It is a new task
  with a new `uid`: a `Session` takes a task with the suspended turn's `uid` for that turn again.
  The engine adds the results to the conversation and goes on in that turn, which ends answered,
  failed or suspended again; its `new_messages` start after the results.
- A turn that does not fit ends FAILED without a `TurnResult`, and the agent waits as before: a
  prompt while the agent waits, results while it waits for none, or results that miss a pending
  call or name another. Whether a turn fits is decided when it runs, after the agent's earlier
  turns, so a prompt queued behind a turn that suspends fails. Send results again, with a new
  `uid`, only after a results turn ended FAILED: the agent still waits for the same calls. After
  one ended DONE, it waits for none of them.
- An engine that takes `initial_messages` and suspends turns starts an agent whose history ends
  with tool calls that have no results waiting for those results. An engine that never suspends
  a turn refuses such a history (D5): no turn could hand the results back.
- Which calls suspend a turn, instead of running in it, is the engine's choice until the owner
  can name the tools it runs, with an `AgentSpec` field (planned). An engine that never suspends
  a turn fails every turn with `tool_results`. The Dragon backend never suspends one: Dragon runs
  an agent's tools inside its turn.
- Flowgentic's `Interrupted` (a stop for a person's input, not a tool call) is outside D3 and
  stays reserved.

```python
from rhapsody.api import AITask

turn = await session.submit_tasks([AITask(prompt="Run case 7", agent_id="a0", backend="agents")])
result = (await turn[0])["return_value"]
if result.suspended:  # the owner runs the calls, however long they take
    results = [
        {"role": "tool", "tool_call_id": call.id, "content": await run_tool(call)}  # your code
        for call in result.pending_tool_calls
    ]
    await session.submit_tasks(
        [AITask(prompt=None, tool_results=results, agent_id="a0", backend="agents")]
    )
```

**D4 IDs.** The owner of the agents (AUTONMI, or a Flowgentic campaign) names them. RHAPSODY uses
each ID as given and never rewrites it.

- `start_agents` takes `AgentSpec` objects only (`TypeError` otherwise) and raises `ValueError`
  for one ID twice in the call. In both cases no agent starts.
- An ID whose agent is live is refused, and reported for that agent.
- `stop_agents` with an ID that names no agent raises `ValueError`.
- `TurnResult.turn` counts turns since this start of the agent; a restarted or resumed agent
  begins again at 0. Key turns by the task's `uid`.
- A turn sent again runs again, model calls and tools included, unless a `Session` catches it.
  A `Session` attaches a turn whose uid it holds (a running turn, or one of the ended turns it
  keeps, the last `retained_tasks`, failed ones included) to that turn and does not send it.
  Elsewhere, for example through a new `Session` in a new process after the owner restarts, the
  turn reaches the engine. The contract gives an engine no key to recognise it, so today's
  engines run it as a new turn; the Dragon backend refuses it while the first is still queued or
  running there. An owner that must not run a turn twice checks its own record before it sends
  the turn again.
- Reserved: a key the owner chooses for each turn (it may be the uid), honoured by every engine
  across restarts of the agent, so that a turn sent again gets the first run's result instead of
  running again.

**D5 Fields a backend cannot honour.** For any field, a backend refuses a non-default value it
cannot honour: `start_agents` reports that agent as not started, with a `NotImplementedError`
that says why. It never ignores the value silently.

- The Dragon backend refuses `initial_messages` until Dragon's `AgentSpec` takes a starting
  history (upstream request U11).
- A Flowgentic backend may refuse, for example, per-agent `mcp_servers`.
- `tools` is a reference that the engine interprets.

**D6 Cancel.** A backend may refuse to cancel one turn: `cancel_task` returns False, logs why,
and the turn goes on. `stop_agents` is the guaranteed way to end an agent.

- An agent started again begins from its `AgentSpec.initial_messages`, never from the
  conversation it had before the stop. To go on from that conversation, the owner keeps it as
  the agent's turns end DONE: each turn's input (its prompt as a user message, or its
  `tool_results`, D3), then its `TurnResult.new_messages`. It starts the agent again with that
  as `initial_messages`.
- On Dragon, until U11, that conversation cannot be restored: the Dragon backend refuses
  `initial_messages` (D5), so the agent starts again with an empty one. An owner keeps the
  conversation anyway, to rebuild the agent once Dragon takes a starting history
  ([Dragon Agent Backend](dragon-agents.md#starting-and-stopping)).

**D7 Dependencies.** A new engine's backend lives in its own package and subclasses
`AgentBackend`. RHAPSODY never imports it.

## Building a backend

Subclass `AgentBackend` and implement:

| Method | Must |
|---|---|
| `start_agents(specs)` | Call `self._check_specs(specs)` first (D4: types and duplicate IDs). Map each spec to the engine; refuse what it cannot honour (D5). Return `{agent_id: exception}` for the agents that did not start. |
| `stop_agents(agent_ids=None, timeout=None)` | Fail the queued turns with "agent stopped", let running ones finish until `timeout`, and leave every turn ended when it returns. Raise `ValueError` for an unknown ID. |
| `agent_state(agent_id)`, `agents` | Report `AgentState`: `STARTING`, `ALIVE`, `STOPPING`, `STOPPED`, `DEAD`. |
| `submit_tasks(tasks)` | Accept turns (`AITask` with `agent_id`: a `prompt`, or `tool_results` for an agent that waits, D3), one in flight per agent; report each through `self._callback_func(task, state)`. |
| `cancel_task(uid)`, `shutdown()`, `state()` | As for every RHAPSODY backend; see D6 for cancel. |

`AgentBackend` already registers the default task states and provides `task_state_cb`,
`get_task_states_map` and a no-op `build_task`.

**The conformance suite.** `rhapsody.testing.agents.AgentBackendConformance` holds one test suite
that every engine passes. It ships with RHAPSODY, so an engine's own package runs it from its own
tests; it needs pytest and pytest-asyncio (`pip install 'rhapsody-py[testing]'`). Subclass it and
give it an `engine` fixture: the running backend (named `"agents"`) plus a few handles (hold a
turn, the most turns in flight, the answer, a spec the engine cannot honour), as described by
`rhapsody.testing.agents.AgentEngine`:

```python
import pytest_asyncio

from rhapsody.testing.agents import AgentBackendConformance


class TestMyAgentBackend(AgentBackendConformance):
    @pytest_asyncio.fixture  # a plain @pytest.fixture works in pytest-asyncio's auto mode
    async def engine(self):
        backend = MyAgentBackend(name="agents")
        yield MyEngine(backend)  # hold, running, max_in_flight, answer, unsupported_spec
        await backend.shutdown()
```

Some handles are optional. `unsupported` names the optional parts of the contract the engine
does not implement, and the suite skips their checks: `"initial_messages"` (a starting history),
`"suspend"` (suspended turns, D3) and `"usage"` (token counts; the turns' `usage` is then None).
The Dragon backend names the first two; the Dragon batch backend names all three. `history(agent_id)` returns
the conversation the engine holds for an agent; the checks that compare conversations (a starting
history kept as given, the round trip of `new_messages`) skip without it. An engine that suspends
turns gives `suspend(prompt)`, which makes the turn with that prompt stop on two tool calls or
more; the checks that make a turn suspend skip without it. An engine that never suspends a turn
names `"suspend"` in `unsupported`.

- **Start from the echo engine.** `rhapsody.testing.echo_agent` ships `EchoAgentBackend`, an
  engine of about 330 lines with no Dragon, and `EchoEngine`, its `AgentEngine` (with
  `history` and `suspend`). RHAPSODY runs the suite against them and against the Dragon backend on
  a fake Dragon Batch runtime. `EchoAgentBackend(suspends=False)` is an engine that never
  suspends a turn.
- **Settings.** Each check carries its `asyncio` mark, so the suite runs in pytest-asyncio's auto
  and strict modes. Set `asyncio_default_fixture_loop_scope = "function"` in your pytest
  configuration; pytest-asyncio warns without it. A slower engine raises the class attributes
  `turn_timeout` (30 s) and `wait_timeout` (10 s) in its subclass.
- **Before a release.** The suite is not in a released `rhapsody-py` yet. Install it from the
  branch: `pip install "rhapsody-py[testing] @ git+https://github.com/radical-cybertools/rhapsody@experimental/dragon-agents"`.

## How a Flowgentic backend would plug in

There are two ways to combine Flowgentic and RHAPSODY; this contract serves both.

- **Flowgentic as the owner above RHAPSODY**. Flowgentic keeps the agent's
  identity, state and policy, and sends each turn to RHAPSODY as `AITask(agent_id)`, on whichever
  engine is configured. It saves each turn's input and its `TurnResult.new_messages`, and
  restarts or resumes an agent with them as `AgentSpec.initial_messages`, once per start, not
  every turn.
- **Flowgentic as a second agent backend.** A `FlowgenticAgentBackend(AgentBackend)` in
  Flowgentic's package runs each turn with Flowgentic's loop (`LoopRunner` or LangGraph). It maps
  `AgentSpec` to its own agent definition, `options` to a `FlowgenticAgentOptions` of its own, and
  its result to `TurnResult`. Applications keep the same `AITask(agent_id)` whatever the engine.
  Build it when there is a user for it.

## Why RHAPSODY does not salt agent IDs

An alternative, having RHAPSODY salt each agent ID per session, was considered and not adopted.
The owner names agents, and RHAPSODY does not rewrite IDs, because:

- Flowgentic needs IDs that stay the same across processes and allocations: a salted ID would
  differ from the one the owner stored.
- Logs, traces and telemetry would carry IDs that match nothing the owner knows.
- RHAPSODY already refuses a duplicate of a live agent on a backend, so a collision fails loudly
  instead of mixing two agents.

The owner (AUTONMI, or the Flowgentic campaign) guarantees unique IDs. If two sessions ever share
one engine runtime, a prefix is the fix, and the original ID is what RHAPSODY reports back.
