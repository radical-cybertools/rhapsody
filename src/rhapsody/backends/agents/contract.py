"""The engine-neutral contract of RHAPSODY's agent backends (experimental).

An agent backend starts long-lived agents and runs their turns. A turn is an ``AITask`` with
``agent_id`` set, submitted through a ``Session`` like any other task. RHAPSODY owns this contract
and its types; each engine implements it by subclassing :class:`AgentBackend`. Dragon's agents
on the Dragon Batch runtime (:class:`~rhapsody.backends.agents.dragon.DragonAgentBackend`) are
the first engine. A Flowgentic or LangGraph engine can be the next, in its own package. This
module and :mod:`rhapsody.backends.agents.config` import nothing from any engine.

The decisions below bind every implementation, whether a person or an agent writes it.

**D1 Types.** RHAPSODY owns :class:`~rhapsody.backends.agents.config.AgentSpec`,
:class:`~rhapsody.backends.agents.config.TurnResult` and
:class:`~rhapsody.backends.agents.config.MCPServer`. A backend maps them to its engine's types
and never exposes the engine's types in its API. Engine-only settings go in a typed options
object of the backend's own (``AgentSpec.options``), for example ``DragonAgentOptions``.

**D2 Turns.**

- One turn per agent is in flight at a time; later turns of the agent wait in submit order.
  Agents run in parallel with each other.
- Every turn accepted or refused ends DONE or FAILED; a FAILED turn has ``task["exception"]``.
- ``task["response"]`` is the answer, and ``task["usage"]`` a dict with the keys
  :data:`USAGE_KEYS` (or None if the engine reports none).
- ``task["return_value"]`` is a RHAPSODY ``TurnResult`` only for a turn the engine ran. It is
  None for a turn refused, or failed before or outside the engine (an unknown or stopped agent,
  a turn queued when its agent stopped, a session that died before the turn reached it).

**D3 Status.** A turn's status is its task's final state. ``TurnResult`` has no status field; its
``ok`` property is ``error is None``. A turn the engine ran ends answered, failed, or suspended on
tool calls for the owner to run (as Flowgentic's ``Suspended``).

- A suspended turn ends DONE with ``TurnResult.pending_tool_calls`` set, so ``suspended`` is True:
  one :class:`~rhapsody.backends.agents.config.ToolCall` (``id``, ``name``, ``arguments``) per
  call. Its ``answer``, ``error`` and ``task["response"]`` are None, and ``session_ended`` is
  False. Its ``new_messages`` end with the assistant's message that made the calls, then the
  results of those the engine ran: the pending calls are that message's calls with no result,
  with the same ids.
- A pending call's id is unique within the agent's conversation, also after a restart from it,
  so a result never matches a later call. ``arguments`` are the model's JSON, parsed as an object.
  An engine never suspends on a call whose arguments are not a JSON object: it sends the error
  back to the model, or fails the turn.
- The agent then waits for the results, for as long as the owner takes. The suspended turn has
  ended, so a waiting agent holds no turn slot and costs only memory: ``turn_timeout`` bounds a
  turn, not the wait, and the owner ends a wait with ``stop_agents``. The agent's next turn hands
  the results back: an ``AITask`` with ``prompt=None`` and ``tool_results``, one tool message per
  pending call (``{"role": "tool", "tool_call_id": <id>, "content": <str>}``), in any order. It is
  a new task with a new ``uid``: a ``Session`` takes a task with the suspended turn's ``uid`` for
  that turn again. The engine adds the results to the conversation and goes on in that turn, which
  ends answered, failed or suspended again; its ``new_messages`` start after the results.
- A turn that does not fit ends FAILED without a ``TurnResult``, and the agent waits as before: a
  prompt while the agent waits, results while it waits for none, or results that miss a pending
  call or name another. Whether a turn fits is decided when it runs, after the agent's earlier
  turns, so a prompt queued behind a turn that suspends fails. Send results again, with a new
  ``uid``, only after a results turn ended FAILED: the agent still waits for the same calls. After
  one ended DONE, it waits for none of them.
- An engine that takes ``initial_messages`` and suspends turns starts an agent whose history ends
  with tool calls that have no results waiting for those results. An engine that never suspends
  a turn refuses such a history (D5): no turn could hand the results back.
- Which calls suspend a turn, instead of running in it, is the engine's choice until the owner
  can name the tools it runs, with an ``AgentSpec`` field (planned). An engine that never suspends
  a turn fails every turn with ``tool_results``. The Dragon backend never suspends one: Dragon runs
  an agent's tools inside its turn.
- Flowgentic's ``Interrupted`` (a stop for a person's input, not a tool call) is outside D3 and
  stays reserved.

**D4 IDs.** The owner of the agents (AUTONMI, or a Flowgentic campaign) names them, and RHAPSODY
uses each ID as given. It never rewrites or salts an ID: an ID must stay the same across
processes and in logs and traces, so the owner keeps IDs unique.

- ``start_agents`` takes ``AgentSpec`` objects only (else ``TypeError``) and raises ``ValueError``
  on one ID twice in the call; in both cases no agent starts.
- An ID whose agent is live (not DEAD or STOPPED) is refused, and reported for that agent.
- ``stop_agents`` with an ID that names no agent raises ``ValueError``.
- ``TurnResult.turn`` counts turns since this start of the agent: a restarted or resumed agent
  begins again at 0. Owners key turns by the task's ``uid``.
- A turn sent again runs again, model calls and tools included, unless a ``Session`` catches it.
  A ``Session`` attaches a turn whose uid it holds (a running turn, or one of the ended turns it
  keeps, the last ``retained_tasks``, failed ones included) to that turn and does not send it.
  Elsewhere, for example through a new ``Session`` in a new process after the owner restarts, the
  turn reaches the engine. The contract gives an engine no key to recognise it, so today's
  engines run it as a new turn; the Dragon backend refuses it while the first is still queued or
  running there. An owner that must not run a turn twice checks its own record before it sends
  the turn again.
- Reserved: a key the owner chooses for each turn (it may be the uid), honoured by every engine
  across restarts of the agent, so that a turn sent again gets the first run's result instead of
  running again.

**D5 Fields a backend cannot honour.** For any field, not only ``initial_messages``, a backend
refuses a non-default value it cannot honour: ``start_agents`` reports that agent as not started,
with a ``NotImplementedError`` that says why. A backend never ignores such a value silently.

- The Dragon backend refuses ``initial_messages`` until Dragon's own ``AgentSpec`` takes a
  starting history (upstream request U11).
- A Flowgentic backend may refuse, for example, per-agent ``mcp_servers``.
- ``tools`` is a reference that the engine interprets, such as ``"package.module:attribute"``.

**D6 Cancel.** A backend may refuse to cancel one turn: ``cancel_task`` then returns False, logs
why, and the turn goes on. ``stop_agents`` is the guaranteed way to end an agent and its turns.

- An agent started again begins from its ``AgentSpec.initial_messages``, never from the
  conversation it had before the stop. To go on from that conversation, the owner keeps it as
  the agent's turns end DONE: each turn's input (its prompt as a user message, or its
  ``tool_results``, D3), then its ``TurnResult.new_messages``. It starts the agent again with that
  as ``initial_messages``.
- On Dragon, until U11, that conversation cannot be restored: the Dragon backend refuses
  ``initial_messages`` (D5), so the agent starts again with an empty one. An owner keeps the
  conversation anyway, to rebuild the agent once Dragon takes a starting history.

**D7 Dependencies.** A new engine's backend lives in its own package and subclasses
:class:`AgentBackend`; RHAPSODY never imports it. It passes the shared test suite
``rhapsody.testing.agents.AgentBackendConformance``. See ``docs/execution/agent-backends.md``.
"""

from __future__ import annotations

import enum
from abc import abstractmethod
from collections.abc import Iterable
from typing import Any
from typing import Callable

from ..base import BaseBackend
from ..constants import StateMapper
from .config import AgentSpec

#: The keys of a turn's ``usage`` dict: the inference backend's token counts, the number of
#: model calls, and ``partial`` (True when a call reported no counts, so the sums undercount).
USAGE_KEYS = ("prompt_tokens", "output_tokens", "cached_prompt_tokens", "model_calls", "partial")


class AgentState(enum.Enum):
    """Lifecycle of one agent on an :class:`AgentBackend`."""

    STARTING = "STARTING"  # being started
    ALIVE = "ALIVE"  # started; takes turns
    STOPPING = "STOPPING"  # stop_agents() or shutdown() is closing it
    STOPPED = "STOPPED"  # closed by stop_agents() or shutdown()
    DEAD = "DEAD"  # failed to start, or its engine ended it


class AgentBackend(BaseBackend):
    """Base class of every agent backend; the decisions it binds are in this module's docstring.

    A subclass implements the agent lifecycle (:meth:`start_agents`, :meth:`stop_agents`,
    :meth:`agent_state`, :attr:`agents`) and the backend methods (``submit_tasks``,
    ``cancel_task``, ``shutdown``, ``state``). The task plumbing every engine needs is here: the
    default task states, the task callback, and a no-op ``build_task``.

    Args:
        name: The backend's name; turns name it in ``backend``.
    """

    def __init__(self, name: str) -> None:
        super().__init__(name=name)
        StateMapper.register_backend_tasks_states_with_defaults(self.name)
        self._callback_func: Callable[[dict, str], None] = lambda task, state: None

    # ------------------------------------------------------------------ the agent lifecycle

    @abstractmethod
    async def start_agents(self, specs: Iterable[AgentSpec]) -> dict[str, BaseException]:
        """Start one agent per spec and wait until each has started or failed.

        An engine may instead return once each start is submitted, when its own runtime does not
        report a start (Dragon's ``start_agents`` does not): an agent that then fails to start
        fails its first turn.

        Args:
            specs: The agents' ``AgentSpec`` objects.

        Returns:
            ``{agent_id: exception}`` for each agent that did not start; empty if all started.

        Raises:
            TypeError: If a spec is not an ``AgentSpec``; no agent is started.
            ValueError: If two specs share an ``agent_id``; no agent is started.
        """

    @abstractmethod
    async def stop_agents(
        self, agent_ids: Iterable[str] | None = None, timeout: float | None = None
    ) -> dict[str, BaseException]:
        """Stop agents; every turn they hold has ended DONE or FAILED when this returns.

        Their queued turns end FAILED ("agent stopped"). A running turn may finish until
        ``timeout``, and then ends FAILED.

        Args:
            agent_ids: The agents to stop; ``None`` stops all.
            timeout: Seconds running turns may take; ``None`` means the backend's default.

        Returns:
            ``{agent_id: exception}`` for each agent the engine could not close cleanly.

        Raises:
            ValueError: If an id names no agent.
        """

    @abstractmethod
    def agent_state(self, agent_id: str) -> AgentState | None:
        """The agent's state, or None if no agent has that id."""

    @property
    @abstractmethod
    def agents(self) -> dict[str, AgentState]:
        """A copy of every agent's state."""

    # ------------------------------------------------------------------ helpers for engines

    @staticmethod
    def _check_specs(specs: Iterable[Any]) -> list[AgentSpec]:
        """The specs as a list, checked as D4 requires before any agent starts.

        Raises:
            TypeError: If a spec is not an ``AgentSpec``.
            ValueError: If two specs share an ``agent_id``.
        """
        specs = list(specs)
        wrong = sorted(
            {type(spec).__qualname__ for spec in specs if not isinstance(spec, AgentSpec)}
        )
        if wrong:
            raise TypeError(
                "start_agents takes rhapsody.backends.agents.AgentSpec objects, got "
                + ", ".join(wrong)
            )
        seen: set[str] = set()
        twice: set[str] = set()
        for spec in specs:
            (twice if spec.agent_id in seen else seen).add(spec.agent_id)
        if twice:
            raise ValueError(f"duplicate agent_id in one start_agents call: {sorted(twice)}")
        return specs

    # ------------------------------------------------------------------ task plumbing

    def task_state_cb(self, task: dict, state: str) -> None:
        self._callback_func(task, state)

    def get_task_states_map(self) -> StateMapper:
        return StateMapper(self.name)

    def build_task(self, task: dict) -> None:
        """No-op: a turn needs no building."""
