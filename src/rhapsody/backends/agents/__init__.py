"""Agent backends for Rhapsody (experimental).

An agent backend starts long-lived agents and runs their turns: each turn is an ``AITask`` with
``agent_id`` set, submitted through a ``Session`` like any other task. The contract every engine
implements is :mod:`rhapsody.backends.agents.contract`, and its types are in
:mod:`rhapsody.backends.agents.config`; neither imports an engine. The Dragon engines are
:mod:`rhapsody.backends.agents.dragon` and :mod:`rhapsody.backends.agents.dragon_batch`, which runs
Dragon's agents through Dragon's own agent batch API.
"""

from __future__ import annotations

from .config import AgentSpec
from .config import MCPServer
from .config import ToolCall
from .config import TurnResult
from .contract import USAGE_KEYS
from .contract import AgentBackend
from .contract import AgentState

__all__: list[str] = [
    "USAGE_KEYS",
    "AgentBackend",
    "AgentSpec",
    "AgentState",
    "MCPServer",
    "ToolCall",
    "TurnResult",
]

try:
    from .dragon import DragonAgentBackend  # noqa: F401
    from .dragon import DragonAgentOptions  # noqa: F401

    __all__ += ["DragonAgentBackend", "DragonAgentOptions"]
except ImportError:  # pragma: no cover - an optional dependency of the backend is missing
    pass

try:
    from .dragon_batch import DragonBatchAgentBackend  # noqa: F401

    __all__ += ["DragonBatchAgentBackend"]
except ImportError:  # pragma: no cover - an optional dependency of the backend is missing
    pass
