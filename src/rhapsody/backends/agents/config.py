"""Re-export of the ``dragon.ai.agent.batch`` types used by RHAPSODY's agent backend.

Single import boundary: RHAPSODY code and its users take these types from here, never from
``dragon.ai.agent.batch`` directly, as ``rhapsody.backends.ai.config`` does for
``dragon.ai.inference``. Without a Dragon that has the agent package (Dragon's
``lux-integration`` line), every name is ``None``.

- ``AgentSpec``: one agent (id, role, tools, MCP servers, inference queues by hostname, ...).
- ``RuntimeOptions``: limits of the agent runtime shared by the agents of one process.
- ``TurnResult``: the outcome of one turn (answer, error, messages added, elapsed seconds).
- ``MCPServerConfig``: an MCP server whose tools an agent can call.
"""

from __future__ import annotations

try:
    from dragon.ai.agent.batch import AgentSpec
    from dragon.ai.agent.batch import RuntimeOptions
    from dragon.ai.agent.batch import TurnResult
    from dragon.ai.agent.config import MCPServerConfig
except ImportError:
    AgentSpec = None
    RuntimeOptions = None
    TurnResult = None
    MCPServerConfig = None

__all__ = ["AgentSpec", "MCPServerConfig", "RuntimeOptions", "TurnResult"]
