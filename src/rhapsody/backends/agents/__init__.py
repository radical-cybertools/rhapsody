"""Agent backends for Rhapsody (experimental).

An agent backend starts long-lived agents and runs their turns: each turn is an ``AITask``
with ``agent_id`` set, submitted through a ``Session`` like any other task. The agent's types
come from :mod:`rhapsody.backends.agents.config`.
"""

from __future__ import annotations

__all__: list[str] = []
