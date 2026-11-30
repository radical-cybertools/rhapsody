"""rhapsody.backends.agents.config: the one import boundary to Dragon's agent types."""

import importlib
import sys

import pytest

NAMES = ("AgentSpec", "RuntimeOptions", "TurnResult", "MCPServerConfig")


def reload_config():
    import rhapsody.backends.agents.config as config

    return importlib.reload(config)


def test_names_are_none_without_the_dragon_agent_package(monkeypatch):
    # A None entry in sys.modules makes the import raise ImportError, as a missing package does.
    monkeypatch.setitem(sys.modules, "dragon.ai.agent.batch", None)

    config = reload_config()

    assert all(getattr(config, name) is None for name in NAMES)


def test_names_are_dragons_own_types_when_installed():
    batch = pytest.importorskip("dragon.ai.agent.batch")
    agent_config = pytest.importorskip("dragon.ai.agent.config")

    config = reload_config()

    assert config.AgentSpec is batch.AgentSpec
    assert config.RuntimeOptions is batch.RuntimeOptions
    assert config.TurnResult is batch.TurnResult
    assert config.MCPServerConfig is agent_config.MCPServerConfig


def test_all_lists_the_re_exported_names():
    config = reload_config()
    assert sorted(config.__all__) == sorted(NAMES)
