"""rhapsody.backends.agents.contract: the engine-neutral agent contract never needs Dragon.

The contract (``contract.py``) and its types (``config.py``) are what a second engine, such as a
Flowgentic backend in Flowgentic's own package, implements. So they must import, and work, where
Dragon is not installed, and must not import Dragon themselves (D1, D7).
"""

import ast
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

import rhapsody.backends.agents as agents_package
from rhapsody.backends.agents import contract
from rhapsody.backends.agents.contract import USAGE_KEYS
from rhapsody.backends.agents.contract import AgentBackend
from rhapsody.backends.agents.contract import AgentState

AGENTS_DIR = Path(agents_package.__file__).parent
NEUTRAL_MODULES = ("contract.py", "config.py")
# The package's modules that are Dragon's: the neutral modules must not import them either.
DRAGON_SIBLINGS = ("dragon", "_experimental")


def run_without_dragon(code: str) -> subprocess.CompletedProcess:
    """Run ``code`` in a fresh interpreter in which every ``dragon`` import fails, as it does where
    Dragon is not installed (``sys.modules["dragon"] = None`` makes it raise ImportError).

    Blocking is needed because ``import rhapsody`` itself loads the Dragon execution backends
    when Dragon is installed, so "no dragon module was loaded" cannot be observed otherwise.
    """
    prelude = 'import sys\nsys.modules["dragon"] = None\n'
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    return subprocess.run(
        [sys.executable, "-c", prelude + textwrap.dedent(code)],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )


def imported_modules(path: Path) -> list[tuple[str, int]]:
    """Every module name ``path`` imports, as ``(name, level)``; level > 0 is relative."""
    found = []
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if isinstance(node, ast.Import):
            found += [(alias.name, 0) for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            found.append((module, node.level))
            if not module:  # "from . import x": x is the module
                found += [(alias.name, node.level) for alias in node.names]
    return found


# --------------------------------------------------------------------------- neutrality


def test_contract_and_types_import_and_work_without_dragon():
    result = run_without_dragon(
        """
        import dataclasses
        import inspect

        import rhapsody.backends.agents as agents
        from rhapsody.backends.agents import config
        from rhapsody.backends.agents import contract

        for cls in (config.AgentSpec, config.TurnResult, config.MCPServer):
            assert inspect.isclass(cls) and dataclasses.is_dataclass(cls), cls
        assert inspect.isabstract(contract.AgentBackend)
        assert agents.AgentSpec is config.AgentSpec
        assert agents.AgentBackend is contract.AgentBackend
        spec = config.AgentSpec(agent_id="analyst-0")
        assert spec.agent_id == "analyst-0"
        loaded = [m for m, v in sys.modules.items() if m.split(".")[0] == "dragon" and v]
        assert loaded == [], loaded
        print("contract-ok")
        """
    )

    assert result.returncode == 0, result.stderr
    assert "contract-ok" in result.stdout


@pytest.mark.parametrize("module", NEUTRAL_MODULES)
def test_neutral_module_imports_no_dragon(module):
    path = AGENTS_DIR / module
    assert path.is_file(), f"{path} is missing"

    imports = imported_modules(path)

    dragon = [name for name, level in imports if level == 0 and name.split(".")[0] == "dragon"]
    siblings = [
        name for name, level in imports if level == 1 and name.split(".")[0] in DRAGON_SIBLINGS
    ]
    assert dragon == [] and siblings == [], (dragon, siblings)


def test_package_exports_the_contract_unconditionally():
    for name in (
        "AgentBackend",
        "AgentSpec",
        "AgentState",
        "MCPServer",
        "ToolCall",
        "TurnResult",
        "USAGE_KEYS",
    ):
        assert name in agents_package.__all__, name
        assert getattr(agents_package, name) is not None, name


# --------------------------------------------------------------------------- AgentBackend


def test_usage_keys_are_the_inference_backends_keys_plus_model_calls_and_partial():
    assert USAGE_KEYS == (
        "prompt_tokens",
        "output_tokens",
        "cached_prompt_tokens",
        "model_calls",
        "partial",
    )


def test_agent_backend_requires_the_agent_lifecycle_methods():
    required = {"start_agents", "stop_agents", "agent_state", "agents"}

    assert required <= AgentBackend.__abstractmethods__


def test_agent_backend_provides_the_task_plumbing():
    plumbing = {"task_state_cb", "get_task_states_map", "build_task"}

    assert plumbing.isdisjoint(AgentBackend.__abstractmethods__)


def test_agent_state_names():
    assert [state.name for state in AgentState] == [
        "STARTING",
        "ALIVE",
        "STOPPING",
        "STOPPED",
        "DEAD",
    ]


def test_contract_docstring_states_every_decision():
    doc = contract.__doc__ or ""

    for decision in ("D1", "D2", "D3", "D4", "D5", "D6", "D7"):
        assert f"**{decision}" in doc, decision
