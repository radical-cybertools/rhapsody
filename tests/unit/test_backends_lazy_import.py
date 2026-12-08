"""Importing rhapsody leaves the optional AI backends, and dragon.ai.inference, unimported.

Dragon's ``dragon/ai/inference/llm_engine.py`` sets ``DRAGON_PATCH_MP`` to ``""`` when it is
imported. As a side effect of ``import rhapsody``, that stopped every process a program later
started through Dragon's multiprocessing bridge from getting Dragon's start method
(radical-cybertools/rhapsody#159). The vLLM backend now loads on first use.

The import checks run in a fresh interpreter, since other tests may already have imported these
modules. The ``DRAGON_PATCH_MP`` check can only catch a regression where ``dragon.ai.inference``
is installed; elsewhere the module check covers it.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import rhapsody

_AI_MODULES = (
    "rhapsody.backends.ai",
    "rhapsody.backends.ai.config",
    "rhapsody.backends.ai.vllm",
    "dragon.ai.inference",
)

_PROBE = f"""
import json, os, sys
import rhapsody
import rhapsody.backends
listed = "DragonVllmInferenceBackend" in dir(rhapsody.backends)
print(json.dumps({{
    "imported": [m for m in {_AI_MODULES!r} if m in sys.modules],
    "dragon_patch_mp": os.environ.get("DRAGON_PATCH_MP"),
    "listed": listed,
}}))
"""

# The vLLM backend's dependencies are missing: aiohttp is blocked, as if it were not installed.
_MISSING_DEPS_PROBE = """
import json, sys
sys.modules["aiohttp"] = None
import rhapsody.backends

name = "DragonVllmInferenceBackend"

def outcome(fn):
    try:
        return {"value": repr(fn())}
    except BaseException as exc:
        cause = exc.__cause__
        return {
            "raised": type(exc).__name__,
            "cause_is_import_error": isinstance(cause, ImportError),
            "cause_text": str(cause),
        }

def from_import():
    from rhapsody.backends import DragonVllmInferenceBackend  # noqa: F401

print(json.dumps({
    "hasattr": outcome(lambda: hasattr(rhapsody.backends, name)),
    "getattr_default": outcome(lambda: getattr(rhapsody.backends, name, None)),
    "attribute": outcome(lambda: getattr(rhapsody.backends, name)),
    "from_import": outcome(from_import),
    "listed": name in dir(rhapsody.backends),
}))
"""


def _run_fresh(code):
    """Run ``code`` in a fresh interpreter on this source tree; return its last line as JSON."""
    env = {k: v for k, v in os.environ.items() if k != "DRAGON_PATCH_MP"}
    src = str(Path(rhapsody.__file__).resolve().parents[1])
    env["PYTHONPATH"] = os.pathsep.join(p for p in (src, env.get("PYTHONPATH")) if p)
    out = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    return json.loads(out.stdout.strip().splitlines()[-1])


@pytest.fixture(scope="module")
def fresh_import():
    """What a fresh ``import rhapsody`` imports, and what it leaves in DRAGON_PATCH_MP."""
    return _run_fresh(_PROBE)


@pytest.fixture(scope="module")
def missing_deps():
    """How ``rhapsody.backends`` answers for the vLLM backend when its dependencies are missing."""
    return _run_fresh(_MISSING_DEPS_PROBE)


def test_import_rhapsody_does_not_import_ai_backends(fresh_import):
    assert fresh_import["imported"] == []


def test_import_rhapsody_leaves_dragon_patch_mp_unset(fresh_import):
    assert fresh_import["dragon_patch_mp"] is None


def test_vllm_backend_still_importable_from_backends():
    pytest.importorskip("aiohttp")
    from rhapsody.backends import DragonVllmInferenceBackend
    from rhapsody.backends.ai import vllm

    assert DragonVllmInferenceBackend is vllm.DragonVllmInferenceBackend


def test_unknown_backend_attribute_raises_attribute_error():
    import rhapsody.backends

    assert not hasattr(rhapsody.backends, "NoSuchBackend")
    with pytest.raises(AttributeError, match="NoSuchBackend"):
        rhapsody.backends.NoSuchBackend  # noqa: B018


def test_dir_lists_vllm_backend_before_first_use(fresh_import):
    # The probe calls dir() before it lists the imported modules: dir() imports nothing.
    assert fresh_import["listed"] is True
    assert fresh_import["imported"] == []


def test_missing_dependencies_hasattr_is_false(missing_deps):
    assert missing_deps["hasattr"] == {"value": "False"}


def test_missing_dependencies_getattr_returns_default(missing_deps):
    assert missing_deps["getattr_default"] == {"value": "None"}


def test_missing_dependencies_attribute_error_chains_the_import_error(missing_deps):
    failure = missing_deps["attribute"]
    assert failure["raised"] == "AttributeError"
    assert failure["cause_is_import_error"] is True
    assert "aiohttp" in failure["cause_text"]


def test_missing_dependencies_from_import_raises_import_error(missing_deps):
    assert missing_deps["from_import"]["raised"] == "ImportError"


def test_missing_dependencies_dir_still_lists_vllm_backend(missing_deps):
    assert missing_deps["listed"] is True
