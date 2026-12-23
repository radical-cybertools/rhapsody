"""Backend subsystem for Rhapsody.

This module provides execution backends for running scientific workflows on various computing
infrastructures.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING
from typing import Any

from rhapsody.api import Session

from .base import BaseBackend
from .constants import StateMapper
from .constants import TasksMainStates
from .discovery import BackendRegistry
from .discovery import discover_backends
from .discovery import get_backend

# Import all execution backends for convenient access
from .execution import ConcurrentExecutionBackend

__all__ = [
    "BackendRegistry",
    "get_backend",
    "discover_backends",
    "BaseBackend",
    "Session",
    "TasksMainStates",
    "StateMapper",
    "ConcurrentExecutionBackend",
]

# Try to import optional execution backends
try:
    from .execution import DaskExecutionBackend  # noqa: F401

    __all__.append("DaskExecutionBackend")
except ImportError:
    pass

try:
    from .execution import DragonExecutionBackend  # noqa: F401

    __all__.append("DragonExecutionBackend")
except ImportError:
    pass

try:
    from .execution import DragonNativeExecutionBackend  # noqa: F401

    __all__.append("DragonNativeExecutionBackend")
except ImportError:
    pass

try:
    from .execution import OrbitExecutionBackend  # noqa: F401

    __all__.append("OrbitExecutionBackend")
except ImportError:
    pass

# Try to import optional agent backends. Dragon's agent package does not import
# dragon.ai.inference, so these load with the package, as the execution backends do.
try:
    from .agents import DragonAgentBackend  # noqa: F401

    __all__.append("DragonAgentBackend")
except ImportError:
    pass

try:
    from .agents import DragonBatchAgentBackend  # noqa: F401

    __all__.append("DragonBatchAgentBackend")
except ImportError:
    pass

# Optional AI (inference) backends load on first use, not with this package. Importing one
# imports dragon.ai.inference, whose llm_engine sets DRAGON_PATCH_MP to "" at import; the
# processes a program starts afterwards through Dragon's multiprocessing bridge then lack
# Dragon's start method. A plain `import rhapsody` must not do that.
_LAZY_BACKENDS = {"DragonVllmInferenceBackend": ".ai.vllm"}

if TYPE_CHECKING:
    # Type checkers and IDEs see the real class; nothing is imported at run time.
    from .ai.vllm import DragonVllmInferenceBackend  # noqa: F401
else:
    # Hidden from type checkers: a module __getattr__ would make every unknown name, typos
    # included, type-check as Any.
    def __getattr__(name: str) -> Any:
        """Import an optional AI backend the first time it is asked for.

        If the backend cannot be imported, for example because an optional dependency is
        missing, the name is missing, as it was when the backend loaded with the package:
        ``hasattr`` returns False and ``getattr`` with a default returns the default. The
        AttributeError is chained from the ImportError, which says what failed.
        """
        if name in _LAZY_BACKENDS:
            try:
                module = importlib.import_module(_LAZY_BACKENDS[name], __name__)
            except ImportError as exc:
                raise AttributeError(
                    f"module {__name__!r} has no attribute {name!r}: "
                    f"it could not be imported ({exc})"
                ) from exc
            value = getattr(module, name)
            globals()[name] = value
            return value
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """List the lazily loaded backends too, before their first use."""
    return sorted(set(globals()) | set(_LAZY_BACKENDS))
