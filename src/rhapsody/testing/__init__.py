"""Test suites that packages built on RHAPSODY run against their own backends (experimental).

- :mod:`rhapsody.testing.agents`: the agent-backend conformance suite. It needs pytest and
  pytest-asyncio: ``pip install 'rhapsody-py[testing]'``.
- :mod:`rhapsody.testing.echo_agent`: ``EchoAgentBackend``, a small agent engine that passes it,
  and ``EchoEngine``, its handles for the suite. It needs neither.

Importing ``rhapsody`` does not import this package.
"""

try:
    import pytest
except ImportError:  # pragma: no cover - depends on the environment
    pass
else:
    # pytest rewrites asserts only in test modules; this makes a failed check show its values.
    pytest.register_assert_rewrite("rhapsody.testing.agents")
