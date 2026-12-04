"""Test suites that packages built on RHAPSODY run against their own backends (experimental).

- :mod:`rhapsody.testing.agents`: the agent-backend conformance suite.
- :mod:`rhapsody.testing.echo_agent`: ``EchoAgentBackend``, a small agent engine that passes it.

They need pytest and pytest-asyncio: ``pip install 'rhapsody-py[testing]'``. Importing
``rhapsody`` does not import this package.
"""
