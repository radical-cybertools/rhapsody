"""MCPServer.timeout through Dragon's own MCP client, against a real MCP server.

Dragon gives ``MCPServerConfig.timeout`` to ``fastmcp.Client(timeout=...)``, which bounds every
request on the connection with it, tool calls included. These tests build Dragon's
``MCPServerConfig`` as ``DragonAgentBackend`` does (``_mcp_server_config``), hand it to Dragon's
own MCP client factory (``dragon.ai.agent.batch.runtime._default_mcp_factory``, the one an agent's
turn uses), and call a tool of a local FastMCP server that sleeps longer than the old default of
5 s. The call ends only when the timeout is shorter than the call. A last test shows that
fastmcp's ``client_init_timeout`` (``FASTMCP_CLIENT_INIT_TIMEOUT``) bounds connecting to a server
that never answers, whatever the timeout.

They need Dragon's agent package (``dragon.ai.agent.batch``, Dragon's lux-integration line),
fastmcp and uvicorn, but not the Dragon launcher. CI (PyPI Dragon) skips them. Run::

    PYTHONPATH=$PWD/src python -m pytest tests/integration/test_dragon_agents_mcp_timeout.py

The tests use no pytest-asyncio: each runs its client with ``asyncio.run``.
"""

import asyncio
import os
import socket
import threading
import time

import pytest

pytest.importorskip(
    "dragon.ai.agent.batch", reason="needs Dragon's agent package (dragon.ai.agent.batch)"
)
fastmcp = pytest.importorskip("fastmcp", reason="needs fastmcp, as Dragon's agent package does")
uvicorn = pytest.importorskip("uvicorn", reason="needs uvicorn to serve the test MCP server")

from dragon.ai.agent.batch import runtime as dragon_runtime  # noqa: E402

from rhapsody.backends.agents import AgentSpec  # noqa: E402
from rhapsody.backends.agents import MCPServer  # noqa: E402
from rhapsody.backends.agents.dragon import _dragon_types  # noqa: E402
from rhapsody.backends.agents.dragon import _mcp_server_config  # noqa: E402

pytestmark = pytest.mark.slow

if not hasattr(dragon_runtime, "_default_mcp_factory"):
    pytest.skip("this Dragon has no batch-runtime MCP client factory", allow_module_level=True)

OLD_DEFAULT = 5.0  # MCPServer.timeout before it became None
CALL_SECONDS = OLD_DEFAULT + 1.5  # a tool call longer than the old default


@pytest.fixture(scope="module", autouse=True)
def no_proxy_for_this_host():
    """Keep the client's requests to 127.0.0.1 off any HTTP proxy the node sets."""
    saved = {name: os.environ.get(name) for name in ("NO_PROXY", "no_proxy")}
    for name, value in saved.items():
        os.environ[name] = ",".join(filter(None, [value, "127.0.0.1", "localhost"]))
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@pytest.fixture(scope="module")
def mcp_url():
    """A FastMCP server on this host whose ``sleep`` tool sleeps the seconds it is given."""
    server = fastmcp.FastMCP("slow-tools")

    @server.tool
    async def sleep(seconds: float) -> str:
        await asyncio.sleep(seconds)
        return f"slept {seconds} s"

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    web = uvicorn.Server(uvicorn.Config(server.http_app(), log_level="warning"))
    thread = threading.Thread(target=web.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    deadline = time.monotonic() + 30.0
    while not web.started:
        if not thread.is_alive() or time.monotonic() > deadline:
            pytest.fail("the test MCP server did not start")
        time.sleep(0.05)
    try:
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        web.should_exit = True
        thread.join(10.0)
        sock.close()


def dragon_config(spec: AgentSpec):
    """Dragon's ``MCPServerConfig`` of the spec's only MCP server, as the backend builds it."""
    (server,) = spec.mcp_servers
    return _mcp_server_config(_dragon_types(), server, spec.turn_timeout)


def call_sleep(config, seconds: float) -> tuple[object, float]:
    """Connect Dragon's MCP client as an agent's turn does, then call ``sleep``.

    Connecting must succeed. Returns the call's result, or the exception it raised, and the seconds
    the call took (the connection not included).
    """

    async def run():
        client = dragon_runtime._default_mcp_factory(config)
        await client.start(config.url, config.token)
        try:
            began = time.monotonic()
            try:
                outcome = await client.call_tool(f"{config.alias}__sleep", {"seconds": seconds})
            except Exception as exc:
                outcome = exc
            return outcome, time.monotonic() - began
        finally:
            await client.close()

    return asyncio.run(run())


def test_a_call_longer_than_the_old_default_finishes_by_default(mcp_url):
    spec = AgentSpec("a0", mcp_servers=[MCPServer(url=mcp_url, alias="sim")])
    config = dragon_config(spec)

    assert config.timeout == spec.turn_timeout == 600.0
    outcome, elapsed = call_sleep(config, CALL_SECONDS)
    assert "slept" in str(outcome), repr(outcome)
    assert elapsed >= CALL_SECONDS


def test_the_old_default_ends_that_call(mcp_url):
    """The bug: a timeout of 5 s ends a 6.5 s tool call, not only the connection."""
    spec = AgentSpec("a0", mcp_servers=[MCPServer(url=mcp_url, alias="sim", timeout=OLD_DEFAULT)])
    config = dragon_config(spec)

    outcome, elapsed = call_sleep(config, CALL_SECONDS)

    assert config.timeout == OLD_DEFAULT
    assert isinstance(outcome, Exception), f"the call finished: {outcome!r}"
    assert OLD_DEFAULT - 0.5 <= elapsed < CALL_SECONDS - 0.5, f"{elapsed:.2f} s: {outcome!r}"
    assert "time" in f"{outcome!r} {outcome.__cause__!r}".lower()


def test_no_turn_timeout_leaves_the_call_unbounded(mcp_url):
    spec = AgentSpec("a0", turn_timeout=None, mcp_servers=[MCPServer(url=mcp_url, alias="sim")])
    config = dragon_config(spec)

    assert config.timeout is None
    outcome, _ = call_sleep(config, CALL_SECONDS)
    assert "slept" in str(outcome), repr(outcome)


def test_client_init_timeout_bounds_connecting_to_a_silent_server(monkeypatch):
    """A server that accepts connections and never answers: with the default timeout (the
    turn's 600 s) connecting would take minutes; fastmcp's client_init_timeout ends it."""
    silent = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    silent.bind(("127.0.0.1", 0))
    silent.listen(16)  # the kernel accepts; nothing ever reads or answers
    url = f"http://127.0.0.1:{silent.getsockname()[1]}/mcp"
    monkeypatch.setattr(fastmcp.settings, "client_init_timeout", 1.0)
    spec = AgentSpec("a0", mcp_servers=[MCPServer(url=url, alias="sim", max_retries=1)])
    config = dragon_config(spec)

    async def connect():
        client = dragon_runtime._default_mcp_factory(config)
        await client.start(config.url, config.token)

    began = time.monotonic()
    try:
        with pytest.raises(ConnectionError):
            asyncio.run(connect())
    finally:
        silent.close()

    assert config.timeout == 600.0
    assert time.monotonic() - began < 10.0
