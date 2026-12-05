"""rhapsody.backends.agents.config: RHAPSODY's own agent types (AgentSpec, TurnResult, MCPServer).

They are plain dataclasses that no engine owns (D1). ``AgentSpec`` checks what every engine relies
on when it is built; an engine checks the rest when it starts the agent (D5).
"""

import dataclasses

import pytest

from rhapsody.backends.agents import config
from rhapsody.backends.agents.config import AgentSpec
from rhapsody.backends.agents.config import MCPServer
from rhapsody.backends.agents.config import ToolCall
from rhapsody.backends.agents.config import TurnResult

# A turn with one tool call, in the shape Dragon's agent loop records it
# (dragon/ai/agent/reasoning/tool_dispatcher.py): the assistant's call has no content, the tool's
# result carries the tool's name, and the final answer comes last.
TOOL_CALL_TURN = [
    {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "call00001",
                "type": "function",
                "function": {"name": "lookup", "arguments": '{"run": 12}'},
            }
        ],
    },
    {"role": "tool", "tool_call_id": "call00001", "name": "lookup", "content": '{"ok": true}'},
    {"role": "assistant", "content": "Run 12 converged."},
]


# --------------------------------------------------------------------------- exports


def test_config_exports_only_rhapsody_types():
    assert sorted(config.__all__) == ["AgentSpec", "MCPServer", "ToolCall", "TurnResult"]
    for name in config.__all__:
        assert getattr(config, name).__module__ == "rhapsody.backends.agents.config", name


# --------------------------------------------------------------------------- AgentSpec


def test_agent_spec_defaults():
    spec = AgentSpec(agent_id="analyst-0")

    assert (spec.role, spec.tools, spec.mcp_servers) == ("", None, [])
    assert (spec.max_tool_call_iterations, spec.turn_timeout) == (20, 600.0)
    assert (spec.initial_messages, spec.options) == ([], None)


def test_agent_spec_turn_timeout_none_means_no_limit():
    assert AgentSpec(agent_id="a0", turn_timeout=None).turn_timeout is None


@pytest.mark.parametrize("agent_id", ["", "   ", None, 7])
def test_agent_spec_rejects_an_agent_id_that_is_not_a_non_empty_string(agent_id):
    with pytest.raises(ValueError, match="agent_id"):
        AgentSpec(agent_id=agent_id)


def test_agent_spec_has_no_engine_only_fields():
    names = {f.name for f in dataclasses.fields(AgentSpec)}

    assert names == {
        "agent_id",
        "role",
        "tools",
        "mcp_servers",
        "max_tool_call_iterations",
        "turn_timeout",
        "initial_messages",
        "options",
    }


def test_agent_spec_refuses_a_system_message_in_the_history():
    with pytest.raises(ValueError, match=r"AgentSpec\.role"):
        AgentSpec(agent_id="a0", initial_messages=[{"role": "system", "content": "be brief"}])


@pytest.mark.parametrize("role", ["bot", None, ""])
def test_agent_spec_refuses_an_unknown_message_role(role):
    with pytest.raises(ValueError, match="role"):
        AgentSpec(agent_id="a0", initial_messages=[{"role": role, "content": "hi"}])


@pytest.mark.parametrize("message", ["hello", ("user", "hello"), None])
def test_agent_spec_refuses_a_message_that_is_not_a_dict(message):
    with pytest.raises(ValueError, match="dict"):
        AgentSpec(agent_id="a0", initial_messages=[message])


def test_agent_spec_refuses_a_history_that_is_not_a_list():
    with pytest.raises(ValueError, match="list"):
        AgentSpec(agent_id="a0", initial_messages="hello")


@pytest.mark.parametrize("role", ["user", "tool"])
def test_agent_spec_refuses_a_user_or_tool_message_without_string_content(role):
    with pytest.raises(ValueError, match="content"):
        AgentSpec(agent_id="a0", initial_messages=[{"role": role, "content": None}])


def test_agent_spec_refuses_an_assistant_message_with_neither_content_nor_tool_calls():
    with pytest.raises(ValueError, match="tool_calls"):
        AgentSpec(agent_id="a0", initial_messages=[{"role": "assistant", "content": None}])


def test_agent_spec_takes_an_assistant_message_with_tool_calls_and_no_content_key():
    call = {"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{}"}}
    history = [{"role": "user", "content": "go"}, {"role": "assistant", "tool_calls": [call]}]

    assert AgentSpec(agent_id="a0", initial_messages=history).initial_messages == history


def test_agent_spec_takes_a_history_that_ends_with_tool_calls_pending():
    """A conversation saved while a turn waited for its tool results: the last assistant
    message has tool calls and no tool message answers them."""
    history = [{"role": "user", "content": "Did run 12 converge?"}, TOOL_CALL_TURN[0]]

    assert AgentSpec(agent_id="a0", initial_messages=history).initial_messages == history


@pytest.mark.parametrize("call_id", ["toolu_01XyZ9", "call-7f3a", "0", "chatcmpl-tool-9:1"])
def test_agent_spec_keeps_tool_call_ids_from_another_engine(call_id):
    history = [
        {"role": "user", "content": "Did run 12 converge?"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [{**TOOL_CALL_TURN[0]["tool_calls"][0], "id": call_id}],
        },
        {**TOOL_CALL_TURN[1], "tool_call_id": call_id},
    ]

    spec = AgentSpec(agent_id="a0", initial_messages=history)

    assert spec.initial_messages[1]["tool_calls"][0]["id"] == call_id
    assert spec.initial_messages[2]["tool_call_id"] == call_id


@pytest.mark.parametrize(
    "message,match",
    [
        ({"role": "assistant", "content": None, "tool_calls": "lookup"}, "not a list"),
        ({"role": "assistant", "content": None, "tool_calls": [{"function": {"name": "f"}}]}, "id"),
        (
            {"role": "assistant", "content": None, "tool_calls": [{"id": " ", "function": {}}]},
            "id",
        ),
        ({"role": "assistant", "content": None, "tool_calls": [{"id": "c1"}]}, "function name"),
        ({"role": "assistant", "content": "x", "tool_calls": ["c1"]}, "id"),
        ({"role": "tool", "content": "{}"}, "tool_call_id"),
        ({"role": "tool", "tool_call_id": "", "content": "{}"}, "tool_call_id"),
    ],
    ids=[
        "calls-not-a-list",
        "no-id",
        "blank-id",
        "no-name",
        "call-not-a-dict",
        "no-call-id",
        "blank-call-id",
    ],
)
def test_agent_spec_refuses_tool_calls_and_results_without_their_ids(message, match):
    with pytest.raises(ValueError, match=match):
        AgentSpec(agent_id="a0", initial_messages=[{"role": "user", "content": "go"}, message])


def test_agent_spec_names_the_bad_message_index():
    history = [{"role": "user", "content": "hi"}, {"role": "system", "content": "x"}]

    with pytest.raises(ValueError, match=r"initial_messages\[1\]"):
        AgentSpec(agent_id="a0", initial_messages=history)


def test_new_messages_of_a_turn_start_a_new_agent_unchanged():
    """A saved conversation (the user's messages plus each turn's ``new_messages``) is a valid
    starting history: the round trip a resumed agent takes."""
    turn = TurnResult(
        agent_id="a0",
        turn=0,
        answer="Run 12 converged.",
        error=None,
        new_messages=TOOL_CALL_TURN,
    )
    history = [{"role": "user", "content": "Did run 12 converge?"}, *turn.new_messages]

    spec = AgentSpec(agent_id="a0", initial_messages=history)

    assert spec.initial_messages == history


# --------------------------------------------------------------------------- TurnResult


def test_turn_result_ok_without_error():
    result = TurnResult(agent_id="a0", turn=0, answer="yes", error=None)

    assert result.ok
    assert (result.new_messages, result.elapsed, result.usage, result.session_ended) == (
        [],
        0.0,
        None,
        False,
    )
    assert (result.pending_tool_calls, result.suspended) == ([], False)


def test_turn_result_not_ok_with_error():
    assert not TurnResult(agent_id="a0", turn=0, answer=None, error="model error").ok


def test_turn_result_has_no_status_field():
    """D3: a turn's status is its task's final state; ``ok`` is derived from ``error``, and
    ``suspended`` from ``pending_tool_calls``."""
    names = {f.name for f in dataclasses.fields(TurnResult)}

    assert names == {
        "agent_id",
        "turn",
        "answer",
        "error",
        "new_messages",
        "elapsed",
        "usage",
        "session_ended",
        "pending_tool_calls",
    }


def test_a_turn_with_pending_tool_calls_is_suspended_and_ok():
    """D3: a suspended turn ended normally: no answer, no error, the calls the owner runs."""
    call = ToolCall(id="call00001", name="lookup", arguments={"run": 12})
    result = TurnResult(
        agent_id="a0",
        turn=0,
        answer=None,
        error=None,
        new_messages=TOOL_CALL_TURN[:1],
        pending_tool_calls=[call],
    )

    assert (result.suspended, result.ok) == (True, True)
    assert result.pending_tool_calls[0].arguments == {"run": 12}


@pytest.mark.parametrize(
    "fields,match",
    [
        ({"answer": "done"}, "no answer"),
        ({"error": "model error"}, "no answer"),
        ({"session_ended": True}, "session"),
        ({"pending_tool_calls": [ToolCall("c1", "f"), ToolCall("c1", "g")]}, "repeat"),
        ({"pending_tool_calls": [{"id": "c1", "name": "f"}]}, "ToolCall"),
        ({"pending_tool_calls": None}, "list"),
        ({"pending_tool_calls": (ToolCall("c1", "f"),)}, "list"),
    ],
    ids=["answer", "error", "session-ended", "repeated-id", "not-a-tool-call", "none", "tuple"],
)
def test_a_suspended_turn_result_has_no_answer_and_distinct_calls(fields, match):
    """D3: a turn with pending tool calls ended neither answered nor failed, and its agent waits."""
    suspended = {"agent_id": "a0", "turn": 0, "answer": None, "error": None}
    suspended["pending_tool_calls"] = [ToolCall("c1", "f"), ToolCall("c2", "f")]

    with pytest.raises(ValueError, match=match):
        TurnResult(**{**suspended, **fields})


def test_tool_call_arguments_default_to_none_given():
    assert ToolCall(id="c1", name="ping").arguments == {}


@pytest.mark.parametrize(
    "fields,match",
    [
        ({"id": "", "name": "f"}, "id"),
        ({"id": None, "name": "f"}, "id"),
        ({"id": "c1", "name": "  "}, "name"),
        ({"id": "c1", "name": "f", "arguments": '{"run": 12}'}, "arguments"),
    ],
)
def test_tool_call_checks_its_fields(fields, match):
    with pytest.raises(ValueError, match=match):
        ToolCall(**fields)


# --------------------------------------------------------------------------- MCPServer


def test_mcp_server_defaults():
    server = MCPServer(url="http://localhost:8000/mcp", alias="sim")

    # token, max_retries and retry_delay are Dragon's MCPServerConfig defaults; timeout None
    # leaves the bound to the backend, which keeps it no shorter than turn_timeout.
    assert (server.token, server.max_retries, server.retry_delay, server.timeout) == (
        None,
        3,
        0.5,
        None,
    )


@pytest.mark.parametrize("timeout", [0.5, 9, 600.0, None])
def test_mcp_server_takes_a_positive_timeout_or_none(timeout):
    server = MCPServer(url="http://localhost:8000/mcp", alias="sim", timeout=timeout)

    assert server.timeout == timeout


@pytest.mark.parametrize(
    "timeout", [0, 0.0, -1.0, float("nan"), float("inf"), -float("inf"), True, "5"]
)
def test_mcp_server_refuses_a_timeout_that_is_not_seconds(timeout):
    with pytest.raises(ValueError, match="timeout"):
        MCPServer(url="http://localhost:8000/mcp", alias="sim", timeout=timeout)


@pytest.mark.parametrize("alias", ["", "  "])
def test_mcp_server_refuses_an_empty_alias(alias):
    with pytest.raises(ValueError, match="alias"):
        MCPServer(url="http://localhost:8000/mcp", alias=alias)
