"""The chat route against vLLM's own code, where vLLM (0.19) is installed; skipped elsewhere.

The route copies vLLM's rules for reading a request, the structured-output schema of
``tool_choice`` and the reading of a ``"required"`` reply; these tests run vLLM's code on the same
inputs and compare. With ``RHAPSODY_CHAT_TEST_MODEL`` set to a model folder (Qwen3-8B), they also
load the model's real tokenizer and vLLM's hermes and qwen3 parsers through
``load_chat_support``, as the backend does.

vLLM is imported when these tests run, not when pytest collects them: importing it adds thousands
of modules to the process, and the larger heap slows allocation-heavy code enough to fail
``test_routing_adds_little_per_event``, which ``pytest tests/unit`` runs earlier, in directory
order.
"""

import copy
import importlib.util
import json
import os
from types import SimpleNamespace

import pytest

if importlib.util.find_spec("vllm") is None or importlib.util.find_spec("transformers") is None:
    pytest.skip("vLLM and transformers are not installed", allow_module_level=True)

from fake_chat import AGENT_REQUEST

from rhapsody.backends.ai.openai_chat import ChatRequestError
from rhapsody.backends.ai.openai_chat import _parse_required
from rhapsody.backends.ai.openai_chat import _vllm_attr
from rhapsody.backends.ai.openai_chat import json_schema_from_tools
from rhapsody.backends.ai.openai_chat import load_chat_support
from rhapsody.backends.ai.openai_chat import read_request


@pytest.fixture(scope="module")
def vllm_api():
    """VLLM's request model, its schema of ``tool_choice`` and its reading of a reply."""
    return SimpleNamespace(
        ChatCompletionRequest=_vllm_attr(
            (
                "vllm.entrypoints.openai.chat_completion.protocol",
                "vllm.entrypoints.openai.protocol",
            ),
            "ChatCompletionRequest",
        ),
        get_json_schema_from_tools=_vllm_attr(
            ("vllm.tool_parsers.utils", "vllm.entrypoints.openai.tool_parsers.utils"),
            "get_json_schema_from_tools",
        ),
        OpenAIServing=_vllm_attr(
            ("vllm.entrypoints.openai.engine.serving", "vllm.entrypoints.openai.serving_engine"),
            "OpenAIServing",
        ),
    )


DEFS_TOOL = {
    "type": "function",
    "function": {
        "name": "put",
        "description": "Put an item.",
        "parameters": {
            "type": "object",
            "properties": {"item": {"$ref": "#/$defs/Item"}},
            "required": ["item"],
            "$defs": {"Item": {"type": "object", "properties": {"id": {"type": "integer"}}}},
        },
    },
}
BARE_TOOL = {"type": "function", "function": {"name": "ping"}}
TOOL_SETS = [AGENT_REQUEST["tools"], [DEFS_TOOL, BARE_TOOL], [BARE_TOOL]]


def vllm_request(api, body):
    return api.ChatCompletionRequest.model_validate(copy.deepcopy(body))


def request_body(tools, tool_choice):
    return {
        "model": "m",
        "messages": [{"role": "user", "content": "go"}],
        "tools": copy.deepcopy(tools),
        "tool_choice": tool_choice,
    }


@pytest.mark.parametrize("tools", TOOL_SETS)
def test_required_schema_is_vllm_s(vllm_api, tools):
    body = request_body(tools, "required")
    ours = json_schema_from_tools("required", read_request(body, tool_call_parser="h").tools)
    expected_request = vllm_request(vllm_api, body)
    theirs = vllm_api.get_json_schema_from_tools(
        expected_request.tool_choice, expected_request.tools
    )
    assert ours == theirs


@pytest.mark.parametrize("tools", TOOL_SETS)
def test_named_tool_schema_is_vllm_s(vllm_api, tools):
    name = tools[0]["function"]["name"]
    body = request_body(tools, {"type": "function", "function": {"name": name}})
    request = read_request(body, tool_call_parser="h")
    expected_request = vllm_request(vllm_api, body)
    theirs = vllm_api.get_json_schema_from_tools(
        expected_request.tool_choice, expected_request.tools
    )
    assert json_schema_from_tools(request.tool_choice, request.tools) == theirs


@pytest.mark.parametrize(
    "content",
    [
        '[{"name": "esmacs_cg", "parameters": {"compound": "c004211"}}]',
        '[{"name": "a", "parameters": {"x": "é"}}, {"name": "b", "parameters": {}}]',
        '[{"name": "a", "parameters": null}]',
        '[{"name": "a"}]',
        '[{"name": "a", "parameters": {}, "extra": 1}]',
        '[{"name": "a", "parameters": {}, "description": "d"}]',
        '[{"name": "a", "parameters": 3}]',
        '[{"name": 1, "parameters": {}}]',
        '[{"parameters": {}}]',
        '{"name": "a", "parameters": {}}',
        "[]",
        "",
        "not json",
        '[{"name": "a", "parameters": {"x": 1}}',
    ],
)
def test_required_reply_is_read_as_vllm_reads_it(vllm_api, content):
    request = vllm_request(vllm_api, request_body(AGENT_REQUEST["tools"], "required"))
    calls, _ = vllm_api.OpenAIServing._parse_tool_calls_from_content(
        request=request,
        tokenizer=None,
        enable_auto_tools=True,
        tool_parser_cls=None,
        content=content,
    )
    assert _parse_required(content) == [(c.name, c.arguments) for c in calls]


@pytest.mark.parametrize(
    "fields",
    [
        {"tool_choice": "auto"},
        {"tools": AGENT_REQUEST["tools"], "tool_choice": "any"},
        {
            "tools": AGENT_REQUEST["tools"],
            "tool_choice": {"type": "function", "function": {"name": "nope"}},
        },
        {"tools": AGENT_REQUEST["tools"], "tool_choice": {"type": "function", "function": {}}},
        {"continue_final_message": True, "add_generation_prompt": True},
        {"seed": 2**63},
        {"seed": -(2**63) - 1},
        {"add_generation_prompt": None},
        {"response_format": {"type": "json_schema", "json_schema": {"schema": {}}}},
    ],
)
def test_requests_vllm_refuses_are_refused(vllm_api, fields):
    body = {"model": "m", "messages": [{"role": "user", "content": "go"}], **fields}
    with pytest.raises(ValueError):
        vllm_request(vllm_api, body)
    with pytest.raises(ChatRequestError):
        read_request(body, tool_call_parser="hermes")


def test_the_agent_request_is_valid_for_vllm(vllm_api):
    vllm_request(vllm_api, AGENT_REQUEST)
    read_request(AGENT_REQUEST, tool_call_parser="hermes")


# ============================================================================
# With the real model: tokenizer, generation config, vLLM's parsers
# ============================================================================

MODEL = os.environ.get("RHAPSODY_CHAT_TEST_MODEL")
needs_model = pytest.mark.skipif(not MODEL, reason="RHAPSODY_CHAT_TEST_MODEL is not set")


@pytest.fixture(scope="module")
def support():
    model = SimpleNamespace(model_name=MODEL, hf_token=None, max_model_len=8192, max_tokens=100)
    try:
        from dragon.ai.inference.protocol import validate_sampling_override
    except ImportError:
        validate_sampling_override = lambda override: override  # noqa: E731
    return load_chat_support(
        model,
        tool_call_parser="hermes",
        reasoning_parser="qwen3",
        validate_sampling=validate_sampling_override,
    )


@needs_model
def test_the_prompt_is_the_template_s_text_tokenized(support):
    prepared = support.prepare(AGENT_REQUEST)
    conversation = read_request(AGENT_REQUEST, tool_call_parser="hermes").conversation
    text = support.tokenizer.apply_chat_template(
        conversation,
        tools=read_request(AGENT_REQUEST, tool_call_parser="hermes").tools,
        tokenize=False,
        add_generation_prompt=True,
        enable_thinking=False,
    )
    assert text.endswith("<|im_start|>assistant\n<think>\n\n</think>\n\n")
    assert '"name": "esmacs_cg"' in text
    assert '<tool_call>\n{"name": "esmacs_cg", "arguments": {"compound": "c004211"}}' in text
    assert prepared.prompt_token_ids == support.tokenizer.encode(text, add_special_tokens=False)
    # Qwen3's tokenizer adds no special tokens: a pre-batch sends the template's text as it is.
    assert support.prepare(AGENT_REQUEST, text_prompt=True).prompt_text == text
    assert prepared.sampling_override["top_k"] == 20  # Qwen3-8B's generation config
    assert prepared.sampling_override["max_tokens"] == 512


@needs_model
def test_auto_tool_calls_and_reasoning_go_through_vllm_s_parsers(support):
    body = copy.deepcopy(AGENT_REQUEST)
    body.pop("tool_choice")
    body["chat_template_kwargs"] = {"enable_thinking": True}
    prepared = support.prepare(body)
    text = (
        "<think>\nc004211 is above 0.35.\n</think>\n\n"
        '<tool_call>\n{"name": "esmacs_cg", "arguments": {"compound": "c004211"}}\n</tool_call>\n'
        '<tool_call>\n{"name": "report", "arguments": {"compounds": ["c051877"]}}\n</tool_call>'
    )
    out = support.reply(
        prepared, text, finish_reason="stop", completion_tokens=40, served_model="Qwen3-8B"
    )
    message = out["choices"][0]["message"]
    assert out["choices"][0]["finish_reason"] == "tool_calls"
    assert message["reasoning"].strip() == "c004211 is above 0.35."
    assert message["content"] is None
    assert [
        (c["function"]["name"], json.loads(c["function"]["arguments"]))
        for c in message["tool_calls"]
    ] == [
        ("esmacs_cg", {"compound": "c004211"}),
        ("report", {"compounds": ["c051877"]}),
    ]
    assert all(c["id"].startswith("chatcmpl-tool-") for c in message["tool_calls"])


@needs_model
@pytest.mark.parametrize("thinking", [None, True, False])
def test_a_required_reply_with_vllm_s_reasoning_parser_is_the_calls(support, thinking):
    """Dragon holds the schema from the first token, so the reply has no "</think>": vLLM's qwen3
    parser would read it all as reasoning when thinking is on (the template's default)."""
    body = copy.deepcopy(AGENT_REQUEST)
    if thinking is None:
        body.pop("chat_template_kwargs", None)
    else:
        body["chat_template_kwargs"] = {"enable_thinking": thinking}
    prepared = support.prepare(body)
    assert prepared.json_schema is not None
    text = '[{"name": "esmacs_cg", "parameters": {"compound": "c004211"}}]'
    out = support.reply(
        prepared, text, finish_reason="stop", completion_tokens=20, served_model="Qwen3-8B"
    )
    message = out["choices"][0]["message"]
    assert out["choices"][0]["finish_reason"] == "tool_calls"
    assert message["reasoning"] is None
    assert [
        (c["function"]["name"], json.loads(c["function"]["arguments"]))
        for c in message["tool_calls"]
    ] == [("esmacs_cg", {"compound": "c004211"})]
