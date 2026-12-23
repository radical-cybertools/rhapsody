"""The chat route's request reading, prompt, sampling and reply (rhapsody.backends.ai.openai_chat).

Each rule here is vLLM 0.19's (``vllm serve``), checked on the fakes of ``fake_chat``: no Dragon,
transformers or vLLM is needed. ``test_backend_ai_openai_chat_vllm.py`` checks the same rules
against vLLM's own code where vLLM is installed.
"""

import copy
import json

import pytest
from fake_chat import AGENT_REQUEST
from fake_chat import FakeTokenizer
from fake_chat import FakeToolParser
from fake_chat import chat_support

from rhapsody.backends.ai.openai_chat import ChatRequestError
from rhapsody.backends.ai.openai_chat import batch_sampling_override
from rhapsody.backends.ai.openai_chat import generation_defaults
from rhapsody.backends.ai.openai_chat import json_schema_from_tools
from rhapsody.backends.ai.openai_chat import read_request

USER = [{"role": "user", "content": "hi"}]
TOOL = {
    "type": "function",
    "function": {
        "name": "lookup",
        "description": "Look it up.",
        "parameters": {"type": "object", "properties": {"q": {"type": "string"}}},
    },
}


def body(**fields):
    return {"model": "m", "messages": copy.deepcopy(USER), **fields}


def refused(request, support=None, match=None):
    with pytest.raises(ChatRequestError) as info:
        (support or chat_support()).prepare(request)
    assert info.value.status == 400
    if match:
        assert match in info.value.message
    return info.value


# ============================================================================
# Reading the request
# ============================================================================


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("stream", True),
        ("stream_options", {"include_usage": True}),
        ("n", 2),
        ("logprobs", True),
        ("top_logprobs", 3),
        ("echo", True),
        ("use_beam_search", True),
        ("min_tokens", 4),
        ("min_p", 0.1),
        ("ignore_eos", True),
        ("stop_token_ids", [7]),
        ("logit_bias", {"5": 1.0}),
        ("truncate_prompt_tokens", 100),
        ("structured_outputs", {"json": {}}),
        ("return_token_ids", True),
    ],
)
def test_refuses_what_it_cannot_do(field, value):
    """A field the route cannot honour is refused, never ignored."""
    error = refused(body(**{field: value}), match=f"`{field}` is not supported")
    assert error.body() == {
        "error": {"message": error.message, "type": "BadRequestError", "param": None, "code": 400}
    }


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("stream", False),
        ("n", 1),
        ("logprobs", False),
        ("top_logprobs", 0),
        ("min_p", 0),
        ("stop_token_ids", []),
        ("length_penalty", 1),
        ("logit_bias", None),
    ],
)
def test_accepts_unsupported_fields_left_at_their_default(field, value):
    chat_support().prepare(body(**{field: value}))


def test_a_bool_is_not_taken_for_a_number():
    refused(body(n=True), match="`n` is not supported")


@pytest.mark.parametrize(
    ("fields", "match"),
    [
        ({"priority": 1}, "`priority` is not supported"),
        ({"seed": 2**63}, "64-bit"),
        ({"seed": -(2**63) - 1}, "64-bit"),
        ({"seed": "5"}, "`seed` must be an integer"),
        ({"seed": True}, "`seed` must be an integer"),
        ({"add_generation_prompt": None}, "`add_generation_prompt` must be a boolean"),
        ({"continue_final_message": "yes"}, "`continue_final_message` must be a boolean"),
        (
            {"response_format": {"type": "json_schema", "json_schema": {"schema": {}}}},
            "needs a `name`",
        ),
    ],
)
def test_refuses_fields_vllm_s_request_model_refuses(fields, match):
    refused(body(**fields), match=match)


@pytest.mark.parametrize("fields", [{"priority": 0}, {"seed": 2**63 - 1}, {"seed": -(2**63)}])
def test_takes_the_default_priority_and_any_64_bit_seed(fields):
    chat_support().prepare(body(**fields))


def test_refuses_continue_final_message_with_add_generation_prompt():
    refused(
        body(continue_final_message=True),
        match="Cannot set both `continue_final_message` and `add_generation_prompt` to True.",
    )


@pytest.mark.parametrize(
    "fields",
    [{"chat_template": "{{ x }}"}, {"chat_template_kwargs": {"chat_template": "{{ x }}"}}],
)
def test_refuses_a_chat_template_from_the_request(fields):
    refused(body(**fields), match="--trust-request-chat-template is not set")


def test_refuses_tokenize_in_chat_template_kwargs():
    refused(body(chat_template_kwargs={"tokenize": True}), match="'tokenize'")


@pytest.mark.parametrize("value", [1, True, False, 0, [], "", ["chat_template"]])
def test_refuses_chat_template_kwargs_that_are_not_an_object(value):
    """Refused with a 400, as vLLM's request model refuses them; never read as no arguments."""
    refused(body(chat_template_kwargs=value), match="`chat_template_kwargs` must be an object")


def test_takes_chat_template_kwargs_of_none_as_no_arguments():
    chat_support().prepare(body(chat_template_kwargs=None))


@pytest.mark.parametrize(
    ("tools", "message"),
    [
        (1, "`tools` must be a list"),
        ("lookup", "`tools` must be a list"),
        ([1], "Invalid tool"),
        ([{"type": "function", "function": None}], "Invalid function in tool"),
    ],
)
def test_checks_the_tools_before_a_named_tool_choice(tools, message):
    named = {"type": "function", "function": {"name": "lookup"}}
    refused(body(tools=tools, tool_choice=named), match=message)


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"tool_choice": "auto"}, "When using `tool_choice`, `tools` must be set."),
        ({"tools": [TOOL], "tool_choice": "any"}, "Invalid value for `tool_choice`: any!"),
        (
            {"tools": [TOOL], "tool_choice": {"type": "function", "function": {"name": "other"}}},
            "does not match any of the specified `tools`",
        ),
        (
            {"tools": [TOOL], "tool_choice": {"type": "function", "function": {}}},
            "Expected field `name` in `function` in `tool_choice`!",
        ),
        ({"tools": [TOOL], "tool_choice": {"type": "function"}}, "Invalid value for `function`"),
    ],
)
def test_checks_tool_choice_as_vllm_does(fields, message):
    refused(body(**fields), match=message)


@pytest.mark.parametrize("choice", ["auto", "required", None])
def test_tool_choice_needs_a_tool_call_parser(choice):
    """Without a tool parser, tools with tool_choice other than "none" are refused, as vllm serve
    refuses them without --tool-call-parser; tools without tool_choice mean "auto"."""
    fields = {"tools": [TOOL]} if choice is None else {"tools": [TOOL], "tool_choice": choice}
    refused(body(**fields), chat_support(tool_call_parser=None), match="tool call parser")


def test_tools_with_tool_choice_none_need_no_parser_and_reach_the_template():
    tokenizer = FakeTokenizer()
    support = chat_support(tokenizer=tokenizer, tool_call_parser=None)
    prepared = support.prepare(body(tools=[TOOL], tool_choice="none"))
    assert tokenizer.rendered[0][1][0]["function"]["name"] == "lookup"
    assert prepared.json_schema is None


def test_required_with_no_tools_is_none_and_drops_the_tools():
    tokenizer = FakeTokenizer()
    prepared = chat_support(tokenizer=tokenizer).prepare(body(tools=[], tool_choice="required"))
    assert prepared.request.tool_choice == "none"
    assert tokenizer.rendered[0][1] is None
    assert prepared.json_schema is None


@pytest.mark.parametrize(
    "content",
    [[{"type": "image_url", "image_url": {"url": "x"}}], [{"type": "input_audio"}]],
)
def test_refuses_content_other_than_text(content):
    refused({"messages": [{"role": "user", "content": content}]}, match="not supported")


def test_refuses_response_format_json_object():
    refused(body(response_format={"type": "json_object"}), match="'json_object'")


def test_refuses_a_request_that_is_not_an_object():
    refused([1, 2], match="JSON object")
    refused({"model": "m"}, match="`messages` must be a list")


# ============================================================================
# The prompt
# ============================================================================


def test_conversation_is_read_as_vllm_reads_it():
    """Text parts joined with newlines; None content is ""; tool call arguments become dicts; an
    empty tool_calls list is dropped; reasoning is copied to reasoning_content."""
    messages = [
        {"role": "system", "content": [{"type": "text", "text": "a"}, "b", {"type": "text"}]},
        {"role": "user", "content": "q", "name": "ann"},
        {
            "role": "assistant",
            "content": None,
            "reasoning": "thought",
            "tool_calls": [
                {
                    "id": "t1",
                    "type": "function",
                    "function": {"name": "f", "arguments": '{"x": 1}'},
                },
                {"id": "t2", "type": "function", "function": {"name": "g", "arguments": ""}},
            ],
        },
        {"role": "tool", "tool_call_id": "t1", "content": "1"},
        {"role": "assistant", "content": "done", "tool_calls": []},
    ]
    conversation = read_request({"messages": messages}, tool_call_parser=None).conversation
    assert conversation == [
        {"role": "system", "content": "a\nb"},
        {"role": "user", "content": "q", "name": "ann"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {"id": "t1", "type": "function", "function": {"name": "f", "arguments": {"x": 1}}},
                {"id": "t2", "type": "function", "function": {"name": "g", "arguments": {}}},
            ],
            "reasoning": "thought",
            "reasoning_content": "thought",
        },
        {"role": "tool", "content": "1", "tool_call_id": "t1"},
        {"role": "assistant", "content": "done"},
    ]
    assert messages[2]["tool_calls"][0]["function"]["arguments"] == '{"x": 1}'  # not changed


def test_refuses_tool_call_arguments_that_are_not_json():
    messages = [
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {"id": "t", "type": "function", "function": {"name": "f", "arguments": "{"}}
            ],
        }
    ]
    refused({"messages": messages}, match="Invalid tool call arguments")


def test_tools_reach_the_template_as_vllm_dumps_them():
    """Declared fields first (description and parameters even when absent), then the others."""
    tool = {
        "function": {"strict": True, "name": "f", "parameters": {"type": "object"}},
        "extra": 1,
    }
    tools = read_request(body(tools=[tool], tool_choice="none"), tool_call_parser=None).tools
    assert json.dumps(tools) == json.dumps(
        [
            {
                "type": "function",
                "function": {
                    "name": "f",
                    "description": None,
                    "parameters": {"type": "object"},
                    "strict": True,
                },
                "extra": 1,
            }
        ]
    )


def test_template_arguments_are_merged_as_vllm_merges_them():
    tokenizer = FakeTokenizer()
    support = chat_support(tokenizer=tokenizer)
    support.prepare(
        body(
            chat_template_kwargs={"enable_thinking": False, "documents": [{"t": "d"}], "x": None},
            reasoning_effort="auto",
        )
    )
    conversation, tools, kwargs = tokenizer.rendered[0]
    assert tools is None
    assert kwargs == {
        "enable_thinking": False,
        "documents": [{"t": "d"}],  # the field is unset, so the kwarg stays
        "add_generation_prompt": True,
        "continue_final_message": False,
    }
    support.prepare(
        body(add_generation_prompt=False, continue_final_message=True, reasoning_effort="low")
    )
    assert tokenizer.rendered[1][2] == {
        "add_generation_prompt": False,
        "continue_final_message": True,
        "reasoning_effort": "low",
    }


def test_prompt_is_the_template_text_tokenized_without_special_tokens():
    tokenizer = FakeTokenizer(bos_token="<s>")  # adds a BOS when asked to
    support = chat_support(tokenizer=tokenizer)
    prepared = support.prepare(body())
    text = tokenizer.apply_chat_template(
        *tokenizer.rendered[0][:1], tokenize=False, **{"tools": None, **tokenizer.rendered[0][2]}
    )
    assert prepared.prompt_token_ids == tokenizer.encode(text, add_special_tokens=False)
    assert prepared.prompt_token_ids[0] != 0
    assert support.prepare(body(add_special_tokens=True)).prompt_token_ids[0] == 0


@pytest.mark.parametrize(
    ("tokenizer", "fields", "expected"),
    [
        # Qwen3: the tokenizer adds no special tokens, so the text itself.
        (FakeTokenizer(), {}, "text"),
        (FakeTokenizer(), {"add_special_tokens": True}, "text"),
        # Llama: the template starts with the BOS the tokenizer adds again.
        (FakeTokenizer(bos_token="<s>", template_bos=True), {}, "text without the BOS"),
        # ... unless the request asks for special tokens too: then vLLM's prompt has both BOS.
        (FakeTokenizer(bos_token="<s>", template_bos=True), {"add_special_tokens": True}, "text"),
        # A BOS the template lacks: no text gives the template's ids.
        (FakeTokenizer(bos_token="<s>"), {}, None),
        (FakeTokenizer(bos_token="<s>"), {"add_special_tokens": True}, "text"),
    ],
)
def test_text_prompt_is_text_vllm_tokenizes_to_the_prompt_s_ids(tokenizer, fields, expected):
    support = chat_support(tokenizer=tokenizer)
    prepared = support.prepare(body(**fields), text_prompt=True)
    ids, text = support.render(prepared.request)
    want = {"text": text, "text without the BOS": text[len("<s>") :], None: None}[expected]
    assert prepared.prompt_text == want
    if want is not None:
        assert tokenizer.encode(want, add_special_tokens=True) == prepared.prompt_token_ids == ids
    assert support.prepare(body(**fields)).prompt_text is None  # only when asked for


class CountingTokenizer(FakeTokenizer):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.encoded = []  # the text of every encode()

    def encode(self, text, add_special_tokens=True):
        self.encoded.append(text)
        return super().encode(text, add_special_tokens)


@pytest.mark.parametrize(
    ("tokenizer_kwargs", "encodes"),
    [
        ({}, 1),  # Qwen3: adds no special tokens, so vLLM's tokenization is the route's
        ({"bos_token": "<s>", "template_bos": True}, 3),  # Llama: checks the text, then without BOS
    ],
)
def test_a_prebatch_prompt_is_encoded_again_only_if_the_tokenizer_adds_tokens(
    tokenizer_kwargs, encodes
):
    tokenizer = CountingTokenizer(**tokenizer_kwargs)
    support = chat_support(tokenizer=tokenizer)
    support.prepare(body(), text_prompt=True)  # the first one also probes the tokenizer
    tokenizer.encoded.clear()
    prepared = support.prepare(body(), text_prompt=True)
    assert len(tokenizer.encoded) == encodes
    assert prepared.prompt_text is not None


def test_only_requests_with_text_prompts_share_a_prebatch_item():
    qwen = chat_support()
    a, b = (qwen.prepare(body(temperature=0), text_prompt=True) for _ in range(2))
    assert a.options_key == b.options_key
    assert a.__dict__["options_key"] == a.options_key  # computed once, kept
    assert qwen.prepare(body(temperature=1), text_prompt=True).options_key != a.options_key
    no_text = chat_support(tokenizer=FakeTokenizer(bos_token="<s>"))
    c, d = (no_text.prepare(body(temperature=0), text_prompt=True) for _ in range(2))
    assert c.prompt_text is None
    assert c.options_key != d.options_key


def test_requests_without_max_tokens_share_an_item_with_the_largest():
    """Their max_tokens is the context their prompt leaves; vLLM stops each sequence at the context,
    so the item can carry the largest."""
    support = chat_support(max_model_len=64)
    short = support.prepare(body(temperature=0), text_prompt=True)
    long_body = body(temperature=0)
    long_body["messages"][0]["content"] = "many words " * 10
    long = support.prepare(long_body, text_prompt=True)
    assert short.max_tokens > long.max_tokens
    assert short.options_key == long.options_key
    override = batch_sampling_override([long, short])
    assert override["max_tokens"] == short.max_tokens
    assert override == {**long.sampling_override, "max_tokens": short.max_tokens}
    assert long.sampling_override["max_tokens"] == long.max_tokens  # each request's own: unchanged

    # A max_tokens the request sets is its own: it shares only with the same value.
    a = support.prepare(body(temperature=0, max_tokens=5), text_prompt=True)
    b = support.prepare(body(temperature=0, max_tokens=6), text_prompt=True)
    assert len({a.options_key, b.options_key, short.options_key}) == 3
    assert batch_sampling_override([a]) == a.sampling_override

    # The pipeline's own sampling (PyPI dragonhpc 0.15.0): no override.
    pypi = chat_support(per_request_sampling=False)
    assert batch_sampling_override([pypi.prepare(body(), text_prompt=True)]) is None


def test_a_template_error_is_the_request_s_fault():
    support = chat_support(tokenizer=FakeTokenizer(fail=ValueError("no system role")))
    refused(body(), support, match="no system role")


# ============================================================================
# Structured output for tool_choice
# ============================================================================


def test_required_gives_vllm_s_array_schema_with_defs_hoisted():
    defs_tool = {
        "type": "function",
        "function": {
            "name": "put",
            "parameters": {
                "type": "object",
                "properties": {"item": {"$ref": "#/$defs/Item"}},
                "$defs": {"Item": {"type": "string"}},
            },
        },
    }
    bare = {"type": "function", "function": {"name": "ping"}}
    tools = read_request(body(tools=[defs_tool, bare]), tool_call_parser="h").tools
    schema = json_schema_from_tools("required", tools)
    assert schema == {
        "type": "array",
        "minItems": 1,
        "items": {
            "type": "object",
            "anyOf": [
                {
                    "properties": {
                        "name": {"type": "string", "enum": ["put"]},
                        "parameters": {
                            "type": "object",
                            "properties": {"item": {"$ref": "#/$defs/Item"}},
                        },
                    },
                    "required": ["name", "parameters"],
                },
                {
                    "properties": {
                        "name": {"type": "string", "enum": ["ping"]},
                        "parameters": {"type": "object", "properties": {}},
                    },
                    "required": ["name", "parameters"],
                },
            ],
        },
        "$defs": {"Item": {"type": "string"}},
    }
    assert "$defs" in tools[0]["function"]["parameters"]  # the template still gets them


def test_required_refuses_two_schemas_under_one_def_name():
    tools = [
        {"type": "function", "function": {"name": n, "parameters": {"$defs": {"D": {"type": t}}}}}
        for n, t in (("a", "string"), ("b", "integer"))
    ]
    with pytest.raises(ChatRequestError, match="'D' has multiple schemas"):
        json_schema_from_tools(
            "required", read_request(body(tools=tools), tool_call_parser="h").tools
        )


def test_a_named_tool_gives_its_parameters_and_auto_none():
    tools = read_request(body(tools=[TOOL]), tool_call_parser="h").tools
    named = {"type": "function", "function": {"name": "lookup"}}
    assert json_schema_from_tools(named, tools) == TOOL["function"]["parameters"]
    assert json_schema_from_tools("auto", tools) is None


def test_tool_choice_schema_replaces_response_format():
    schema = {"type": "object"}
    fmt = {"type": "json_schema", "json_schema": {"name": "x", "schema": schema}}
    assert chat_support().prepare(body(response_format=fmt)).json_schema == schema
    prepared = chat_support().prepare(
        body(response_format=fmt, tools=[TOOL], tool_choice="required")
    )
    assert prepared.json_schema["type"] == "array"


# ============================================================================
# Sampling
# ============================================================================


def test_sampling_is_the_request_s_then_the_model_s_then_neutral():
    support = chat_support(max_model_len=4096)
    prepared = support.prepare(body(temperature=0, seed=7, stop="END", presence_penalty=0))
    n = len(prepared.prompt_token_ids)
    assert prepared.sampling_override == {
        "temperature": 0,
        "top_p": 0.95,  # Qwen3-8B's generation config
        "top_k": 20,
        "repetition_penalty": 1.0,  # vLLM's neutral value
        "max_tokens": 4096 - n,  # no limit asked: the context left
        "seed": 7,
        "stop": ["END"],
    }
    neutral = chat_support(defaults={}).prepare(body()).sampling_override
    assert {k: neutral[k] for k in ("temperature", "top_p", "top_k", "repetition_penalty")} == {
        "temperature": 1.0,
        "top_p": 1.0,
        "top_k": 0,
        "repetition_penalty": 1.0,
    }


def test_max_tokens_is_capped_by_the_context_left():
    support = chat_support(max_model_len=4096, defaults={"max_tokens": 50})
    assert support.prepare(body(max_tokens=10)).max_tokens == 10
    assert support.prepare(body(max_completion_tokens=12, max_tokens=10)).max_tokens == 12
    assert support.prepare(body()).max_tokens == 50  # the generation config's
    small = chat_support(max_model_len=60)
    prepared = small.prepare(body())
    assert prepared.max_tokens == 60 - len(prepared.prompt_token_ids)


def test_refuses_a_prompt_that_does_not_fit():
    n = len(chat_support().prepare(body()).prompt_token_ids)
    refused(
        body(max_tokens=10),
        chat_support(max_model_len=n + 5),
        match=f"maximum context length is {n + 5} tokens. However, you requested 10 output "
        f"tokens and your prompt contains {n} input tokens",
    )
    refused(body(), chat_support(max_model_len=n - 1), match=f"Input length ({n}) exceeds")
    refused(body(), chat_support(max_model_len=n), match="max_tokens must be at least 1, got 0")


def test_refuses_max_tokens_below_one_and_sampling_dragon_refuses():
    refused(body(max_tokens=0), match="max_tokens must be at least 1, got 0.")
    refused(body(temperature=3), match="temperature must be <= 2")


def test_without_per_request_sampling_refuses_sampling_fields():
    """A Dragon build without a sampling override (PyPI 0.15.0) cannot honour them."""
    support = chat_support(per_request_sampling=False, pipeline_max_tokens=100)
    refused(body(temperature=0), support, match="['temperature']")
    prepared = support.prepare(body())
    assert prepared.sampling_override is None
    assert prepared.max_tokens == 100


def test_generation_defaults_read_vllm_s_keys():
    diff = {"temperature": 0.6, "top_k": 20, "do_sample": True, "max_new_tokens": 64, "min_p": None}
    assert generation_defaults(diff) == {"temperature": 0.6, "top_k": 20, "max_tokens": 64}


# ============================================================================
# The reply
# ============================================================================


def reply(request, text, *, support=None, finish_reason="stop", completion_tokens=3, **kwargs):
    support = support or chat_support()
    prepared = support.prepare(request)
    return support.reply(
        prepared,
        text,
        finish_reason=finish_reason,
        completion_tokens=completion_tokens,
        served_model="served",
        **kwargs,
    ), prepared


def test_required_reply_is_read_as_a_json_array_of_calls():
    text = '[{"name": "esmacs_cg", "parameters": {"compound": "c004211"}}, ' + (
        '{"name": "report", "parameters": {"compounds": ["c051877"]}}]'
    )
    out, prepared = reply(AGENT_REQUEST, text, completion_tokens=31)
    choice = out["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    assert choice["message"]["content"] == ""
    calls = choice["message"]["tool_calls"]
    assert [
        (c["type"], c["function"]["name"], json.loads(c["function"]["arguments"])) for c in calls
    ] == [
        ("function", "esmacs_cg", {"compound": "c004211"}),
        ("function", "report", {"compounds": ["c051877"]}),
    ]
    assert all(c["id"].startswith("chatcmpl-tool-") for c in calls)
    assert len({c["id"] for c in calls}) == 2
    n = len(prepared.prompt_token_ids)
    assert out["usage"] == {"prompt_tokens": n, "completion_tokens": 31, "total_tokens": n + 31}
    assert out["model"] == "Qwen3-8B"
    assert out["object"] == "chat.completion"
    assert out["id"].startswith("chatcmpl-")


@pytest.mark.parametrize(
    "text",
    ["not json", '{"name": "f"}', '[{"parameters": {}}]', '[{"name": "f", "parameters": 3}]'],
)
def test_required_reply_that_is_not_calls_gives_none(text):
    out, _ = reply(body(tools=[TOOL], tool_choice="required"), text)
    assert out["choices"][0]["message"]["tool_calls"] == []
    assert out["choices"][0]["finish_reason"] == "tool_calls"  # as vLLM: stopped normally


def test_required_parameters_null_and_cut_off_reply():
    out, _ = reply(
        body(tools=[TOOL], tool_choice="required"), '[{"name": "lookup", "parameters": null}]'
    )
    assert out["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] == "null"
    out, _ = reply(
        body(tools=[TOOL], tool_choice="required"), '[{"name": "loo', finish_reason="length"
    )
    assert out["choices"][0]["finish_reason"] == "length"
    assert out["choices"][0]["message"]["tool_calls"] == []


def test_named_tool_reply_is_its_arguments():
    choice = {"type": "function", "function": {"name": "lookup"}}
    out, _ = reply(body(tools=[TOOL], tool_choice=choice), '{"q": "x"}')
    message = out["choices"][0]["message"]
    assert message["content"] == ""
    assert message["tool_calls"][0]["function"] == {"name": "lookup", "arguments": '{"q": "x"}'}
    assert out["choices"][0]["finish_reason"] == "stop"  # vLLM: not "tool_calls" for a named tool


def test_auto_reply_goes_through_the_tool_parser():
    FakeToolParser.instances.clear()
    text = 'Let me look.\n<tool_call>{"name": "lookup", "arguments": {"q": "x"}}</tool_call>'
    out, _ = reply(body(tools=[TOOL]), text)
    message = out["choices"][0]["message"]
    assert out["choices"][0]["finish_reason"] == "tool_calls"
    assert message["content"] == "Let me look.\n"
    assert message["tool_calls"][0]["function"] == {"name": "lookup", "arguments": '{"q": "x"}'}
    assert FakeToolParser.instances[-1].tools is None  # no vLLM request model: the body is given

    out, _ = reply(body(tools=[TOOL]), "  <tool_call>" + text.split("<tool_call>")[1])
    assert out["choices"][0]["message"]["content"] is None  # only whitespace before the call

    out, _ = reply(body(tools=[TOOL]), "No tool needed.")
    assert out["choices"][0]["finish_reason"] == "stop"
    assert out["choices"][0]["message"] == {
        "role": "assistant",
        "content": "No tool needed.",
        "refusal": None,
        "tool_calls": [],
        "reasoning": None,
    }


@pytest.mark.parametrize(("parallel", "calls"), [(False, 1), (None, 1), (True, 2), ("absent", 2)])
def test_only_parallel_tool_calls_true_keeps_every_call(parallel, calls):
    """VLLM keeps the first call unless ``parallel_tool_calls`` is true (``null`` keeps one)."""
    text = '[{"name": "lookup", "parameters": {}}, {"name": "lookup", "parameters": {"q": "y"}}]'
    fields = {"tools": [TOOL], "tool_choice": "required"}
    if parallel != "absent":
        fields["parallel_tool_calls"] = parallel
    out, _ = reply(body(**fields), text)
    assert len(out["choices"][0]["message"]["tool_calls"]) == calls


def test_reasoning_effort_none_leaves_out_the_reasoning():
    support = chat_support(reasoning_parser=True)
    out, _ = reply(body(reasoning_effort="none"), "hmm</think>Answer.", support=support)
    message = out["choices"][0]["message"]
    assert (message["reasoning"], message["content"]) == (None, "Answer.")


def test_the_reply_role_is_the_last_message_s_when_it_continues_it():
    """VLLM's get_chat_request_role."""
    out, _ = reply(body(), "x")
    assert out["choices"][0]["message"]["role"] == "assistant"
    messages = USER + [{"role": "assistant", "content": "The answer is"}]
    request = {"messages": messages, "add_generation_prompt": False, "continue_final_message": True}
    out, _ = reply(request, " 4.")
    assert out["choices"][0]["message"]["role"] == "assistant"
    out, _ = reply(body(add_generation_prompt=False), "x")
    assert out["choices"][0]["message"]["role"] == "user"
    out, _ = reply({"messages": [], "add_generation_prompt": False}, "x")
    assert out["choices"][0]["message"]["role"] == "assistant"


class RefusingRequestModel:
    """Stands in for vLLM's ChatCompletionRequest when it refuses a request."""

    @staticmethod
    def model_validate(data):
        raise ValueError("1 validation error for ChatCompletionRequest")


def test_vllm_s_request_model_refuses_before_dragon_generates():
    support = chat_support()
    support.request_model = RefusingRequestModel
    refused(body(), support, match="validation error")


def test_reasoning_parser_splits_the_reply():
    support = chat_support(reasoning_parser=True)
    out, _ = reply(body(), "hmm</think>\n\nAnswer.", support=support)
    message = out["choices"][0]["message"]
    assert (message["reasoning"], message["content"]) == ("hmm", "\n\nAnswer.")
    out, _ = reply(body(include_reasoning=False), "<think>hmm</think>Answer.", support=support)
    assert out["choices"][0]["message"]["reasoning"] is None
    assert out["choices"][0]["message"]["content"] == "Answer."
    out, _ = reply(body(), "still thinking", support=support, finish_reason="length")
    message = out["choices"][0]["message"]
    assert (message["reasoning"], message["content"]) == ("still thinking", None)
    off = body(chat_template_kwargs={"enable_thinking": False})
    out, _ = reply(off, "Answer.", support=support)
    message = out["choices"][0]["message"]
    assert (message["reasoning"], message["content"]) == (None, "Answer.")


@pytest.mark.parametrize("thinking", [None, True, False])
@pytest.mark.parametrize(
    "fields",
    [
        {"tools": [TOOL], "tool_choice": "required"},
        {"tools": [TOOL], "tool_choice": {"type": "function", "function": {"name": "lookup"}}},
    ],
)
def test_a_schema_reply_has_no_reasoning_whatever_the_thinking(fields, thinking):
    """Dragon holds the schema from the first token: the reply is the calls, never reasoning
    (vLLM's qwen3 parser would read a reply without "</think>" as all reasoning)."""
    if thinking is not None:
        fields = {**fields, "chat_template_kwargs": {"enable_thinking": thinking}}
    support = chat_support(reasoning_parser=True)
    text = (
        '[{"name": "lookup", "parameters": {"q": "x"}}]'
        if fields["tool_choice"] == "required"
        else '{"q": "x"}'
    )
    out, _ = reply(body(**fields), text, support=support)
    message = out["choices"][0]["message"]
    assert message["reasoning"] is None
    assert [json.loads(c["function"]["arguments"]) for c in message["tool_calls"]] == [{"q": "x"}]


def test_a_response_format_schema_reply_is_all_content():
    support = chat_support(reasoning_parser=True)
    schema = {"type": "object", "properties": {"a": {"type": "integer"}}}
    response_format = {"type": "json_schema", "json_schema": {"name": "s", "schema": schema}}
    out, _ = reply(body(response_format=response_format), '{"a": 1}', support=support)
    message = out["choices"][0]["message"]
    assert (message["reasoning"], message["content"]) == (None, '{"a": 1}')


def test_reasoning_then_auto_tool_calls_from_the_content():
    support = chat_support(reasoning_parser=True)
    text = '<think>call it</think><tool_call>{"name": "lookup", "arguments": {}}</tool_call>'
    out, _ = reply(body(tools=[TOOL]), text, support=support)
    message = out["choices"][0]["message"]
    assert message["reasoning"] == "call it"
    assert message["tool_calls"][0]["function"]["name"] == "lookup"


def test_reply_id_and_model():
    out, _ = reply({"messages": USER}, "x", request_id="abc")
    assert out["id"] == "chatcmpl-abc"
    assert out["model"] == "served"  # the request named no model


def test_without_dragon_counts_the_route_counts_the_reply():
    """A Dragon build that reports no counts or finish reason (PyPI 0.15.0)."""
    support = chat_support(per_request_sampling=False, pipeline_max_tokens=4)
    out, _ = reply(body(), "one two", support=support, finish_reason=None, completion_tokens=None)
    assert out["choices"][0]["finish_reason"] == "stop"
    assert out["usage"]["completion_tokens"] == 3  # two words and the end-of-turn token
    out, _ = reply(body(), "a b c d", support=support, finish_reason=None, completion_tokens=None)
    assert out["choices"][0]["finish_reason"] == "length"
    assert out["usage"]["completion_tokens"] == 4


@pytest.mark.parametrize("old_vllm", [True, False])
def test_a_vllm_without_extract_reasoning_fails_at_load(monkeypatch, old_vllm):
    """VLLM 0.11's reasoning parsers have extract_reasoning_content() instead: one clear error when
    the route loads, not a 500 for every reply."""
    import sys
    import types

    from rhapsody.backends.ai import openai_chat

    class OldParser:
        def extract_reasoning_content(self, model_output, request): ...

    class Parser:
        def extract_reasoning(self, model_output, request): ...

    parser = OldParser if old_vllm else Parser
    found = {
        "ChatCompletionRequest": object,
        "ReasoningParserManager": types.SimpleNamespace(get_reasoning_parser=lambda name: parser),
    }
    monkeypatch.setattr(openai_chat, "_vllm_attr", lambda paths, name: found[name])
    monkeypatch.setitem(sys.modules, "transformers", types.ModuleType("transformers"))
    model = types.SimpleNamespace(model_name="m", hf_token=None, max_model_len=64, max_tokens=16)

    def load():
        return openai_chat.load_chat_support(
            model,
            tool_call_parser=None,
            reasoning_parser="qwen3",
            validate_sampling=None,
            tokenizer_factory=lambda model: FakeTokenizer(),
        )

    if old_vllm:
        with pytest.raises(RuntimeError, match=r"no extract_reasoning\(\).*tested with 0\.19\.1"):
            load()
    else:
        assert load().reasoning_parser_cls is Parser
