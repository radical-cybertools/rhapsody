"""Fakes for the chat route's model pieces: a tokenizer and vLLM's tool and reasoning parsers.

They let the chat route run without transformers and vLLM. ``FakeTokenizer`` renders a
conversation as JSON text and gives one token per word, so a test can read back what the template
got and count tokens. ``FakeToolParser`` reads ``<tool_call>{...}</tool_call>`` blocks as vLLM's
hermes parser does, and ``FakeReasoningParser`` splits at ``</think>`` as vLLM's qwen3 parser does.
"""

import json
import re
from types import SimpleNamespace

from rhapsody.backends.ai.openai_chat import ChatSupport

# The request MTU-172's agents send (Flowgentic's HTTPTransport, captured): one IMPECCABLE stage
# job after its first round of tool calls.
AGENT_REQUEST = {
    "model": "Qwen3-8B",
    "messages": [
        {
            "role": "system",
            "content": "You run one stage job. For each compound, call esmacs_cg while its "
            "standard error is above 0.35, or report it. Call tools only.",
        },
        {"role": "user", "content": "Job T2/d5, stage cg. Compounds: c004211, c051877."},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "chatcmpl-tool-a1",
                    "type": "function",
                    "function": {"name": "esmacs_cg", "arguments": '{"compound": "c004211"}'},
                },
                {
                    "id": "chatcmpl-tool-a2",
                    "type": "function",
                    "function": {"name": "esmacs_cg", "arguments": '{"compound": "c051877"}'},
                },
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "chatcmpl-tool-a1",
            "content": '{"compound": "c004211", "set": 1, "estimate": -9.41, "se": 0.62}',
        },
        {
            "role": "tool",
            "tool_call_id": "chatcmpl-tool-a2",
            "content": '{"compound": "c051877", "set": 1, "estimate": -8.02, "se": 0.31}',
        },
    ],
    "temperature": 0,
    "seed": 0,
    "max_tokens": 512,
    "tool_choice": "required",
    "tools": [
        {
            "type": "function",
            "function": {
                "name": "esmacs_cg",
                "description": "Run one coarse-grained ESMACS replica set on a compound.",
                "parameters": {
                    "properties": {"compound": {"type": "string"}},
                    "required": ["compound"],
                    "type": "object",
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "report",
                "description": "Report compounds of this job as done.",
                "parameters": {
                    "properties": {"compounds": {"items": {"type": "string"}, "type": "array"}},
                    "required": ["compounds"],
                    "type": "object",
                },
            },
        },
    ],
    "chat_template_kwargs": {"enable_thinking": False},
}

# Qwen3-8B's generation_config.json, as vLLM reads it.
QWEN3_DEFAULTS = {"temperature": 0.6, "top_k": 20, "top_p": 0.95}


class FakeTokenizer:
    """``apply_chat_template`` gives the JSON of what it got; ``encode`` one token per word.

    By default it adds no special tokens, like Qwen3's. With ``bos_token`` it adds that BOS (token
    0) when asked to, and reads the BOS text as token 0; with ``template_bos`` too, the chat
    template starts with the BOS text, like Llama's.
    """

    def __init__(self, fail=None, bos_token=None, template_bos=False):
        self.fail = fail  # an exception apply_chat_template raises
        self.bos_token = bos_token
        self.template_bos = template_bos
        self.rendered = []  # (conversation, tools, kwargs) of every call

    def apply_chat_template(self, conversation, tools=None, tokenize=True, **kwargs):
        assert tokenize is False
        if self.fail is not None:
            raise self.fail
        self.rendered.append((conversation, tools, kwargs))
        text = json.dumps({"messages": conversation, "tools": tools, "kwargs": kwargs})
        return self.bos_token + text if self.template_bos else text

    def encode(self, text, add_special_tokens=True):
        ids = [0] if add_special_tokens and self.bos_token else []
        if self.bos_token and text.startswith(self.bos_token):
            ids.append(0)
            text = text[len(self.bos_token) :]
        return ids + [len(word) for word in text.split()]


_TOOL_CALL = re.compile(r"<tool_call>(.*?)</tool_call>|<tool_call>(.*)", re.DOTALL)


class FakeToolParser:
    """Reads ``<tool_call>{"name": ..., "arguments": {...}}</tool_call>`` like vLLM's hermes."""

    instances = []

    def __init__(self, tokenizer, tools):
        self.tokenizer = tokenizer
        self.tools = tools
        FakeToolParser.instances.append(self)

    def extract_tool_calls(self, model_output, request):
        if "<tool_call>" not in model_output:
            return SimpleNamespace(tools_called=False, tool_calls=[], content=model_output)
        calls = []
        for match in _TOOL_CALL.findall(model_output):
            data = json.loads(match[0] or match[1])
            calls.append(
                SimpleNamespace(
                    id=None,
                    function=SimpleNamespace(
                        name=data["name"], arguments=json.dumps(data["arguments"])
                    ),
                )
            )
        content = model_output[: model_output.find("<tool_call>")]
        return SimpleNamespace(tools_called=True, tool_calls=calls, content=content or None)


class FakeReasoningParser:
    """VLLM's qwen3 parser (0.19): drops a ``<think>``, splits at ``</think>``.

    Without ``</think>``, all is reasoning, unless the request turned thinking off (then all is
    content).
    """

    def __init__(self, tokenizer, chat_template_kwargs=None):
        self.thinking = (chat_template_kwargs or {}).get("enable_thinking", True)

    def extract_reasoning(self, model_output, request):
        before, start, after = model_output.partition("<think>")
        model_output = after if start else before
        if "</think>" not in model_output:
            return (model_output, None) if self.thinking else (None, model_output)
        reasoning, _, content = model_output.partition("</think>")
        return reasoning, content or None


def accept_override(override):
    """Stands in for Dragon's ``validate_sampling_override``: refuses what Dragon refuses most often
    (temperature out of range)."""
    if not 0 <= override.get("temperature", 0) <= 2:
        raise ValueError("temperature must be <= 2")
    return override


def chat_support(
    *,
    tokenizer=None,
    defaults=None,
    max_model_len=4096,
    pipeline_max_tokens=100,
    per_request_sampling=True,
    tool_call_parser="hermes",
    reasoning_parser=False,
):
    """A ChatSupport on the fakes: Qwen3-8B's generation defaults, hermes-like tool parsing."""
    return ChatSupport(
        tokenizer or FakeTokenizer(),
        generation_defaults=QWEN3_DEFAULTS if defaults is None else defaults,
        max_model_len=max_model_len,
        pipeline_max_tokens=pipeline_max_tokens,
        validate_sampling=accept_override if per_request_sampling else None,
        tool_call_parser=tool_call_parser,
        tool_parser_cls=FakeToolParser if tool_call_parser else None,
        reasoning_parser_cls=FakeReasoningParser if reasoning_parser else None,
    )
