"""The OpenAI chat completions route of the Dragon vLLM backend.

The route answers the requests ``vllm serve`` (vLLM 0.19) answers on ``/v1/chat/completions``, the
way it answers them, so that agents written against ``vllm serve`` run unchanged. Each step below
follows vLLM's own code, named in the docstrings:

1. Read the request: refuse (400) what the route cannot do instead of ignoring it.
2. Render the conversation and the tools with the model's chat template, as vLLM does, and
   tokenize the text. Dragon gets the token ids (``{"prompt_token_ids": [...]}``), or in a
   pre-batch the text that vLLM tokenizes back to them, so the model sees exactly the prompt vLLM
   would give it.
3. Compute the sampling parameters as vLLM does: the request's value, else the model's
   ``generation_config.json``, else vLLM's neutral value. ``max_tokens`` is capped by the context
   left. ``tool_choice: "required"`` or a named tool becomes a JSON schema for structured output.
4. Read the reply: tool calls (the JSON array of a ``"required"`` call, the named tool's
   arguments, or vLLM's tool parser for ``"auto"``), reasoning (vLLM's reasoning parser, except on
   a reply held to a JSON schema, which Dragon holds from its first token), the finish reason and
   the token counts.

transformers and vLLM are imported only by :func:`load_chat_support`, which the backend runs once,
off the event loop: when its HTTP server starts if a parser is set, otherwise on the first chat
request. Everything else here is plain Python, so it can be tested without them.
"""

import copy
import functools
import json
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any
from typing import Callable
from typing import Optional

logger = logging.getLogger(__name__)

# The sampling values vLLM uses when neither the request nor the model's generation config sets
# them (ChatCompletionRequest._DEFAULT_SAMPLING_PARAMS).
_NEUTRAL_SAMPLING = {"temperature": 1.0, "top_p": 1.0, "top_k": 0, "repetition_penalty": 1.0}

# The keys of a model's generation config that vLLM reads (ModelConfig.get_diff_sampling_param).
_GENERATION_CONFIG_KEYS = (
    "repetition_penalty",
    "temperature",
    "top_k",
    "top_p",
    "min_p",
    "max_new_tokens",
)

# Request fields of vLLM's ChatCompletionRequest that the route cannot honour, with the values
# that mean "not used". A request that sets one to anything else is refused.
_UNSUPPORTED_FIELDS: dict[str, tuple] = {
    "stream": (None, False),
    "stream_options": (None,),
    "n": (None, 1),
    "logprobs": (None, False),
    "top_logprobs": (None, 0),
    "prompt_logprobs": (None,),
    "echo": (None, False),
    "use_beam_search": (None, False),
    "length_penalty": (None, 1.0),
    "min_tokens": (None, 0),
    "min_p": (None, 0.0),
    "ignore_eos": (None, False),
    "include_stop_str_in_output": (None, False),
    "stop_token_ids": (None, []),
    "logit_bias": (None, {}),
    "bad_words": (None, []),
    "allowed_token_ids": (None,),
    "truncate_prompt_tokens": (None,),
    "structured_outputs": (None,),
    "thinking_token_budget": (None,),
    "return_tokens_as_token_ids": (None, False),
    "return_token_ids": (None, False),
    "mm_processor_kwargs": (None, {}),
    "media_io_kwargs": (None, {}),
    "cache_salt": (None,),
    "kv_transfer_params": (None,),
    "vllm_xargs": (None,),
    "repetition_detection": (None,),
    "priority": (None, 0),  # vllm serve's default (FCFS) scheduler refuses any other
}

# Request fields that become sampling parameters. Dragon takes them per request only in builds
# with a sampling override (slot 8); an older pipeline uses its own ModelConfig values.
_SAMPLING_FIELDS = (
    "temperature",
    "top_p",
    "top_k",
    "repetition_penalty",
    "presence_penalty",
    "frequency_penalty",
    "seed",
    "stop",
    "max_tokens",
    "max_completion_tokens",
)

# Content parts vLLM reads as text, and the key that holds the text.
_TEXT_PARTS = {
    "text": "text",
    "input_text": "text",
    "output_text": "text",
    "refusal": "refusal",
    "thinking": "thinking",
}

_ERROR_TYPES = {400: "BadRequestError", 404: "NotFoundError", 504: "TimeoutError"}


class ChatRequestError(Exception):
    """A request the route answers with an error: vLLM's error body and an HTTP status."""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.message = message
        self.status = status

    def body(self) -> dict:
        """The error body, shaped as vLLM's ``ErrorResponse``."""
        return {
            "error": {
                "message": self.message,
                "type": _ERROR_TYPES.get(self.status, "InternalServerError"),
                "param": None,
                "code": self.status,
            }
        }


@dataclass
class ChatRequest:
    """A chat request, read and checked; the fields the route uses."""

    body: dict  # the request as sent (deep copy), for vLLM's parsers
    conversation: list[dict]
    tools: Optional[list[dict]]  # as vLLM's ``tool.model_dump()`` gives them
    tool_choice: Any  # None, "none", "auto", "required" or {"type": "function", "function": {...}}
    template_kwargs: dict  # for ``apply_chat_template``, tools included
    add_special_tokens: bool
    sampling: dict  # the sampling fields the request sets
    max_tokens: Optional[int]  # max_completion_tokens, else max_tokens
    max_tokens_param: str
    response_schema: Optional[dict]  # response_format json_schema
    parallel_tool_calls: bool
    include_reasoning: bool
    role: str  # the reply message's role
    model: Optional[str]

    @property
    def named_tool(self) -> Optional[str]:
        """The tool a named ``tool_choice`` names, else None."""
        if isinstance(self.tool_choice, dict):
            return self.tool_choice["function"]["name"]
        return None

    @property
    def json_schema(self) -> Optional[dict]:
        """The JSON schema the output must follow, as vLLM's tool parser sets it.

        ``tool_choice: "required"`` and a named tool replace ``response_format``
        (ToolParser.adjust_request).
        """
        if self.tools and self.tool_choice not in (None, "none", "auto"):
            return json_schema_from_tools(self.tool_choice, self.tools)
        return self.response_schema


@dataclass
class PreparedChat:
    """A request ready for Dragon: the prompt's token ids and what the reply needs."""

    request: ChatRequest
    prompt_token_ids: list[int]
    json_schema: Optional[dict]
    sampling_override: Optional[dict]  # None: the pipeline's own sampling parameters
    max_tokens: int  # the most tokens the reply may have
    user_text: str  # the last user message, for Dragon's guardrails in pre-batch mode
    vllm_request: Any = None  # what vLLM's parsers get: its ChatCompletionRequest, else the body
    # The prompt as text that vLLM tokenizes back to prompt_token_ids, for a Dragon pre-batch
    # (prepare(text_prompt=True)); None when no text does, or when not asked for.
    prompt_text: Optional[str] = None

    @functools.cached_property
    def options_key(self) -> str:
        """Requests with the same key can share one Dragon pre-batch item: same schema, same
        sampling, and a text prompt. A pre-batch item takes only text prompts (Dragon reads a list
        of token-id dicts as one conversation), so a request without one goes alone, as a single
        token-id item.

        A ``max_tokens`` the request did not set is the context left, so it differs with the
        prompt's length: such requests share an item whatever their value (see
        :func:`batch_sampling_override`).

        Computed once: the batch processor reads it for every pending request at every batch.
        """
        override = self.sampling_override
        if override is not None and self.request.max_tokens is None:
            override = {**override, "max_tokens": None}
        key = json.dumps([self.json_schema, override], sort_keys=True)
        return key if self.prompt_text is not None else f"{key} alone {id(self)}"


def batch_sampling_override(batch: list[PreparedChat]) -> Optional[dict]:
    """The sampling override for a Dragon pre-batch item of requests with the same
    :attr:`PreparedChat.options_key`.

    Requests that did not set ``max_tokens`` get the largest of theirs: each is the smaller of the
    model's default and the context its prompt leaves, and vLLM stops every sequence at the context
    length (finish reason ``"length"``), so each reply still ends where vllm serve would end it.
    """
    override = batch[0].sampling_override
    if override is None or batch[0].request.max_tokens is not None:
        return override
    return {**override, "max_tokens": max(c.sampling_override["max_tokens"] for c in batch)}


def _check(condition: bool, message: str) -> None:
    if not condition:
        raise ChatRequestError(message)


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _unset(value: Any, unset_values: tuple) -> bool:
    """Whether ``value`` is one of ``unset_values`` (a bool matches only a bool)."""
    for unset in unset_values:
        if unset is None or isinstance(unset, bool) or isinstance(value, bool):
            if value is unset:
                return True
        elif value == unset:
            return True
    return False


def _text_of(content: Any, role: str) -> str:
    """A message's content as text, as vLLM reads it for a "string" template.

    None is "", a string is itself, and a list of parts is their texts joined with newlines (parts
    without text are skipped; vllm's _parse_chat_message_content_parts).
    """
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    _check(isinstance(content, list), f"Invalid content of a {role!r} message: {content!r}")
    texts = []
    for part in content:
        if isinstance(part, str):
            texts.append(part)
            continue
        _check(isinstance(part, dict), f"Invalid content part: {part!r}")
        kind = part.get("type")
        if kind in _TEXT_PARTS:
            text = part.get(_TEXT_PARTS[kind])
            if text is None:
                continue
            _check(isinstance(text, str), f"Invalid text in a {kind!r} content part")
            texts.append(text)
        else:
            raise ChatRequestError(
                f"Content parts of type {kind!r} are not supported by this server: only text"
            )
    return "\n".join(texts)


def _conversation(messages: list) -> list[dict]:
    """The conversation handed to the chat template (vllm's parse_chat_messages for a template that
    takes text content, then _postprocess_messages)."""
    conversation = []
    for message in messages:
        _check(isinstance(message, dict), f"Invalid message: {message!r}")
        role = message.get("role")
        _check(isinstance(role, str), f"Invalid role in message: {message!r}")
        entry: dict = {"role": role, "content": _text_of(message.get("content"), role)}
        if role == "assistant":
            tool_calls = message.get("tool_calls")
            if tool_calls is not None:
                _check(isinstance(tool_calls, list), "Invalid tool_calls in an assistant message")
                entry["tool_calls"] = copy.deepcopy(tool_calls)
            reasoning = message.get("reasoning")
            if reasoning is not None:
                entry["reasoning"] = reasoning
                entry["reasoning_content"] = reasoning
        elif role == "tool" and "tool_call_id" in message:
            entry["tool_call_id"] = message["tool_call_id"]
        if isinstance(message.get("name"), str):
            entry["name"] = message["name"]
        if role == "developer":
            entry["tools"] = message.get("tools")
        conversation.append(entry)

    # Tool call arguments are dicts for the template; an empty tool_calls list is dropped.
    for entry in conversation:
        if entry["role"] != "assistant" or not isinstance(entry.get("tool_calls"), list):
            continue
        if not entry["tool_calls"]:
            entry.pop("tool_calls")
            continue
        for call in entry["tool_calls"]:
            function = call.get("function") if isinstance(call, dict) else None
            _check(isinstance(function, dict), f"Invalid tool call: {call!r}")
            arguments = function.get("arguments")
            if not arguments:
                function["arguments"] = {}
            elif not isinstance(arguments, (dict, list)):
                try:
                    function["arguments"] = json.loads(arguments)
                except (TypeError, ValueError) as e:
                    raise ChatRequestError(f"Invalid tool call arguments {arguments!r}: {e}")
    return conversation


def _tools(tools: Any) -> Optional[list[dict]]:
    """The tools as vLLM's ``ChatCompletionToolsParam.model_dump()`` gives them to the template:

    declared fields first, then any others, in the order given.
    """
    if tools is None:
        return None
    _check(isinstance(tools, list), "`tools` must be a list")
    dumped = []
    for tool in tools:
        _check(isinstance(tool, dict), f"Invalid tool: {tool!r}")
        _check(tool.get("type", "function") == "function", "Only tools of type 'function'")
        function = tool.get("function")
        _check(isinstance(function, dict), f"Invalid function in tool: {tool!r}")
        _check(isinstance(function.get("name"), str), f"Invalid function name in tool: {tool!r}")
        description = function.get("description")
        _check(description is None or isinstance(description, str), "Invalid tool description")
        parameters = function.get("parameters")
        _check(parameters is None or isinstance(parameters, dict), "Invalid tool parameters")
        out_function = {"name": function["name"], "description": description}
        out_function["parameters"] = copy.deepcopy(parameters)
        for key, value in function.items():
            if key not in out_function:
                out_function[key] = copy.deepcopy(value)
        out = {"type": "function", "function": out_function}
        for key, value in tool.items():
            if key not in out:
                out[key] = copy.deepcopy(value)
        dumped.append(out)
    return dumped


def _tool_choice(body: dict) -> Any:
    """``tool_choice`` checked as vLLM checks it (ChatCompletionRequest.check_tool_usage).

    Returns the choice, None when there are no tools.
    """
    tools = body.get("tools")
    choice = body.get("tool_choice")
    if "tool_choice" not in body and tools:
        choice = "auto"
    if choice is None or choice == "none":
        return choice
    _check(tools is not None, "When using `tool_choice`, `tools` must be set.")
    if choice not in ("auto", "required") and not isinstance(choice, dict):
        raise ChatRequestError(
            f"Invalid value for `tool_choice`: {choice}! "
            'Only named tools, "none", "auto" or "required" are supported.'
        )
    if choice == "required" and isinstance(tools, list) and not tools:
        return "none"  # OpenAI's behaviour: "required" with no tools is "none"
    if isinstance(choice, dict):
        usage = 'Correct usage: `{"type": "function", "function": {"name": "my_function"}}`'
        function = choice.get("function")
        _check(
            isinstance(function, dict),
            f"Invalid value for `function`: `{function}` in `tool_choice`! {usage}",
        )
        _check("name" in function, f"Expected field `name` in `function` in `tool_choice`! {usage}")
        name = function["name"]
        _check(
            isinstance(name, str) and len(name) > 0,
            f"Invalid `name` in `function`: `{name}` in `tool_choice`! {usage}",
        )
        _check(
            any(t.get("function", {}).get("name") == name for t in tools if isinstance(t, dict)),
            "The tool specified in `tool_choice` does not match any of the specified `tools`",
        )
        return {"type": "function", "function": {"name": name}}
    return choice


def json_schema_from_tools(tool_choice: Any, tools: list[dict]) -> Optional[dict]:
    """The structured-output schema of ``"required"`` or a named tool (vllm.tool_parsers.utils.

    get_json_schema_from_tools): an array of at least one ``{name, parameters}`` object, or the
    named tool's parameters. ``$defs`` are moved to the array's top level.
    """
    if isinstance(tool_choice, dict):
        name = tool_choice["function"]["name"]
        for tool in tools:
            if tool["function"]["name"] == name:
                return copy.deepcopy(tool["function"]["parameters"])
        raise ChatRequestError(f"Tool '{name}' has not been passed in `tools`.")
    if tool_choice != "required":
        return None
    any_of = []
    defs: dict = {}
    for tool in tools:
        params = copy.deepcopy(tool["function"]["parameters"])
        if params:
            for def_name, def_schema in params.pop("$defs", {}).items():
                if def_name in defs and defs[def_name] != def_schema:
                    raise ChatRequestError(
                        f"Tool definition '{def_name}' has multiple schemas, which is not "
                        "supported."
                    )
                defs[def_name] = def_schema
        else:
            params = {"type": "object", "properties": {}}
        any_of.append(
            {
                "properties": {
                    "name": {"type": "string", "enum": [tool["function"]["name"]]},
                    "parameters": params,
                },
                "required": ["name", "parameters"],
            }
        )
    schema: dict = {"type": "array", "minItems": 1, "items": {"type": "object", "anyOf": any_of}}
    if defs:
        schema["$defs"] = defs
    return schema


def _response_schema(response_format: Any) -> Optional[dict]:
    if response_format is None:
        return None
    _check(isinstance(response_format, dict), "Invalid `response_format`")
    kind = response_format.get("type")
    if kind == "text":
        return None
    if kind == "json_schema":
        spec = response_format.get("json_schema")
        _check(isinstance(spec, dict), "`response_format` json_schema needs `json_schema`")
        _check(isinstance(spec.get("name"), str), "`response_format` json_schema needs a `name`")
        schema = spec.get("schema", spec.get("json_schema"))
        _check(isinstance(schema, dict), "`response_format` json_schema needs a `schema` object")
        return copy.deepcopy(schema)
    raise ChatRequestError(
        f"response_format type {kind!r} is not supported by this server: use 'json_schema'"
    )


def read_request(body: Any, *, tool_call_parser: Optional[str]) -> ChatRequest:
    """Check a chat request body and read the fields the route uses.

    Raises:
        ChatRequestError: 400 for a request vllm serve would refuse, or one that asks for
            something this route cannot do (see ``_UNSUPPORTED_FIELDS``).
    """
    _check(isinstance(body, dict), "The request body must be a JSON object")
    body = copy.deepcopy(body)
    messages = body.get("messages")
    _check(isinstance(messages, list), "`messages` must be a list")

    for name, unset_values in _UNSUPPORTED_FIELDS.items():
        if name in body and not _unset(body[name], unset_values):
            raise ChatRequestError(f"`{name}` is not supported by this server")

    user_kwargs = body.get("chat_template_kwargs")
    if user_kwargs is None:
        user_kwargs = {}
    _check(isinstance(user_kwargs, dict), "`chat_template_kwargs` must be an object")
    if body.get("chat_template") is not None or "chat_template" in user_kwargs:
        raise ChatRequestError(
            "Chat template is passed with request, but --trust-request-chat-template is not "
            "set. Refused request with untrusted chat template."
        )
    if "tokenize" in user_kwargs:
        raise ChatRequestError("Found unexpected chat template kwargs from request: {'tokenize'}")

    add_generation_prompt = body.get("add_generation_prompt", True)
    continue_final_message = body.get("continue_final_message", False)
    for name, value in (
        ("add_generation_prompt", add_generation_prompt),
        ("continue_final_message", continue_final_message),
    ):
        _check(isinstance(value, bool), f"`{name}` must be a boolean")
    if continue_final_message and add_generation_prompt:
        raise ChatRequestError(
            "Cannot set both `continue_final_message` and `add_generation_prompt` to True."
        )

    tools = _tools(body.get("tools"))  # first: _tool_choice() reads the tools' names
    tool_choice = _tool_choice(body)
    if tool_choice == "none" and body.get("tool_choice") == "required":
        tools = None  # "required" with an empty tools list: vLLM drops the list
    if tool_call_parser is None and tool_choice not in (None, "none"):
        if tool_choice == "auto":
            raise ChatRequestError(
                '"auto" tool choice requires a tool call parser: start the backend with '
                "tool_call_parser set (vllm serve: --enable-auto-tool-choice and "
                "--tool-call-parser)"
            )
        raise ChatRequestError(
            f'tool_choice="{tool_choice}" requires a tool call parser: start the backend with '
            "tool_call_parser set (vllm serve: --tool-call-parser)"
        )

    # The template's arguments, merged as vLLM merges them (build_chat_params, preprocess_chat,
    # merge_kwargs): None and "auto" mean "not set".
    fields = {
        "add_generation_prompt": add_generation_prompt,
        "continue_final_message": continue_final_message,
        "documents": body.get("documents"),
        "reasoning_effort": body.get("reasoning_effort"),
    }
    request_kwargs = dict(user_kwargs)
    request_kwargs.update({k: v for k, v in fields.items() if not _unset(v, (None, "auto"))})
    template_kwargs = {"tools": tools} if tools is not None else {}
    template_kwargs.update(
        {k: v for k, v in request_kwargs.items() if not _unset(v, (None, "auto"))}
    )

    sampling = {}
    for name in _SAMPLING_FIELDS:
        if body.get(name) is not None:
            sampling[name] = body[name]
    for name in ("presence_penalty", "frequency_penalty"):
        if sampling.get(name) == 0:
            del sampling[name]  # vLLM's default
    if sampling.get("stop") in ([], ""):
        del sampling["stop"]
    if "max_completion_tokens" in sampling:
        max_tokens, max_tokens_param = sampling["max_completion_tokens"], "max_completion_tokens"
    else:
        max_tokens, max_tokens_param = sampling.get("max_tokens"), "max_tokens"
    if "seed" in sampling:
        _check(_is_int(sampling["seed"]), "`seed` must be an integer")
        _check(-(2**63) <= sampling["seed"] < 2**63, "`seed` must fit in a signed 64-bit integer")
    if max_tokens is not None:
        _check(_is_int(max_tokens), f"`{max_tokens_param}` must be an integer")
        _check(max_tokens >= 1, f"max_tokens must be at least 1, got {max_tokens}.")

    response_schema = _response_schema(body.get("response_format"))
    model = body.get("model")
    return ChatRequest(
        body=body,
        conversation=_conversation(messages),
        tools=tools,
        tool_choice=tool_choice,
        template_kwargs=template_kwargs,
        add_special_tokens=bool(body.get("add_special_tokens", False)),
        sampling=sampling,
        max_tokens=max_tokens,
        max_tokens_param=max_tokens_param,
        response_schema=response_schema,
        # vLLM keeps only the first call unless parallel_tool_calls is true (null included).
        parallel_tool_calls=bool(body.get("parallel_tool_calls", True)),
        # reasoning_effort "none" turns include_reasoning off (set_include_reasoning_for_none_effort).
        include_reasoning=body.get("include_reasoning", True) is not False
        and body.get("reasoning_effort") != "none",
        # vLLM's get_chat_request_role: the last message's role when the reply continues it.
        role=messages[-1]["role"] if messages and not add_generation_prompt else "assistant",
        model=model if isinstance(model, str) else None,
    )


def generation_defaults(diff: dict) -> dict:
    """The sampling defaults vLLM takes from a model's generation config (``to_diff_dict()``)."""
    defaults = {k: diff[k] for k in _GENERATION_CONFIG_KEYS if diff.get(k) is not None}
    if "max_new_tokens" in defaults:
        defaults["max_tokens"] = defaults.pop("max_new_tokens")
    return defaults


def _parse_required(text: str) -> list[tuple[str, str]]:
    """The tool calls of a ``"required"`` reply, read as vLLM reads them
    (``TypeAdapter(list[FunctionDefinition]).validate_json``): a JSON array of objects with a string
    ``name`` and an object (or null) ``parameters``.

    Anything else gives no call.
    """
    try:
        items = json.loads(text or "")
    except ValueError:
        return []
    if not isinstance(items, list):
        return []
    calls = []
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            return []
        description = item.get("description")
        parameters = item.get("parameters")
        if description is not None and not isinstance(description, str):
            return []
        if parameters is not None and not isinstance(parameters, dict):
            return []
        calls.append((item["name"], json.dumps(parameters, ensure_ascii=False)))
    return calls


def _tool_call_id() -> str:
    return f"chatcmpl-tool-{uuid.uuid4().hex}"


class ChatSupport:
    """What the route needs from the model: its tokenizer, its generation defaults, vLLM's
    parsers, and what the Dragon pipeline can take.

    Built by :func:`load_chat_support`; tests build it with fakes.

    Args:
        tokenizer: The model's Hugging Face tokenizer (``apply_chat_template``, ``encode``).
        generation_defaults: Sampling defaults from the model's generation config, see
            :func:`generation_defaults`.
        max_model_len: The pipeline's context window (``ModelConfig.max_model_len``).
        pipeline_max_tokens: The pipeline's own ``max_tokens``, used when Dragon cannot take
            per-request sampling.
        validate_sampling: Dragon's check of a per-request sampling override (slot 8), or None
            when the Dragon build cannot take one: the pipeline's own values then apply, and a
            request that sets a sampling field is refused.
        tool_call_parser: Name of vLLM's tool parser (e.g. ``"hermes"``), or None.
        tool_parser_cls: vLLM's tool parser class for that name.
        reasoning_parser_cls: vLLM's reasoning parser class, or None.
        request_model: vLLM's ``ChatCompletionRequest``, given to vLLM's parsers; None hands them
            the request body.
    """

    def __init__(
        self,
        tokenizer: Any,
        *,
        generation_defaults: dict,
        max_model_len: int,
        pipeline_max_tokens: int,
        validate_sampling: Optional[Callable[[dict], dict]],
        tool_call_parser: Optional[str] = None,
        tool_parser_cls: Any = None,
        reasoning_parser_cls: Any = None,
        request_model: Any = None,
    ):
        self.tokenizer = tokenizer
        self.generation_defaults = dict(generation_defaults)
        self.max_model_len = max_model_len
        self.pipeline_max_tokens = pipeline_max_tokens
        self.validate_sampling = validate_sampling
        self.tool_call_parser = tool_call_parser
        self.tool_parser_cls = tool_parser_cls
        self.reasoning_parser_cls = reasoning_parser_cls
        self.request_model = request_model

    # ---------------------------------------------------------------- request

    def prepare(self, body: Any, *, text_prompt: bool = False) -> PreparedChat:
        """Read a request body and make it ready for Dragon.

        With ``text_prompt`` (pre-batch mode) it also finds the prompt as text
        (``PreparedChat.prompt_text``).

        Raises:
            ChatRequestError: 400, as vllm serve would answer, or for what the route cannot do.
        """
        request = read_request(body, tool_call_parser=self.tool_call_parser)
        vllm_request = self._vllm_request(request)  # refuses what vLLM's request model refuses
        if self.validate_sampling is None and request.sampling:
            raise ChatRequestError(
                "This Dragon build cannot take sampling parameters per request, so the route "
                f"refuses {sorted(request.sampling)}; the pipeline's ModelConfig values apply "
                "to requests that set none"
            )
        ids, text = self.render(request)
        override, max_tokens = self._sampling(request, len(ids))
        user_text = next(
            (m["content"] for m in reversed(request.conversation) if m["role"] == "user"), ""
        )
        return PreparedChat(
            request=request,
            prompt_token_ids=ids,
            json_schema=request.json_schema,
            sampling_override=override,
            max_tokens=max_tokens,
            user_text=user_text,
            vllm_request=vllm_request,
            prompt_text=self.text_prompt(text, ids) if text_prompt else None,
        )

    def render(self, request: ChatRequest) -> tuple[list[int], str]:
        """The prompt's token ids and text: the chat template's text, tokenized as vLLM tokenizes
        it."""
        kwargs = dict(request.template_kwargs)
        tools = kwargs.pop("tools", None)
        try:
            text = self.tokenizer.apply_chat_template(
                request.conversation, tools=tools, tokenize=False, **kwargs
            )
        except Exception as e:  # a template error is the request's fault, as in vLLM
            raise ChatRequestError(f"The chat template failed on this request: {e}")
        ids = list(self.tokenizer.encode(text, add_special_tokens=request.add_special_tokens))
        return ids, text

    def text_prompt(self, text: str, ids: list[int]) -> Optional[str]:
        """The prompt as text that vLLM tokenizes back to ``ids``, or None.

        A Dragon pre-batch item takes text prompts, which vLLM tokenizes with special tokens
        (``default_cmpl_tok_params``), while the chat route tokenizes the template's text without
        them, as vllm serve does. The text serves when both give the same ids (Qwen3's tokenizer
        adds none); so does the text without its leading BOS when the tokenizer adds that BOS
        again (Llama's).
        """
        if not self._adds_special_tokens:
            return text  # vLLM's tokenization is then the route's: the ids are the text's
        candidates = [text]
        bos = getattr(self.tokenizer, "bos_token", None)
        if isinstance(bos, str) and bos and text.startswith(bos):
            candidates.append(text[len(bos) :])
        for candidate in candidates:
            if list(self.tokenizer.encode(candidate, add_special_tokens=True)) == ids:
                return candidate
        return None

    @functools.cached_property
    def _adds_special_tokens(self) -> bool:
        """Whether the tokenizer adds special tokens when asked to (Llama's BOS; Qwen3's none).

        A tokenizer adds the same ones to any text, so one probe tells.
        """
        probe = "Hello, world."
        added = self.tokenizer.encode(probe, add_special_tokens=True)
        return list(added) != list(self.tokenizer.encode(probe, add_special_tokens=False))

    def _sampling(self, request: ChatRequest, prompt_len: int) -> tuple[Optional[dict], int]:
        """The sampling override and the reply's token limit (vllm's get_max_tokens and
        to_sampling_params).

        Raises ChatRequestError when the prompt does not fit.
        """
        limit = self.max_model_len
        requested = request.max_tokens
        if prompt_len > limit - (requested or 0):
            if requested:
                raise ChatRequestError(
                    f"This model's maximum context length is {limit} tokens. However, you "
                    f"requested {requested} output tokens and your prompt contains "
                    f"{prompt_len} input tokens, for a total of {prompt_len + requested} "
                    "tokens. Please reduce the length of the input prompt or the number of "
                    "requested output tokens."
                )
            raise ChatRequestError(
                f"Input length ({prompt_len}) exceeds model's maximum context length ({limit})."
            )
        if self.validate_sampling is None:
            return None, min(limit - prompt_len, self.pipeline_max_tokens)

        fallback = (
            requested if requested is not None else self.generation_defaults.get("max_tokens")
        )
        max_tokens = min(v for v in (limit - prompt_len, fallback) if v is not None)
        _check(max_tokens >= 1, f"max_tokens must be at least 1, got {max_tokens}.")
        override: dict = {}
        for name, neutral in _NEUTRAL_SAMPLING.items():
            value = request.sampling.get(name)
            override[name] = (
                value if value is not None else self.generation_defaults.get(name, neutral)
            )
        override["max_tokens"] = max_tokens
        for name in ("seed", "stop", "presence_penalty", "frequency_penalty"):
            if name in request.sampling:
                override[name] = request.sampling[name]
        if isinstance(override.get("stop"), str):
            override["stop"] = [override["stop"]]
        try:
            override = self.validate_sampling(override)
        except (TypeError, ValueError) as e:
            raise ChatRequestError(str(e))
        return override, max_tokens

    # ---------------------------------------------------------------- reply

    def _vllm_request(self, request: ChatRequest) -> Any:
        """VLLM's ``ChatCompletionRequest`` for the body (its parsers take one), or the body when
        vLLM's request model is not loaded (no parser set)."""
        if self.request_model is None:
            return request.body
        try:
            return self.request_model.model_validate(request.body)
        except Exception as e:
            raise ChatRequestError(f"Invalid request: {e}")

    def reply(
        self,
        prepared: PreparedChat,
        text: str,
        *,
        finish_reason: Optional[str],
        completion_tokens: Optional[int],
        served_model: str,
        request_id: Optional[str] = None,
    ) -> dict:
        """The response body for Dragon's reply text (vLLM's chat_completion_full_generator).

        ``finish_reason`` and ``completion_tokens`` are Dragon's; None (a Dragon build that does
        not report them) makes the route count the reply's tokens itself and infer the finish
        reason from the token limit.
        """
        request = prepared.request
        if completion_tokens is None:
            completion_tokens = len(self.tokenizer.encode(text, add_special_tokens=False))
            if finish_reason is None:
                finish_reason = "length" if completion_tokens >= prepared.max_tokens else "stop"
                if finish_reason == "stop":
                    completion_tokens += 1  # the end-of-turn token vLLM counts
        finish_reason = finish_reason or "stop"

        reasoning = None
        content: Optional[str] = text
        vllm_request = prepared.vllm_request
        # Dragon's engine holds a JSON schema from the first token (it has no reasoning parser to
        # wait for "</think>", as vllm serve's engine does), so such a reply has no reasoning: all
        # of it is the content. vLLM's qwen3 parser would read it all as reasoning when thinking is
        # on, the template's default.
        if self.reasoning_parser_cls is not None and prepared.json_schema is None:
            parser = self.reasoning_parser_cls(
                self.tokenizer, chat_template_kwargs=request.body.get("chat_template_kwargs")
            )
            reasoning, content = parser.extract_reasoning(text, request=vllm_request)
            if not request.include_reasoning:
                reasoning = None

        tool_calls: list[dict] = []
        auto_called = False
        choice = request.tool_choice
        if request.named_tool is not None:
            tool_calls = [self._call(request.named_tool, content or "")]
            content = ""
        elif choice == "required":
            tool_calls = [self._call(n, a) for n, a in _parse_required(content or "")]
            content = ""
        elif request.tools and choice == "auto" and self.tool_parser_cls is not None:
            parser = self.tool_parser_cls(self.tokenizer, getattr(vllm_request, "tools", None))
            info = parser.extract_tool_calls(content if content is not None else "", vllm_request)
            if info is not None and info.tools_called and info.tool_calls:
                auto_called = True
                for call in info.tool_calls:
                    tool_calls.append(
                        {
                            "id": call.id or _tool_call_id(),
                            "type": "function",
                            "function": {
                                "name": call.function.name,
                                "arguments": call.function.arguments,
                            },
                        }
                    )
                content = info.content
                if content and content.strip() == "":
                    content = None

        if not request.parallel_tool_calls:
            tool_calls = tool_calls[:1]
        if auto_called or (choice == "required" and finish_reason == "stop"):
            finish_reason = "tool_calls"

        prompt_tokens = len(prepared.prompt_token_ids)
        return {
            "id": f"chatcmpl-{request_id or uuid.uuid4().hex}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": request.model or served_model,
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": request.role,
                        "content": content,
                        "refusal": None,
                        "tool_calls": tool_calls,
                        "reasoning": reasoning,
                    },
                    "logprobs": None,
                    "finish_reason": finish_reason,
                    "stop_reason": None,
                }
            ],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        }

    @staticmethod
    def _call(name: str, arguments: str) -> dict:
        return {
            "id": _tool_call_id(),
            "type": "function",
            "function": {"name": name, "arguments": arguments},
        }


def _vllm_attr(paths: tuple[str, ...], name: str) -> Any:
    """``name`` from the first of the modules that has it (vLLM moves things between versions)."""
    import importlib

    for path in paths:
        try:
            return getattr(importlib.import_module(path), name)
        except (ImportError, AttributeError):
            continue
    raise ImportError(f"{name} not found in {paths}")


def _vllm_version() -> str:
    try:
        import vllm

        return str(getattr(vllm, "__version__", "?"))
    except ImportError:
        return "?"


def load_chat_support(
    model: Any,
    *,
    tool_call_parser: Optional[str],
    reasoning_parser: Optional[str],
    validate_sampling: Optional[Callable[[dict], dict]],
    tokenizer_factory: Optional[Callable[[Any], Any]] = None,
) -> ChatSupport:
    """Load the model's tokenizer and generation config, and vLLM's parsers.

    Blocking (several seconds: transformers and vLLM imports, the tokenizer files): call it off
    the event loop.

    Args:
        model: The backend's Dragon ``ModelConfig``.
        tool_call_parser: vLLM's tool parser name (``vllm serve --tool-call-parser``), or None.
        reasoning_parser: vLLM's reasoning parser name (``--reasoning-parser``), or None.
        validate_sampling: Dragon's sampling override check, None when the build has none.
        tokenizer_factory: Builds the tokenizer from ``model``; the default loads it with
            transformers' ``AutoTokenizer``.
    """
    token = getattr(model, "hf_token", None) or None
    if tokenizer_factory is None:
        from transformers import AutoTokenizer

        tokenizer = AutoTokenizer.from_pretrained(model.model_name, token=token)
    else:
        tokenizer = tokenizer_factory(model)

    diff: dict = {}
    try:
        from transformers import GenerationConfig

        diff = GenerationConfig.from_pretrained(model.model_name, token=token).to_diff_dict()
    except Exception as e:  # vLLM, too, goes on without one
        logger.info(f"No generation config for {model.model_name}: {e}")
    defaults = generation_defaults(diff)
    if defaults.get("min_p"):
        logger.warning(
            f"The model's generation config sets min_p={defaults['min_p']}, which Dragon cannot "
            "take per request; replies use no min_p"
        )

    tool_parser_cls = reasoning_parser_cls = request_model = None
    if tool_call_parser or reasoning_parser:
        request_model = _vllm_attr(
            (
                "vllm.entrypoints.openai.chat_completion.protocol",
                "vllm.entrypoints.openai.protocol",
            ),
            "ChatCompletionRequest",
        )
    if tool_call_parser:
        manager = _vllm_attr(
            ("vllm.tool_parsers", "vllm.entrypoints.openai.tool_parsers"), "ToolParserManager"
        )
        tool_parser_cls = manager.get_tool_parser(tool_call_parser)
    if reasoning_parser:
        manager = _vllm_attr(("vllm.reasoning",), "ReasoningParserManager")
        reasoning_parser_cls = manager.get_reasoning_parser(reasoning_parser)
        if not callable(getattr(reasoning_parser_cls, "extract_reasoning", None)):
            # vLLM 0.11 named it extract_reasoning_content; its qwen3 parser also ignores
            # enable_thinking. One error here, not one per reply.
            raise RuntimeError(
                f"vLLM {_vllm_version()}'s reasoning parser {reasoning_parser!r} has no "
                "extract_reasoning(): the chat route needs a newer vLLM (it is tested with 0.19.1)"
            )

    return ChatSupport(
        tokenizer,
        generation_defaults=defaults,
        max_model_len=model.max_model_len,
        pipeline_max_tokens=model.max_tokens,
        validate_sampling=validate_sampling,
        tool_call_parser=tool_call_parser,
        tool_parser_cls=tool_parser_cls,
        reasoning_parser_cls=reasoning_parser_cls,
        request_model=request_model,
    )
