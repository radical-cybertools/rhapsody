"""The fakes of the Dragon-runtime agent tests (``tests/integration/fake_agent_pipeline.py``).

What can run without Dragon: the fake fleet's counting and reports, its replies read by the real
``FleetChatClient`` (with Dragon replaced at its boundary, as in
``test_backend_agents_experimental``), the fake pipeline's usage totals and node observation, and
its streaming mode (accepted announcements, cancels read from a control queue) with a standard
queue standing in for the Dragon control queue. One test checks the wire shapes against Dragon's
own protocol helpers and is skipped where Dragon's inference package is not installed.
"""

import asyncio
import contextvars
import pickle
import queue
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))

import fake_agent_pipeline as fake  # noqa: E402

from rhapsody.backends.agents import _experimental as exp  # noqa: E402
from rhapsody.backends.agents._experimental import FLEET_FACTORY  # noqa: E402
from rhapsody.backends.agents._experimental import ModelClientConfig  # noqa: E402
from rhapsody.backends.agents._experimental import TurnUsage  # noqa: E402
from rhapsody.backends.agents._experimental import UsageRecorder  # noqa: E402

CURRENT = contextvars.ContextVar("fake_current_agent", default=None)


class SharedList:
    """A picklable stand-in for a Dragon queue: every copy puts into one list."""

    records: list = []

    def put(self, item):
        SharedList.records.append(item)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    SharedList.records = []
    UsageRecorder._instance = None
    monkeypatch.setattr(
        exp, "_dragon", lambda: SimpleNamespace(current_agent=CURRENT, hostname=lambda: "node-b")
    )


def user(text):
    return {"role": "user", "content": text}


def conversation(*texts):
    """User and assistant messages in turn, ending with the user's ``texts[-1]``."""
    return [
        {"role": "user" if i % 2 == 0 else "assistant", "content": text}
        for i, text in enumerate(texts)
    ]


def in_turn(agent_id, coro):
    """Run ``coro`` as Dragon runs a turn: with current_agent set."""

    async def wrapped():
        CURRENT.set(SimpleNamespace(agent_id=agent_id, tool_context=None))
        return await coro

    return asyncio.run(wrapped())


# --------------------------------------------------------------------------- fake fleet


def test_fake_fleet_answers_like_the_pipeline_and_counts_calls_tokens_and_agents():
    fleet = fake.FakeFleet((0, 2), "node-a", SharedList())

    first = asyncio.run(fleet.ainvoke("a-1", [user("q1")]))
    asyncio.run(fleet.ainvoke("a-1", conversation("q1", "answer", "q2")))
    asyncio.run(fleet.ainvoke("a-2", [user("q3")]))

    assert first == fake.FleetReply("answer:q1|users=1", (), fake.FleetUsage(10, 5, 2))
    counts = fleet.counts()
    assert counts["calls"] == 3
    assert counts["usage"] == {"prompt_tokens": 50, "completion_tokens": 15, "cached_tokens": 6}
    assert counts["agents"] == {"a-1": 2, "a-2": 1}
    assert counts["rejected"] == []
    assert (counts["host"], counts["process"]) == ("node-a", [0, 2])


def test_fake_fleet_reports_start_when_built_and_its_counts_once_when_closed():
    fleet = fake.FakeFleet((1, 2), "node-b", SharedList())
    asyncio.run(fleet.ainvoke("a-1", [user("q")]))
    for transport in fleet.transports:  # as FleetChatClient.shutdown() closes them
        asyncio.run(transport.aclose())
    asyncio.run(fleet.aclose())

    start, close = SharedList.records
    identity = {"fleet": fleet.fleet_id, "host": "node-b", "pid": fleet.pid, "process": [1, 2]}
    assert start == {"event": "start", **identity}
    assert close["event"] == "close" and close["fleet"] == fleet.fleet_id
    assert close["calls"] == 1 and close["agents"] == {"a-1": 1}


@pytest.mark.parametrize(
    ("messages", "tools", "params"),
    [
        ([user("q")], [{"type": "function"}], {}),
        ([user("q")], None, {"response_format": {"type": "json_schema"}}),
        ([user("q")], None, {"tool_choice": "none"}),
        (conversation("q", "a"), None, {}),
        ([], None, {}),
    ],
    ids=["tools", "schema", "tool-choice", "ends-with-assistant", "empty"],
)
def test_fake_fleet_rejects_calls_an_agent_without_tools_does_not_make(messages, tools, params):
    fleet = fake.FakeFleet((0, 1), "node-a")

    with pytest.raises(ValueError, match="fake fleet rejected"):
        asyncio.run(fleet.ainvoke("a-1", messages, tools=tools, **params))

    counts = fleet.counts()
    assert counts["calls"] == 0 and len(counts["rejected"]) == 1


def test_fleet_client_builds_one_fake_fleet_per_process_and_reads_its_replies():
    options = {
        "builder": "fake_agent_pipeline:fake_fleet",
        "hosts": ["node-a", "node-b"],
        "builder_kwargs": {"report": fake.encode_handle(SharedList())},
    }
    client = exp.fleet_chat_client(options, None, 8)  # this "node" is node-b, index 1
    recorder = UsageRecorder.get()
    recorder.start_turn("a-7")

    text = in_turn("a-7", client.chat(conversation("q1", "a1", "q2")))
    asyncio.run(client.shutdown())

    assert text == "answer:q2|users=2"
    assert recorder.end_turn("a-7") == TurnUsage(30, 5, 2, 1, False)
    start, close = SharedList.records
    assert start["process"] == close["process"] == [1, 2]
    assert close["calls"] == 1 and close["agents"] == {"a-7": 1}
    assert close["usage"] == {"prompt_tokens": 30, "completion_tokens": 5, "cached_tokens": 2}


def test_an_encoded_report_queue_keeps_the_client_configs_key_the_same_in_every_process():
    """Each session gets its own copy of the config; the key must not depend on the copy."""

    def config(report):
        return ModelClientConfig(
            factory=FLEET_FACTORY, options={"builder_kwargs": {"report": report}}
        )

    encoded = config(fake.encode_handle(SharedList()))
    raw = config(SharedList())

    assert pickle.loads(pickle.dumps(encoded)).key() == encoded.key()
    assert pickle.loads(pickle.dumps(raw)).key() != raw.key()  # repr names the object's address
    assert isinstance(fake.decode_handle(encoded.options["builder_kwargs"]["report"]), SharedList)


# --------------------------------------------------------------------------- fake pipeline


class Channel:
    def __init__(self, cuid):
        self.cuid = cuid


class ReplyQueue:
    """The proxy's shared reply queue as the pipeline sees it: a channel id and a node."""

    lookups = 0

    def __init__(self, cuid, node):
        self._main_channel = Channel(cuid)
        self._node = node

    @property
    def node(self):
        ReplyQueue.lookups += 1
        if isinstance(self._node, Exception):
            raise self._node
        return self._node


class ReplyHandle:  # the name check_request looks for
    def __init__(self, queue):
        self.queue = queue
        self.replies = []

    def put(self, obj, block=True, timeout=None):
        self.replies.append(obj)


class ListQueue:
    def __init__(self, items=()):
        self.items = list(items)

    def get(self):
        return self.items.pop(0)

    def put(self, item):
        self.items.append(item)


def request(messages, reply_to):
    """What DragonQueueLLMProxy.chat sends with shared replies and no tools."""
    return ("", messages, reply_to, time.time(), None, None, False, False, None, "r", None, None)


def test_serve_sums_usage_and_records_the_node_of_each_agents_first_prompt():
    ReplyQueue.lookups = 0
    # A new copy of the sender's queue comes with every request; the channel id is the same.
    node0 = [ReplyHandle(ReplyQueue(cuid=7, node=0)) for _ in range(2)]
    node1 = [ReplyHandle(ReplyQueue(cuid=9, node=1)) for _ in range(2)]
    inbox = ListQueue(
        [
            request([user("qa")], node0[0]),
            request(conversation("qa", "answer", "qa2"), node0[1]),
            request([user("qb")], node1[0]),
            request([user(f"{fake.FAIL_MARK} qc")], node1[1]),
            fake.STOP,
        ]
    )
    done = ListQueue()

    fake.serve(inbox, done)

    (report,) = done.items
    assert report["handled"] == 4 and report["rejected"] == []
    # The failed call has no counts; the others: 10 tokens per message, 5 out, 2 cached.
    assert report["usage"] == {"prompt_tokens": 50, "output_tokens": 15, "cached_prompt_tokens": 6}
    assert report["first_prompt_nodes"] == {"qa": 0, "qb": 1, f"{fake.FAIL_MARK} qc": 1}
    assert ReplyQueue.lookups == 2  # once per channel
    assert node0[0].replies[0]["assistant"] == "answer:qa|users=1"
    assert isinstance(node1[1].replies[0], RuntimeError)


def test_reply_node_is_none_when_the_node_cannot_be_read():
    handle = ReplyHandle(ReplyQueue(cuid=3, node=RuntimeError("no Global Services")))
    assert fake.reply_node(handle, {}) is None
    assert fake.reply_node(SimpleNamespace(), {}) is None


# --------------------------------------------------------------------------- streaming mode


class ControlQueue(queue.Queue):
    """A worker control queue as the fake pipeline uses it: get(timeout=...) and serialize()."""

    def serialize(self):
        return b"control-queue-descriptor"


def streaming_pipeline():
    return fake.FakePipeline(fake.STREAMING, ControlQueue())


def accepted_token(handle):
    """The cancel token of the accepted announcement ``handle`` got first."""
    tag, token, _, _ = handle.replies[0]
    assert tag == fake.ACCEPTED_TAG
    return token


def test_streaming_sends_accepted_with_the_control_queue_then_the_reply():
    pipeline = streaming_pipeline()
    handles = [ReplyHandle(ReplyQueue(cuid=1, node=0)) for _ in range(2)]

    for i, handle in enumerate(handles):
        pipeline.handle(request([user(f"q{i}")], handle))

    tokens = set()
    for i, handle in enumerate(handles):
        announcement, reply = handle.replies
        tag, token, worker_key, control_desc = announcement
        assert (tag, control_desc) == (fake.ACCEPTED_TAG, b"control-queue-descriptor")
        assert token.startswith("r-") and worker_key
        assert reply["assistant"] == f"answer:q{i}|users=1"
        tokens.add(token)
    assert len(tokens) == 2  # one token per request, though both share the request id "r"
    report = pipeline.report()
    assert (report["mode"], report["handled"], report["accepted"]) == ("streaming", 2, 2)


def test_streaming_announcement_and_cancel_have_dragons_wire_shapes():
    protocol = pytest.importorskip("dragon.ai.inference.protocol")
    pipeline = streaming_pipeline()
    handle = ReplyHandle(ReplyQueue(cuid=1, node=0))
    pipeline.handle(request([user(f"{fake.SLOW_MARK} q")], handle))

    accepted = protocol.parse_accepted(handle.replies[0])
    pipeline.handle_control(protocol.make_cancel(accepted.cancel_token))

    assert accepted.control_queue_desc == b"control-queue-descriptor"
    assert pipeline.report()["cancelled"] == [f"{fake.SLOW_MARK} q"]
    assert pipeline.report()["rejected"] == []


def test_streaming_cancel_before_the_reply_withholds_it_and_its_usage():
    pipeline = streaming_pipeline()
    slow = ReplyHandle(ReplyQueue(cuid=1, node=0))
    quick = ReplyHandle(ReplyQueue(cuid=1, node=0))
    pipeline.handle(request([user(f"{fake.SLOW_MARK} q")], slow))
    pipeline.handle(request([user("q2")], quick))

    pipeline.handle_control((fake.CANCEL_TAG, accepted_token(slow)))
    pipeline.wait_for_replies()

    assert len(slow.replies) == 1  # the announcement only
    report = pipeline.report()
    assert report["cancelled"] == [f"{fake.SLOW_MARK} q"] and report["late_cancels"] == 0
    assert report["usage"] == {"prompt_tokens": 10, "output_tokens": 5, "cached_prompt_tokens": 2}


def test_streaming_cancel_after_the_reply_counts_as_late():
    pipeline = streaming_pipeline()
    handle = ReplyHandle(ReplyQueue(cuid=1, node=0))
    pipeline.handle(request([user("q")], handle))

    pipeline.handle_control((fake.CANCEL_TAG, accepted_token(handle)))

    report = pipeline.report()
    assert (report["cancelled"], report["late_cancels"], report["rejected"]) == ([], 1, [])
    assert handle.replies[1]["assistant"] == "answer:q|users=1"


@pytest.mark.parametrize(
    "make_item",
    [
        lambda: ("not-a-cancel", "t"),
        lambda: (fake.CANCEL_TAG,),
        lambda: (fake.CANCEL_TAG, 7),
        lambda: (fake.CANCEL_TAG, "never-sent"),
    ],
    ids=["wrong-tag", "no-token", "token-not-str", "unknown-token"],
)
def test_streaming_rejects_a_control_message_that_is_not_a_cancel_it_announced(make_item):
    pipeline = streaming_pipeline()

    pipeline.handle_control(make_item())

    report = pipeline.report()
    assert len(report["rejected"]) == 1 and report["cancelled"] == []


def test_streaming_failed_call_gets_accepted_then_the_error():
    pipeline = streaming_pipeline()
    handle = ReplyHandle(ReplyQueue(cuid=1, node=0))

    pipeline.handle(request([user(f"{fake.FAIL_MARK} q")], handle))

    announcement, error = handle.replies
    assert announcement[0] == fake.ACCEPTED_TAG
    assert isinstance(error, RuntimeError)


def test_streaming_rejected_request_gets_the_error_without_an_announcement():
    pipeline = streaming_pipeline()
    handle = ReplyHandle(ReplyQueue(cuid=1, node=0))
    streamed = list(request([user("q")], handle))
    streamed[7] = True  # stream

    pipeline.handle(tuple(streamed))

    (error,) = handle.replies
    assert isinstance(error, ValueError) and "rejected" in str(error)
    assert pipeline.report()["accepted"] == 0


def test_dynamic_sends_the_reply_only():
    pipeline = fake.FakePipeline(fake.DYNAMIC)
    handle = ReplyHandle(ReplyQueue(cuid=1, node=0))

    pipeline.handle(request([user("q")], handle))

    (reply,) = handle.replies
    assert reply["assistant"] == "answer:q|users=1"
    report = pipeline.report()
    assert (report["mode"], report["accepted"], report["cancelled"]) == ("dynamic", 0, [])


@pytest.mark.parametrize(
    "make",
    [lambda: fake.FakePipeline("pre-batch"), lambda: fake.FakePipeline(fake.STREAMING)],
    ids=["unknown-mode", "streaming-without-control-queue"],
)
def test_fake_pipeline_refuses_an_unknown_mode_or_streaming_without_a_control_queue(make):
    with pytest.raises(ValueError):
        make()


def test_serve_streaming_reads_cancels_from_the_control_queue_while_it_serves():
    """serve() in a thread, as the Dragon process runs it: a cancel put on the control queue while
    a slow reply waits withholds that reply and shows up in the report."""
    inbox, done, control = queue.Queue(), ListQueue(), ControlQueue()
    server = threading.Thread(target=fake.serve, args=(inbox, done, fake.STREAMING, control))
    server.start()
    slow = ReplyHandle(ReplyQueue(cuid=1, node=0))
    inbox.put(request([user(f"{fake.SLOW_MARK} q")], slow))
    deadline = time.monotonic() + 10
    while not slow.replies and time.monotonic() < deadline:
        time.sleep(0.01)

    control.put((fake.CANCEL_TAG, accepted_token(slow)))
    inbox.put(fake.STOP)
    server.join(fake.SLOW_SECONDS + 15)

    assert not server.is_alive()
    (report,) = done.items
    assert report["cancelled"] == [f"{fake.SLOW_MARK} q"] and report["rejected"] == []
    assert len(slow.replies) == 1


def test_serve_refuses_an_unknown_mode():
    with pytest.raises(ValueError, match="mode"):
        fake.serve(ListQueue([fake.STOP]), ListQueue(), "pre-batch")
