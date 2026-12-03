"""The fakes of the Dragon-runtime agent tests (``tests/integration/fake_agent_pipeline.py``).

What can run without Dragon: the fake fleet's counting and reports, its replies read by the real
``FleetChatClient`` (with Dragon replaced at its boundary, as in
``test_backend_agents_experimental``), and the fake pipeline's usage totals and node observation.
"""

import asyncio
import contextvars
import pickle
import sys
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
