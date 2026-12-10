"""Input queue placement is explicit; default and response placement stay unchanged."""

import inspect
from unittest.mock import Mock

import pytest

pytest.importorskip("dragon.ai.inference")
from rhapsody.backends.ai import vllm


@pytest.mark.parametrize("policy", [None, "host-policy"])
def test_input_queue_policy_is_forwarded_once_and_queue_is_reused(monkeypatch, policy):
    queue = object()
    factory = Mock(return_value=queue)
    monkeypatch.setattr(vllm, "DragonQueue", factory)
    monkeypatch.setattr(vllm, "_QUEUE_REGISTRY", {})
    backend = object.__new__(vllm.DragonVllmInferenceBackend)
    backend._instance_id = "placed-input"
    backend.input_queue_policy = policy
    assert backend._get_input_queue() is queue
    assert backend._get_input_queue() is queue
    if policy is None:
        factory.assert_called_once_with()
    else:
        factory.assert_called_once_with(policy=policy)


def test_input_queue_host_constructs_policy_inside_rhapsody(monkeypatch):
    factory = Mock(return_value=object())
    monkeypatch.setattr(vllm, "DragonQueue", factory)
    monkeypatch.setattr(vllm, "_QUEUE_REGISTRY", {})
    backend = vllm.DragonVllmInferenceBackend(
        model=vllm.ModelConfig(
            model_name="test-model", hf_token="", tp_size=1, use_async_streaming=True
        ),
        batching=vllm.BatchingConfig(enabled=False),
        input_queue_host="node-a",
    )
    backend._get_input_queue()
    policy = factory.call_args.kwargs["policy"]
    assert policy.host_name == "node-a"
    assert backend.input_queue_host == "node-a"


def test_allocation_hosts_preserves_dragon_node_offset_order(monkeypatch):
    from types import SimpleNamespace

    from dragon.native import machine

    monkeypatch.setattr(machine, "System", lambda: SimpleNamespace(nodes=[7, 3]))
    monkeypatch.setattr(
        machine, "Node", lambda node: SimpleNamespace(hostname={7: "node-z", 3: "node-a"}[node])
    )
    assert vllm.DragonVllmInferenceBackend.allocation_hosts() == ("node-z", "node-a")


def test_input_queue_host_and_policy_are_mutually_exclusive():
    with pytest.raises(ValueError, match="not both"):
        vllm.DragonVllmInferenceBackend(
            model=vllm.ModelConfig(
                model_name="test-model", hf_token="", tp_size=1, use_async_streaming=True
            ),
            batching=vllm.BatchingConfig(enabled=False),
            input_queue_host="node-a",
            input_queue_policy=object(),
        )


def test_input_queue_policy_is_optional():
    parameter = inspect.signature(vllm.DragonVllmInferenceBackend).parameters["input_queue_policy"]
    assert parameter.default is None
