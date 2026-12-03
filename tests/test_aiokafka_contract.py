"""aiokafka 0.15.0 send() accepts the envelope kwargs. Skipped unless that extra is installed."""

import inspect

import pytest

pytest.importorskip("aiokafka")
from aiokafka import AIOKafkaProducer

from integration_automation_patterns import KafkaEventEnvelope, TraceContext, aiokafka_send_kwargs


def test_send_signature_accepts_envelope_kwargs():
    envelope = KafkaEventEnvelope.create(
        event_type="AccountUpdated",
        source_system="salesforce",
        payload={"account_id": "001"},
        topic="crm.accounts.v1",
        partition_key="001",
    ).with_trace(TraceContext(traceparent="00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"))
    kwargs = aiokafka_send_kwargs(envelope)
    accepted = set(inspect.signature(AIOKafkaProducer.send).parameters) - {"self"}
    assert set(kwargs) <= accepted
    assert isinstance(kwargs["value"], bytes)
    assert isinstance(kwargs["key"], bytes)
    assert kwargs["headers"][0][0] == "traceparent"
    assert isinstance(kwargs["headers"][0][1], bytes)
