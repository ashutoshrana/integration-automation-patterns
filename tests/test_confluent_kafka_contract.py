"""confluent-kafka 2.16.2 accepts the envelope kwargs. Skipped unless that extra is installed."""

import pytest

pytest.importorskip("confluent_kafka")
from confluent_kafka import Producer

from integration_automation_patterns import KafkaEventEnvelope, TraceContext, confluent_produce_kwargs


def test_produce_accepts_envelope_kwargs():
    envelope = KafkaEventEnvelope.create(
        event_type="AccountUpdated",
        source_system="salesforce",
        payload={"account_id": "001"},
        topic="crm.accounts.v1",
        partition_key="001",
    ).with_trace(TraceContext(traceparent="00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"))
    kwargs = confluent_produce_kwargs(envelope)
    assert set(kwargs) == {"topic", "value", "key", "headers"}
    assert isinstance(kwargs["key"], bytes)
    assert isinstance(kwargs["value"], bytes)
    producer = Producer({"bootstrap.servers": "127.0.0.1:1", "socket.timeout.ms": 10})
    producer.produce(**kwargs)
