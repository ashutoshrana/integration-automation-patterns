"""Contract between KafkaEventEnvelope and kafka-python's producer, when that extra is installed."""

import inspect
from importlib.metadata import version

import pytest

pytest.importorskip("kafka")
from kafka import KafkaProducer

from integration_automation_patterns.kafka_envelope import KafkaEventEnvelope
from integration_automation_patterns.trace_context import TraceContext


def test_producer_record_matches_kafka_python_send():
    installed = version("kafka-python")
    major = int(installed.split(".", 1)[0])
    assert major < 4, f"kafka-python {installed} is past the qualified 2.3 and 3.x range"
    envelope = KafkaEventEnvelope.create(
        event_type="AccountUpdated",
        source_system="salesforce",
        payload={"account_id": "001"},
        topic="crm.accounts.v1",
        partition_key="001",
    ).with_trace(TraceContext(traceparent="00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"))
    record = envelope.to_producer_record()
    accepted = set(inspect.signature(KafkaProducer.send).parameters) - {"self"}
    assert set(record) <= accepted
    assert isinstance(record["value"], bytes)
    assert isinstance(record["headers"], list)
    assert any(key == "traceparent" and isinstance(value, bytes) for key, value in record["headers"])
