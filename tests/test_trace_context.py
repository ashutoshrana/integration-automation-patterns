import json

import pytest

from integration_automation_patterns import (
    AzureServiceBusEnvelope,
    EventEnvelope,
    GCPPubSubEnvelope,
    KafkaEventEnvelope,
    RabbitMQEnvelope,
    SQSEventEnvelope,
    TraceContext,
)
from integration_automation_patterns.trace_context import trace_from_mappings
from integration_automation_patterns.webhook_handler import WebhookHandler

TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
TRACE = TraceContext(traceparent=TRACEPARENT, tracestate="vendor=value", baggage="userId=alice")


def test_traceparent_rules():
    assert TraceContext(traceparent=TRACEPARENT.upper()).traceparent == TRACEPARENT
    with pytest.raises(ValueError):
        TraceContext(traceparent="00-" + "0" * 32 + "-b7ad6b7169203331-01")
    with pytest.raises(ValueError):
        TraceContext(traceparent="ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
    assert trace_from_mappings({"traceparent": "not-a-trace"}) is None
    assert trace_from_mappings({"Traceparent": TRACEPARENT}).traceparent == TRACEPARENT


def test_event_envelope_trace_round_trip():
    event = EventEnvelope(event_id="evt-1", event_type="order.created", source_system="crm", payload={"id": "1"})
    event.set_trace(TRACE)
    assert event.get_trace() == TRACE
    assert f"traceparent={TRACEPARENT}" in event.to_audit_line()
    event.set_trace(None)
    assert event.get_trace() is None
    assert "traceparent=" not in event.to_audit_line()


def test_webhook_trace_becomes_envelope():
    handler = WebhookHandler(secret="whsec", tolerance_seconds=None)
    body = json.dumps({"id": "evt-1", "type": "order.created"}).encode()
    signature = "sha256=" + __import__("hmac").new(b"whsec", body, "sha256").hexdigest()
    event = handler.parse(body, signature, headers={"traceparent": TRACEPARENT, "baggage": "userId=alice"})
    envelope = event.to_envelope("stripe")
    assert envelope.event_id == "evt-1"
    assert envelope.get_trace() == TraceContext(traceparent=TRACEPARENT, baggage="userId=alice")


def test_kafka_trace_headers_round_trip():
    envelope = KafkaEventEnvelope.create(
        event_type="AccountUpdated",
        source_system="salesforce",
        payload={"account_id": "001"},
        topic="crm.accounts.v1",
        partition_key="001",
    ).with_trace(TRACE)
    record = envelope.to_producer_record()
    headers = dict(record["headers"])
    assert headers["traceparent"] == TRACEPARENT.encode()
    restored = KafkaEventEnvelope.from_consumer_record(
        record["topic"],
        0,
        1,
        record["key"],
        record["value"],
        message_headers=record["headers"],
    )
    assert restored.traceparent == TRACEPARENT
    assert restored.tracestate == "vendor=value"
    assert restored.baggage == "userId=alice"


def test_sqs_trace_attributes_round_trip():
    envelope = SQSEventEnvelope.create(
        event_type="InvoicePaid",
        source_system="billing",
        payload={"invoice_id": "INV-1"},
        queue_url="https://sqs.example/queue",
    ).with_trace(TRACE)
    params = envelope.to_send_params()
    assert params["MessageAttributes"]["traceparent"]["StringValue"] == TRACEPARENT
    restored = SQSEventEnvelope.from_sqs_message(
        {"Body": params["MessageBody"], "MessageAttributes": params["MessageAttributes"], "Attributes": {}}
    )
    assert restored.baggage == "userId=alice"


def test_other_brokers_include_trace_when_set():
    rabbit = RabbitMQEnvelope.create(
        event_type="StockUpdated",
        source_system="warehouse",
        payload={"sku": "A"},
        exchange="events",
        routing_key="stock",
    ).with_trace(TRACE)
    assert rabbit.to_amqp_properties()["headers"]["traceparent"] == TRACEPARENT
    gcp = GCPPubSubEnvelope.create(
        event_type="OrderFulfilled",
        source_system="fulfillment",
        payload={"order_id": "1"},
        topic="projects/p/topics/orders",
    ).with_trace(TRACE)
    assert gcp.to_publish_attributes()["baggage"] == "userId=alice"
    azure = AzureServiceBusEnvelope.create(
        event_type="CaseUpdated",
        source_system="itsm",
        payload={"id": "1"},
        queue_or_topic="cases",
    ).with_trace(TRACE)
    assert azure.to_service_bus_message()["application_properties"]["tracestate"] == "vendor=value"
    plain = KafkaEventEnvelope.create(
        event_type="AccountUpdated",
        source_system="salesforce",
        payload={"account_id": "001"},
        topic="crm.accounts.v1",
        partition_key="001",
    )
    assert "traceparent" not in dict(plain.to_producer_record()["headers"])
