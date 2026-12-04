"""Client kwargs for the Kafka envelope.

``KafkaEventEnvelope`` does not import a Kafka library. These helpers shape
one envelope into the keyword arguments each qualified client accepts:

- ``confluent_produce_kwargs`` for ``confluent_kafka.Producer.produce``
  (confluent-kafka 2.16.2)
- ``aiokafka_send_kwargs`` for ``aiokafka.AIOKafkaProducer.send``
  (aiokafka 0.15.0)

Both clients take a bytes key and ``(str, bytes)`` headers. kafka-python's
``KafkaProducer.send`` accepts the envelope's ``to_producer_record()``
directly, including a string key.
"""

from __future__ import annotations

from typing import Any

from .kafka_envelope import KafkaEventEnvelope


def _bytes_key(key: str | bytes) -> bytes:
    if isinstance(key, bytes):
        return key
    return key.encode("utf-8")


def confluent_produce_kwargs(envelope: KafkaEventEnvelope) -> dict[str, Any]:
    """Return ``topic``, ``value``, ``key``, and ``headers`` for ``Producer.produce``.

    ``key`` is UTF-8 bytes. ``headers`` is a list of ``(str, bytes)``.
    ``on_delivery`` is left to the caller. This does not connect to a broker.
    """
    record = envelope.to_producer_record()
    return {
        "topic": record["topic"],
        "value": record["value"],
        "key": _bytes_key(record["key"]),
        "headers": record["headers"],
    }


def aiokafka_send_kwargs(envelope: KafkaEventEnvelope) -> dict[str, Any]:
    """Return ``topic``, ``value``, ``key``, and ``headers`` for ``AIOKafkaProducer.send``.

    aiokafka 0.15.0 requires a bytes value and, unless a key serializer is
    configured, a bytes key. The header list uses the same ``(str, bytes)``
    pairs as confluent-kafka. This does not start a producer.
    """
    return confluent_produce_kwargs(envelope)
