"""Reference patterns for reliable enterprise integration and workflow automation."""

__version__ = "0.46.0"

from .azure_servicebus_envelope import AzureServiceBusEnvelope
from .cdc_event import CDCEvent, CDCOperation, CDCSourceMetadata
from .circuit_breaker import CircuitBreaker, CircuitOpenError, CircuitState
from .event_envelope import DeliveryStatus, EventEnvelope, RetryPolicy, TraceContext
from .gcp_pubsub_envelope import GCPPubSubEnvelope
from .kafka_clients import aiokafka_send_kwargs, confluent_produce_kwargs
from .kafka_envelope import KafkaEventEnvelope
from .outbox import AsyncOutboxProcessor, OutboxProcessor, OutboxRecord
from .rabbitmq_envelope import RabbitMQEnvelope
from .rate_limiter import RateLimitExceeded, SlidingWindowRateLimiter, TokenBucketRateLimiter
from .saga import SagaOrchestrator, SagaResult, SagaStep
from .sqlite_outbox import SQLiteOutbox
from .sqs_envelope import SQSEventEnvelope
from .sync_boundary import RecordAuthority, SyncBoundary, SyncConflict
from .twilio_signature import TwilioRequestValidator
from .webhook_handler import WebhookEvent, WebhookHandler, WebhookReplayError, WebhookSignatureError

# Alias: OutboxPublisher is the primary outbox dispatch interface
OutboxPublisher = OutboxProcessor

__all__ = [
    # Version
    "__version__",
    "SQLiteOutbox",
    # Event handling
    "DeliveryStatus",
    "EventEnvelope",
    "RetryPolicy",
    "TraceContext",
    # Broker-specific envelopes
    "KafkaEventEnvelope",
    "aiokafka_send_kwargs",
    "confluent_produce_kwargs",
    "SQSEventEnvelope",
    "AzureServiceBusEnvelope",
    "GCPPubSubEnvelope",
    "RabbitMQEnvelope",
    # Change Data Capture
    "CDCEvent",
    "CDCOperation",
    "CDCSourceMetadata",
    # Circuit Breaker
    "CircuitBreaker",
    "CircuitOpenError",
    "CircuitState",
    # Saga pattern
    "SagaOrchestrator",
    "SagaStep",
    "SagaResult",
    # Sync boundary
    "RecordAuthority",
    "SyncBoundary",
    "SyncConflict",
    # Outbox pattern
    "AsyncOutboxProcessor",
    "OutboxProcessor",
    "OutboxPublisher",
    "OutboxRecord",
    # Rate limiting
    "TokenBucketRateLimiter",
    "SlidingWindowRateLimiter",
    "RateLimitExceeded",
    # Webhook handling
    "TwilioRequestValidator",
    "WebhookHandler",
    "WebhookEvent",
    "WebhookSignatureError",
    "WebhookReplayError",
]
from integration_automation_patterns.event_replay import (  # noqa: F401, E402
    EventReplayEngine,
    ReplayFilter,
    ReplayResult,
)
