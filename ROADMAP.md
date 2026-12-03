# Public Roadmap

PyPI serves 0.46.0, released 2026-11-02. The notes below describe the tree after that release, including changes that are not in the published distribution yet. This is not a delivery schedule.

## Shipped

- Event envelopes for Kafka, RabbitMQ, SQS/SNS, Azure Service Bus, and Google Pub/Sub
- Transactional SQLite outbox, consumer inbox deduplication, and optional SQLite replay markers
- Saga orchestration, sync boundaries, circuit breaker, retry policy, and rate limiters
- Webhook signature checks for GitHub, Stripe, Salesforce, and ServiceNow
- Authenticated MCP SDK v1 resource server (`mcp>=1.30,<2`) and a separate SDK v2 adapter (`mcp>=2.3,<3`)
- Optional W3C trace context on envelopes, webhooks, broker headers, and MCP `_meta`

## Not in this library yet

- Redis Streams envelope
- HubSpot and Twilio webhook signature checks
- Bulkhead isolation and a callable deadline helper
- AI-framework adapters. Those stay in the sibling governance libraries; this package keeps the integration primitives they call

Before a release, compare this file, `ECOSYSTEM.md`, and `CHANGELOG.md` with `pyproject.toml` and the modules under `src/integration_automation_patterns/`.
