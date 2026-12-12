# integration-automation-patterns

[![CI](https://github.com/ashutoshrana/integration-automation-patterns/actions/workflows/ci.yml/badge.svg)](https://github.com/ashutoshrana/integration-automation-patterns/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/ashutoshrana/integration-automation-patterns/graph/badge.svg)](https://codecov.io/gh/ashutoshrana/integration-automation-patterns)
[![PyPI](https://img.shields.io/pypi/v/integration-automation-patterns.svg)](https://pypi.org/project/integration-automation-patterns/)
[![Python](https://img.shields.io/pypi/pyversions/integration-automation-patterns.svg)](https://pypi.org/project/integration-automation-patterns/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Downloads](https://img.shields.io/pypi/dm/integration-automation-patterns.svg)](https://pypi.org/project/integration-automation-patterns/)

Python building blocks and reference examples for integrations that must handle retries, duplicate events, partial failures and conflicting updates. The package includes event envelopes, synchronization boundaries, circuit breakers, sagas and a durable SQLite outbox, plus an optional authenticated MCP resource server.

For backend and platform engineers connecting business systems or building agent tools that enqueue work. You supply the application logic, credentials, broker connections and deployment.

## Start here

| Your task | Start with | Input → result |
|---|---|---|
| Prevent a replayed event from repeating a database change | [Runnable quick start](#quick-start) and [delivery guarantees](#durable-delivery-and-authenticated-mcp) | Event ID + payload + database callback → first processing returns `True`; an identical replay returns `False` |
| Decide which system owns a changed field | [CRM/ERP synchronization example](examples/04_crm_erp_sync_boundary.py) | Field authority rules + incoming updates → conflict information for application handling |
| Recover a workflow after a later step fails | [Saga compensation example](examples/03_saga_compensation.py) | Application steps + compensating callbacks → recorded workflow execution and compensation |
| Let an authenticated agent enqueue work | [MCP setup](#durable-delivery-and-authenticated-mcp) | Verified identity + strict request → durable event or rejection |
| See retrieval, review, execution and handoff together | [Combined demo guide](docs/GOVERNED_SERVICE_DEMO.md) and [executable](examples/governed_service_demo.py) | Synthetic requests → persisted approvals, local business effects, scrubbed handoff and local traces |

To try the policy recheck without installing anything, open the [interactive browser demo](https://ashuenterprise-policy-recheck-demo.static.hf.space/) or view its [source](examples/policy-recheck-space/).

The [portfolio guide](https://github.com/ashutoshrana/ashutoshrana/blob/main/PROJECT_GUIDE.md) explains how this package relates to the other libraries.

---

## The problem this solves

Use these patterns when delivery can repeat, workers can restart, or a workflow crosses independent systems. They make retry, ownership and recovery decisions explicit; they do not install a broker, synchronize a CRM automatically or make separate services share one transaction.

For example, an order-ready event may arrive twice after a worker crashes. `SQLiteOutbox.consume` can record the event ID and write the local order effect in the same database transaction, so replay leaves one effect. If the effect is a payment or CRM API call, the remote service needs its own idempotency contract; the local transaction cannot roll that call back.

---

## Architecture overview

```
Inbound Event
     │
     ▼
EventEnvelope (event_id, idempotency_key, source, schema_version)
     │
     ├─ Duplicate Check ──────────► skip if already processed
     │
     ├─ Authority Check ──────────► SyncBoundary.detect_conflict()
     │                               which system owns this field?
     │
     ├─ Retry / Circuit Breaker ──► exponential backoff + OPEN/HALF_OPEN recovery
     │
     └─ Transactional Outbox ─────► write event + domain change in one DB tx
                                     relay delivers to broker independently
```

---

## Installation

Installer examples keep the security-qualified package floor. If that release is not yet available on PyPI, use the reviewed checkout or wheel; do not drop the floor to make pip select an older distribution.

Requires Python 3.11 or newer. Python 3.10 reached end of life on 1 October 2026.

```bash
pip install 'integration-automation-patterns>=0.47.0'
```

Optional extras:

```bash
pip install 'integration-automation-patterns[kafka]>=0.47.0'
pip install 'integration-automation-patterns[fastapi]>=0.47.0'
pip install 'integration-automation-patterns[pydantic]>=0.47.0'
```

### Optional dependency support

The 2026-11-02 qualification resolves/audits minimum and current graphs on Python 3.11, plus current graphs on Python 3.14. Native API checks have their own cells; the 3.14 core lane does not establish all SDKs' native behavior there. Lock and rescan the deployment graph; this snapshot does not cover every historical or future resolver choice.

| Extra | Qualified dependency floor | Dependency Python floor |
|---|---|---|
| `kafka` | kafka-python 2.3.2 and 3.0.13, `<4`. The envelope does not import the client | project core 3.11 |
| `confluent-kafka` | confluent-kafka 2.16.2 `<3`. `confluent_produce_kwargs` matches `Producer.produce` | `>=3.9`; project requires 3.11 |
| `aiokafka` | aiokafka 0.15.0 `<1`. `aiokafka_send_kwargs` matches `AIOKafkaProducer.send`; the package requires 3.11 | 3.11 |
| `fastapi` | FastAPI 0.133.0, Starlette 1.3.1, HTTPX 0.27.1. Current FastAPI 0.165.1 and Starlette 1.10.0 require 3.11 | 3.11 |
| `pydantic` | Pydantic 2.12.0 | project core 3.11 |
| `mcp` | MCP 1.30.0 `<2`, PyJWT 2.15.0 `<3` | 3.10 (SDK); project requires 3.11 |
| `mcp-v2` | MCP 2.3.0 `<3`, PyJWT 2.15.0 `<3`. Not part of `dev` or `all` | 3.10 (SDK); project requires 3.11 |
| `test` / `dev` | pytest 9.0.3, pytest-asyncio 1.3.0; other listed tools. `dev` installs the v1 MCP extra | project core 3.11 |
| `all` | retained runtime extras above, including `mcp` and excluding `mcp-v2` | project core 3.11 |

Earlier FastAPI floors constrain Starlette below its patched branch; earlier JWT and Kafka floors also admit known advisories. The new floors retain compatible APIs and are qualified with real local HTTP/auth and envelope contracts. The `mcp` extra is the SDK v1 integration. The `mcp-v2` extra is the separately tested 2026-07-28 adapter. Do not install both extras in one environment.

---

## Quick start

This example uses a temporary SQLite database and makes no network calls. Its input is one event delivered twice; its output is one stored business effect.

```python
from tempfile import TemporaryDirectory
from pathlib import Path
from integration_automation_patterns import SQLiteOutbox

with TemporaryDirectory() as directory:
    store = SQLiteOutbox(Path(directory) / "events.sqlite")
    with store.connect() as db:
        db.execute("CREATE TABLE effects (order_id TEXT)")

    def record_order(db, payload):
        db.execute("INSERT INTO effects VALUES (?)", (payload["order_id"],))

    payload = {"order_id": "order-1"}
    print(store.consume("event-1", payload, record_order))  # True
    print(store.consume("event-1", payload, record_order))  # False
    with store.connect() as db:
        print(db.execute("SELECT COUNT(*) FROM effects").fetchone()[0])  # 1
```

Reusing an event ID with a different payload raises `ValueError`. Keep the database file outside a temporary directory to retain deduplication state across application restarts. The callback must use the supplied connection; external API calls are outside this guarantee. See the [outbox example](examples/02_transactional_outbox.py) for the publish/acknowledge boundary and the [combined demo](docs/GOVERNED_SERVICE_DEMO.md) for an actual subprocess crash and replay.

Run the [failure-contract harness](docs/FAILURE_CONTRACT.md) to reproduce process
crashes, lost HTTP acknowledgments, replay with and without downstream idempotency,
confirmed lock contention, a direct-SQL baseline and backlog allocation. It uses
local synthetic services and reports source hashes and measured counts; timings
are local observations, not a production capacity guarantee.


---

## Example catalog — 43 patterns

| # | File | Pattern | Problem Solved |
|---|------|---------|---------------|
| 01 | `01_event_envelope_retry.py` | Idempotent Event | Duplicate processing under at-least-once delivery |
| 02 | `02_transactional_outbox.py` | Transactional Outbox | Reliable event publish in same DB transaction |
| 03 | `03_saga_compensation.py` | Saga | Multi-step distributed transaction with rollback |
| 04 | `04_crm_erp_sync_boundary.py` | Authority Model | Field-level conflict detection across systems |
| 05 | `05_idempotent_crm_update.py` | Idempotent CRM | Deduplication on CRM write operations |
| 06 | `06_end_to_end_integration.py` | End-to-End | Full CRM → ERP integration with all patterns combined |
| 07 | `07_cqrs_event_sourcing.py` | CQRS Basics | Command/query separation with projection |
| 08 | `08_approval_workflow.py` | Approval Workflow | Multi-stage approval with escalation |
| 09 | `09_backpressure_retry.py` | Backpressure | Rate-limited retry with bounded queue |
| 10 | `10_schema_evolution.py` | Schema Evolution | Forward/backward-compatible event schema versioning |
| 11 | `11_process_manager.py` | Process Manager | Long-running process coordination across services |
| 12 | `12_event_streaming_windows.py` | Streaming Windows | Tumbling/sliding window aggregation over event streams |
| 13 | `13_distributed_cache_patterns.py` | Cache Aside | Read-through, write-through, cache invalidation |
| 14 | `14_api_gateway_patterns.py` | API Gateway (v1) | Request routing, header injection, version dispatch |
| 15 | `15_saga_orchestration_patterns.py` | Saga Orchestration | Orchestrator-driven saga with explicit compensation |
| 16 | `16_event_sourcing_cqrs.py` | Event Sourcing (v1) | Append-only event log with basic projection |
| 17 | `17_resilience_patterns.py` | Resilience | Circuit breaker, bulkhead, timeout, retry hierarchy |
| 18 | `18_message_routing_patterns.py` | Message Routing | Content-based router + splitter + aggregator + filter |
| 19 | `19_workflow_orchestration_patterns.py` | Workflow Orchestration | 7-state machine (PENDING→COMPLETED/COMPENSATED) + saga compensation |
| 20 | `20_data_pipeline_patterns.py` | Data Pipeline / ETL | CheckpointStore (fault-tolerant resumability) + DataQualityValidator (5 rule types) + ETLPipeline |
| 21 | `21_api_gateway_patterns.py` | API Gateway (v2) | RateLimiter (token-bucket) + RequestTransformer + ResponseTransformer + APIVersionRouter + APIComposer (sequential + parallel) |
| 22 | `22_event_sourcing_cqrs_patterns.py` | Event Sourcing + CQRS (v2) | AggregateRoot + EventStore (optimistic concurrency) + SnapshotStore + Projection + EventSourcedRepository |
| 23 | `23_service_mesh_resilience.py` | Service Mesh Resilience | Bulkhead (concurrent slot control, BulkheadRejected) + TimeoutHierarchy (operation/service/request tiers) + HealthCheckAggregator (HEALTHY/DEGRADED/UNHEALTHY) + RetryWithJitter (exponential backoff + full jitter) |
| 24 | `24_distributed_tracing_patterns.py` | Distributed Tracing | W3C TraceContext (traceparent header) + Span (OTLP-compatible) + Tracer + AlwaysSample/NeverSample/RatioSampler + InMemorySpanExporter + TracerProvider + W3C Baggage. `to_event_envelope()` writes the same header onto `EventEnvelope` |
| 25 | `25_schema_registry_patterns.py` | Schema Registry | InMemorySchemaRegistry (all 7 CompatibilityLevels) + AvroSchemaEvolution (backward/forward/full) + ConfluentFramingCodec (wire format) + JsonSchemaSerializer + SchemaEvolutionMigrator |
| 26 | `26_graphql_patterns.py` | GraphQL API | GraphQLSchema (SDL builder) + ResolverRegistry (decorator dispatch) + DataLoader (N+1 prevention, batch + prime) + CursorPagination (Relay spec) + FieldAuthorizationPolicy + SubscriptionManager |
| 27 | `27_event_driven_workflow_patterns.py` | Event-Driven Workflows | EventBus (pub/sub + wildcard) + EventSourcingWorkflow (append-only log + state replay) + ChoreographySaga (event-driven saga, no orchestrator) + DeadLetterQueue (retry + DLQ + recovery) + EventFilter (predicate chain + transformer chain) |
| 28 | `28_grpc_streaming_patterns.py` | gRPC Streaming | UnaryUnary (interceptor chain) + ServerStreaming (generator + limit) + ClientStreaming (list + generator drain) + BidirectionalStreaming (None-skip + queue) + StreamingInterceptor (named request/response transforms) |
| 29 | `29_async_concurrent_patterns.py` | Async/Concurrent | AsyncTaskPool (semaphore-bounded + ordered results) + AsyncRetry (exponential backoff + jitter + RetryExhausted) + AsyncPipeline (staged gather + None-drop) + ThreadSafeCache (RLock + TTL) + WorkerPool (ThreadPoolExecutor wrapper) |
| 30 | `30_message_broker_patterns.py` | Message Broker | MessageQueue (priority + FIFO, thread-safe) + TopicExchange (AMQP-style * and # routing) + FanoutExchange (broadcast to all subscribers) + MessageBatch (auto-flush at size) + DeduplicationFilter (time-window idempotency) |
| 31 | `31_service_discovery_patterns.py` | Service Discovery | ServiceRegistry (register/deregister/heartbeat/evict_stale, thread-safe) + LoadBalancer (round_robin/random/weighted strategies) + HealthChecker (configurable failure_rate simulation) + ServiceMesh (route/rebalance/register_and_check orchestration) |
| 32 | `32_observability_patterns.py` | Observability | MetricRegistry (thread-safe counters/gauges, snapshot, reset) + Histogram (configurable bucket boundaries, cumulative counts, percentile via linear interpolation) + SpanTracer (uuid-based trace/span recording, duration_ms, get_trace, completed_spans) + HealthCheck (check registry, run_all, is_healthy, summary) + AlertRule/AlertManager (threshold-based alerting, 5 condition types, fired_count accumulation) |
| 33 | `33_data_pipeline_patterns.py` | Data Pipelines | BatchProcessor (fixed-size batching + retry with per-batch retry loop + thread-safe stats) + StreamProcessor (tumbling/sliding windows, process_stream, aggregate) + ETLPipeline (fluent builder: extract/transform/load, run/run_dry/reset, timing) + DataLineage (directed graph, BFS lineage_path, upstream/downstream, to_dict) + DataQualityChecker (named rule registry, check_batch with violation counts, valid_only) |
| 34 | `34_distributed_transaction_patterns.py` | Distributed Transactions | TwoPhaseCommit (2PC coordinator: prepare/commit/rollback with participant vote) + CompensatingTransaction (Saga-style: LIFO compensation on failure, method-chaining add_step) + DistributedLock (token-based TTL lock, reentrant support, TTL extension, blocking acquire with timeout) + TransactionCoordinator (multi-resource coordinator: LIFO rollback, UUID-keyed enlisted resources) |
| 35 | `35_event_sourcing_advanced.py` | Event Sourcing Advanced | EventProjector (handler dispatch + state accumulation, reset) + EventUpcaster (version-ordered schema migrations, current_version) + EventReplay (since/by_aggregate/by_type/between filtering) + CausationChain (causation_id + correlation_id tracking, chain walk with cycle guard, correlation_group) + TemporalQuery (state_at point-in-time replay, events_in_window, latest_before) |
| 36 | `36_workflow_state_machine.py` | Workflow State Machine | StateMachine (FSM: add_state on_enter/on_exit + add_transition guard+action + trigger + can_trigger) + HierarchicalStateMachine (composite states: add_child_state + set_initial_child + enter_state auto-descend + is_in_state ancestor walk) + WorkflowEngine (multi-step orchestrator: per-step max_retries + exponential backoff + timeout_ms via ThreadPoolExecutor + WorkflowResult) + ConditionalRouter (first-match routing: register_route + register_default + route, ValueError on no match) + ParallelWorkflow (ThreadPoolExecutor: run with timeout + run_until_first_success cancels remaining) |
| 37 | `37_rate_limiting_patterns.py` | Rate Limiting / Throttling | SlidingWindowRateLimiter (deque-based per-client: allow/remaining/reset_at, thread-safe) + TokenBucketLimiter (burst capacity: lazy refill via monotonic(), consume(tokens)/available_tokens) + AdaptiveThrottler (AIMD: record_success/record_failure×0.5, allow() via internal token bucket) + QuotaManager (3-tier per-second/per-minute/per-day: atomic all-or-nothing consume, status, reset) + CircuitBreakerRateLimiter (sliding window + CLOSED/OPEN/HALF_OPEN: call(fn) raises RateLimitExceeded or CircuitOpen) |
| 38 | `38_reactive_streams_patterns.py` | Reactive Streams / Backpressure | BatchProcessor (configurable batch_size + flush_timeout_ms: thread-safe accumulate/flush, stats) + StreamProcessor (generator pipeline: transform/filter/window stage chaining, drain) + ETLPipeline (extract→transform→load with per-record error handling and ETLResult stats) + DataLineage (node/edge DAG: add_node/add_edge, get_upstream/get_downstream DFS, impact_analysis) + DataQualityChecker (completeness/uniqueness/range/pattern/custom rules, quality_score 0–1, DataQualityError) |
| 39 | `39_distributed_tracing_patterns.py` | Distributed Tracing / Observability | TraceContext (W3C traceparent: uuid4 trace_id/span_id, to_traceparent/from_traceparent, child_context(), sampling_flag, `to_event_envelope()`) + Span (start/finish timing, add_event, set_status OK/ERROR/UNSET, to_dict() serialization, live duration_ms) + Tracer (active+completed span lists, threading.Lock, get_trace sorted by start_time, export) + SamplingStrategy (deterministic hash-based: always_on/always_off/ratio, should_sample) + TraceExporter (get_by_service/get_errors/get_slow_spans filters, clear) |
| 40 | `40_saga_choreography_patterns.py` | Saga Choreography / Distributed Transactions | SagaEvent (frozen dataclass: event_id/saga_id/event_type/payload/timestamp/sequence, create() classmethod UUID factory) + SagaParticipant (execute/compensate with event recording, executed_count/compensated_count) + SagaChoreographer (event bus: register_handler, start/complete/fail_saga, publish_event collects responses, get_saga_status/events) + CompensationEngine (reverse-order rollback: record_execution, compensate_all() reverses execution list, compensation_count) + SagaMonitor (configurable timeout_seconds, record_start/end, is_timed_out, get_stats 5-bucket, get_timed_out_sagas) |
| 41 | `41_api_versioning_patterns.py` | API Versioning / Contract Testing | SemanticVersion (frozen dataclass: parse "1.2.3", is_compatible_with same major + minor>=, is_breaking_change_from major>, rich comparisons) + APIContract (validate_request missing required fields, validate_response expected fields, is_backward_compatible_with older contract) + VersionRouter (exact-match first then highest-compatible-minor fallback, ValueError when no match, available_versions/latest_version) + ChangelogEntry (BREAKING/FEATURE/FIX, is_breaking()) + APIVersionManager (register_version, deprecate, get_supported_versions non-deprecated, get_changelog/get_breaking_changes with optional since_version filter) |

**Agentic & Runtime Security (2025–2026 Standards)**

| 42 | `42_mcp_security_patterns.py` | MCP / Tool Security | MCPToolDefinition (mutable illustrative manifest with canonical SHA-256 checksum), MCPSecurityValidator (source allowlist + metadata + permission + checksum integrity), MCPToolRegistry (origin-allowlisted registration + duplicate detection), MCPInvocationGuard (pre-invocation policy enforcement + full audit trail), MCPRateLimiter (per-tool sliding-window rate limit) — illustrative local checks; not an authenticated MCP transport or a guarantee against prompt injection |
| 43 | `43_agentic_security_auditor.py` | Enterprise Agentic Security Audit | Holistic agentic AI security gap-analysis framework — AgenticSystemConfig (25-field configuration across 7 domains), AgenticSecurityAuditor (28 controls: Tool Permission, MCP Security, Identity & Auth, Memory & Context, Multi-Agent, Observability, HITL; conditional SKIP for undeployed domains), AgentAuditReport (scored 0–100, Sandbox/Controlled/Trusted/Autonomous maturity), framework refs: OWASP ASI 2026, OWASP LLM 2025, NIST AI 600-1, MITRE ATLAS v5.1, CSA ATF, CVE-2025-6514, SOC 2, ISO 42001 |

---

## Pattern reference

### Core integration patterns

| Pattern | Class | Description |
|---------|-------|-------------|
| Idempotent Event | `EventEnvelope` | UUID event_id deduplication under at-least-once delivery |
| Authority Model | `SyncBoundary` | Field-level conflict detection — which system of record owns this field? |
| Circuit Breaker | `CircuitBreaker` | CLOSED → OPEN → HALF_OPEN state machine with configurable thresholds |
| Bulkhead | `Bulkhead` | Max concurrent + queue control; `BulkheadRejected` when both full |
| Timeout Hierarchy | `TimeoutHierarchy` | Three-tier: operation → service → request; `TimeoutExceeded(tier, budget_ms)` |
| Health Check Aggregator | `HealthCheckAggregator` | HEALTHY/DEGRADED/UNHEALTHY; `is_ready()` returns False only when UNHEALTHY |
| Retry with Jitter | `RetryWithJitter` | Exponential backoff + full jitter; `RetryExhausted(attempts, last_error)` |
| Saga | `SagaOrchestrator` | Multi-step distributed transaction with reverse-order compensation |
| Transactional Outbox | `OutboxPublisher` | Reliable publish in same DB transaction as domain change |
| CDC Event | `CDCEvent` | Typed INSERT/UPDATE/DELETE with Debezium-compatible parsing |
| Webhook Validation | `WebhookHandler`, `TwilioRequestValidator` | HMAC-SHA256 signature verification, plus Twilio `X-Twilio-Signature` (HMAC-SHA1 or HMAC-SHA256) |

### Workflow and orchestration patterns

| Pattern | Class | Description |
|---------|-------|-------------|
| Workflow State Machine | `WorkflowStateMachine` | 7-state lifecycle: PENDING → RUNNING → COMPLETED / FAILED / COMPENSATING / COMPENSATED / CANCELLED |
| Compensation Engine | `CompensationEngine` | Reverse-order saga rollback with per-step compensating activities |
| Process Manager | `ProcessManager` | Long-running correlation across multiple services and events |
| Approval Workflow | `ApprovalWorkflow` | Multi-stage approval with timeout and escalation |

### Data and messaging patterns

| Pattern | Class | Description |
|---------|-------|-------------|
| Data Quality Validator | `DataQualityValidator` | COMPLETENESS / UNIQUENESS / RANGE / REGEX / CUSTOM rules with `QualityGateError` |
| Checkpoint Store | `CheckpointStore` | Stage + record-level resumability for fault-tolerant ETL |
| Content-Based Router | `ContentBasedRouter` | Route messages to handlers by payload predicate |
| Message Aggregator | `MessageAggregator` | Collect N messages into a batch with timeout |
| Streaming Windows | `TumblingWindow`, `SlidingWindow` | Event stream aggregation |

### API gateway patterns

| Pattern | Class | Description |
|---------|-------|-------------|
| Rate Limiter | `RateLimiter` | Token-bucket per client, thread-safe, raises `RateLimitExceeded(retry_after_seconds)` |
| Request Transformer | `RequestTransformer` | Header injection, body field rename, URL prefix rewrite |
| Response Transformer | `ResponseTransformer` | Status code remapping, response field masking (`"***"`) |
| Version Router | `APIVersionRouter` | Handler registry by version string; raises `UnsupportedVersion` |
| API Composer | `APIComposer` | Fan-out to multiple backends; sequential and parallel merge |

### Event sourcing and CQRS patterns

| Pattern | Class | Description |
|---------|-------|-------------|
| Aggregate Root | `AggregateRoot` | `on_<EventType>` handler dispatch, uncommitted event collection |
| Event Store | `EventStore` | Append-only with optimistic concurrency; `ConcurrencyConflict` on version mismatch |
| Snapshot Store | `SnapshotStore` | Aggregate state checkpoint to reduce event replay time |
| Projection | `AccountBalanceProjection` | Read model built from event stream; `rebuild()` and `reset()` |
| Repository | `EventSourcedRepository` | EventStore + SnapshotStore with auto-snapshot at configurable threshold |

---

## Repository structure

```
src/integration_automation_patterns/
├── event_envelope.py         # Reliable event transport + retry + delivery status
├── sync_boundary.py          # Bi-directional SOR sync with field authority
├── circuit_breaker.py        # CLOSED/OPEN/HALF_OPEN circuit breaker
├── saga.py                   # Distributed saga orchestrator + compensation
├── outbox.py                 # Transactional outbox for at-least-once delivery
├── kafka_envelope.py         # Kafka envelope: partition key, DLQ, schema version
├── webhook_handler.py        # HMAC-SHA256 webhook verification + idempotency
└── cdc_event.py              # CDC event types (Debezium-compatible)
examples/                     # 30 runnable pattern examples (see catalog above)
tests/                        # 977 passing tests
docs/
├── architecture.md
├── implementation-note-01.md # Event-driven integration reliability
├── implementation-note-02.md # Idempotency in enterprise event processing
└── adr/
    └── 001-idempotency-key-design.md
```

---

## Published notes

- [Implementation Note 01](./docs/implementation-note-01.md) — Event-driven integration reliability: why idempotency must be structural
- [Implementation Note 02](./docs/implementation-note-02.md) — Idempotency in enterprise event processing
- [ADR 001](./docs/adr/001-idempotency-key-design.md) — Idempotency key design: event_id as the deduplication unit

---

## Near-term roadmap

- GraphQL subscriptions with WebSocket transport
- Kafka + FastAPI integration examples with async support
- gRPC bidirectional streaming patterns

---

## Contributing

Read [CONTRIBUTING.md](./CONTRIBUTING.md). Run `pytest tests/ -v` before opening a pull request.

---

## Citation

```bibtex
@software{rana2026iap,
  author  = {Rana, Ashutosh},
  title   = {integration-automation-patterns: Enterprise integration reliability patterns},
  year    = {2026},
  version = {0.43.0},
  url     = {https://github.com/ashutoshrana/integration-automation-patterns},
  license = {MIT}
}
```

---

## Related governance libraries

Six independent libraries by the same author; adopt any one on its own.

| Library | Focus | Use it when |
|---------|-------|-------------|
| [ferpa-haystack](https://github.com/ashutoshrana/haystack-ferpa-filter) (repo `haystack-ferpa-filter`) | Haystack-native FERPA filter | Haystack pipelines that need identity, institution and category checks on retrieved `Document`s |
| [enterprise-rag-patterns](https://github.com/ashutoshrana/enterprise-rag-patterns) | What to retrieve | Framework-independent retrieval policies and adapters for regulated RAG |
| [regulated-ai-governance](https://github.com/ashutoshrana/regulated-ai-governance) | What agents may do | Action policies, audit records and SDK adapters for AI agents |
| [confidence-escalation](https://github.com/ashutoshrana/confidence-escalation) | When an agent should stop | Confidence-gated escalation and pre-action gates for LLM agents |
| **integration-automation-patterns** (this repo) | How data flows | Idempotent events, outbox, sagas and an authenticated MCP resource server |
| [voice-ai-governance](https://github.com/ashutoshrana/voice-ai-governance) | Voice and SMS | Warm-transfer state, PII scrubbing and consent checks for voice/SMS AI |

Not sure which one you need? The [portfolio guide](https://github.com/ashutoshrana/ashutoshrana/blob/main/PROJECT_GUIDE.md) compares them.

---

## License

MIT — see [LICENSE](LICENSE).


## Durable delivery and authenticated MCP

`SQLiteOutbox` is a file-backed reference for **at-least-once delivery**. Write the
business change and event through `enqueue(..., business_write=callback)` in one
transaction. Relay `pending()` records, publish, then `mark_published(id)`. A crash
between those last two operations can cause duplicate delivery. The consumer's
`consume(id, payload, effect)` commits the inbox ID and the callback's database
writes together; the callback must use the supplied connection. External API calls
are not part of that transaction and still require downstream idempotency keys.
SQLite serializes writers; this reference is intended for modest throughput.

```python
from integration_automation_patterns import SQLiteOutbox

store = SQLiteOutbox("events.sqlite")
store.enqueue("event-1", {"status": "ready"})
for event_id, payload in store.pending():
    broker_publish(event_id, payload)  # application-owned broker implementation
    store.mark_published(event_id)
# Consumer: effect(db, payload) must write using db, not an external API.
store.consume(event_id, payload, effect)
```

Install `pip install 'integration-automation-patterns[mcp]>=0.47.0'` for the MCP SDK
v1 resource server (`mcp>=1.30,<2`). Install
`pip install 'integration-automation-patterns[mcp-v2]'` for the SDK v2 adapter
(`MCPServer`, `mcp>=2.3,<3`). The two extras cannot be installed together:
SDK v2 removes `mcp.server.fastmcp`. Validated locally with MCP 1.30.0 and MCP
2.3.0. Core users need no MCP dependencies.

```python
from integration_automation_patterns.mcp_server import JWTVerifier, create_mcp_server

verifier = JWTVerifier(
    public_key=trusted_public_key_pem,  # operator-configured issuer public key
    issuer="https://identity.example",
    audience="https://events.example/mcp",
    grants={"authorized-user": frozenset({"events:write"})},
)
server = create_mcp_server(
    store, verifier, audit_sink=write_redacted_audit,
    approved_permissions=frozenset({"events:write"}),
)
app = server.streamable_http_app()  # serve with app lifespan and HTTPS termination
```

Import `JWTVerifier` and `create_mcp_server` from
`integration_automation_patterns.mcp_server_v2` when using the `mcp-v2` extra.
The constructor arguments match the v1 example. `streamable_http_app()` is
already bound to stateless JSON responses and the resource path. Retries are
deduplicated on the authenticated subject and the tool's `request_id`, not on
the JSON-RPC id. A lost response stream is re-issued by the client with a new
id; sending the same `request_id` and payload returns `created: false`.
`inputResponses` on a multi-round-trip retry is not part of the stored payload.

The v2 server does not advertise roots, sampling, or logging. Protocol
2026-07-28 deprecates all three. Pass files as tool arguments, call the model
provider directly, and log to stderr or OpenTelemetry. `DEPRECATED_MCP_FEATURES`
records those replacements.

The v1 extra stays on MCP SDK v1 (`>=1.30,<2`). Automated major-version updates
stay ignored so Dependabot cannot widen that extra into v2. v1 updates remain
enabled. The v2 adapter is the tested migration; it is a separate extra.

The audience URL also configures the HTTP endpoint path (including nested paths).
Its HTTPS origin configures browser-origin validation; credentials, query strings
and fragments are rejected in resource URLs.

The server uses SDK authentication middleware and RS256 signature, issuer,
audience and expiry verification. Effective scopes intersect token scopes with
operator-configured user grants. The tool accepts only
`{"request": {"request_id": "id-1", "event_type": "created", "value": "text"}}`.
It rejects extra fields and non-string/nested values. IDs are scoped per verified
subject; replay returns `created: false`, while reusing an ID with different data
fails. Manifest permissions must equal operator approval at startup. The audit
callback records only the tool and decision; no token, subject or argument values.
The supplied callback must be durable if your deployment requires durable audits;
its acknowledgment failure before enqueue blocks execution. Async sinks and
awaitable sink results are rejected. If the post-enqueue acknowledgment fails,
`MCPAuditDeliveryError(event_committed=True)` reports that the event is already
durable (the SDK includes this marker in the tool error). Retry only with the same
request ID and payload to preserve deduplication; `event_committed=False` means
this call did not enqueue. Pre-authentication rejections are returned by the
SDK's HTTP layer. Configure issuer key rotation/revocation and HTTPS at deployment.

`examples/42_mcp_security_patterns.py` remains an educational manifest-checking
example, separate from this authenticated server. Its digest is not a signature;
trusted expected digests must be supplied independently.


### Durable event replay

Since 0.45.0, `EventReplayEngine` accepts `SQLiteReplayStore` as its optional `idempotency_store`:

```python
from integration_automation_patterns.event_replay import EventReplayEngine, SQLiteReplayStore

engine = EventReplayEngine(outbox, publisher, idempotency_store=SQLiteReplayStore("replay.sqlite"))
result = await engine.replay()
```

Independent runners must share this same durable database. It serializes publication
with a SQLite write transaction, waiting at most 30 seconds for a claim. Use a dedicated
replay database, separate from the outbox and publisher databases, and set bounded I/O
timeouts on publishers. The default in-memory set remains scoped to its engine and
resets on restart. Existing external sets also recognize the exact legacy repr-based
marker for the input event and add its canonical key. Legacy nested-dictionary ordering
remains significant during migration: preserve the original ordering or migrate markers
from original events before replaying reordered historical payloads. Keys hash canonical JSON event ID, event type and payload; events
require a nonempty ID and JSON-serializable payload. Changing a payload changes its key.

Publication success is recorded before outbox acknowledgment, so an acknowledgment
failure can be retried after restart without republishing. A process crash after an
external publish but before the durable marker commits can still cause redelivery.
Delivery remains at least once; consumers must deduplicate business effects in their
own transaction. SQLite coordinates runners using the same supported local database
file; this does not establish distributed filesystem or broker exactly-once semantics.
Transaction behavior follows the [SQLite transaction reference](https://sqlite.org/lang_transaction.html).

Individual publisher cancellation propagates from `EventReplayEngine.replay()`; it is not returned as a clean zero-failure summary. A cancelled durable claim can be retried. Cancellation cannot undo an external effect already started; downstream idempotency and bounded publication I/O remain required.
