"""Idempotency for MCP tool handlers under at-least-once delivery.

The 2026-07-28 specification drops response-stream resume. A broken stream
loses the in-flight request, and the client re-issues it with a new JSON-RPC
id. A multi-round-trip retry sends that same original request again with
``inputResponses``. Neither value may be the deduplication key.

The helper commits the tool payload through ``SQLiteOutbox`` in one SQLite
transaction. ``protocol_request_id`` and ``input_responses`` are accepted so
callers can show they were considered, then discarded. Publication markers
stay on ``SQLiteReplayStore``: writing one here would suppress the later
relay. ``publication_replay_key`` is the same hash ``EventReplayEngine``
uses, so the relay skips a second publish after the first one is marked.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .event_replay import canonical_replay_key
from .sqlite_outbox import SQLiteOutbox
from .trace_context import TraceContext


def commit_tool_invocation(
    store: SQLiteOutbox,
    *,
    subject: str,
    idempotency_key: str,
    payload: Mapping[str, Any],
    trace: TraceContext | None = None,
    protocol_request_id: str | None = None,
    input_responses: Mapping[str, Any] | None = None,
) -> bool:
    """Commit one tool call. Return True when this call inserted the row.

    A repeat with the same subject, idempotency key, and payload returns
    False. The same key with a different payload raises ``ValueError``.
    Trace metadata from the first commit is kept; a later trace does not
    count as a different payload.
    """
    del protocol_request_id, input_responses
    if not isinstance(subject, str) or not subject.strip():
        raise ValueError("subject is required")
    if not isinstance(idempotency_key, str) or not idempotency_key.strip():
        raise ValueError("idempotency key is required")
    storage_id = f"{subject}:{idempotency_key}"
    trace_record = trace.as_record() if trace is not None else None
    return store.enqueue(storage_id, dict(payload), trace=trace_record)


def publication_replay_key(storage_id: str, event_type: str, payload: Mapping[str, Any]) -> str:
    """Replay-store key for a committed tool payload.

    Pass this to ``SQLiteReplayStore.claim`` only after the outbox row has
    been published. Completing it inside the tool handler would hide the
    event from a later relay.
    """
    return canonical_replay_key(storage_id, event_type, dict(payload))
