import pytest

from integration_automation_patterns.event_replay import EventReplayEngine, SQLiteReplayStore
from integration_automation_patterns.mcp_idempotency import commit_tool_invocation, publication_replay_key
from integration_automation_patterns.sqlite_outbox import SQLiteOutbox
from integration_automation_patterns.trace_context import TraceContext

TRACE = TraceContext(
    traceparent="00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    tracestate="vendor=value",
    baggage="userId=alice",
)
PAYLOAD = {"request_id": "id1", "event_type": "created", "value": "synthetic"}


def test_retry_ignores_jsonrpc_id_and_input_responses(tmp_path):
    store = SQLiteOutbox(tmp_path / "events.sqlite")
    assert commit_tool_invocation(
        store,
        subject="alice",
        idempotency_key="id1",
        payload=PAYLOAD,
        trace=TRACE,
        protocol_request_id="rpc-1",
        input_responses={"question": "answer"},
    )
    assert not commit_tool_invocation(
        store,
        subject="alice",
        idempotency_key="id1",
        payload=PAYLOAD,
        trace=TraceContext(traceparent="00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00"),
        protocol_request_id="rpc-2",
        input_responses={"question": "other"},
    )
    pending = store.pending()
    assert pending == [("alice:id1", PAYLOAD)]
    assert "rpc-1" not in str(pending)
    assert store.trace_for("alice:id1") == TRACE
    with pytest.raises(ValueError, match="different payload"):
        commit_tool_invocation(
            store,
            subject="alice",
            idempotency_key="id1",
            payload={**PAYLOAD, "value": "changed"},
        )


def test_trace_rolls_back_with_the_outbox_row(tmp_path):
    store = SQLiteOutbox(tmp_path / "events.sqlite")

    def fail(_db):
        raise RuntimeError("crash before commit")

    with pytest.raises(RuntimeError):
        store.enqueue("event-1", PAYLOAD, fail, trace=TRACE.as_record())
    assert store.pending() == []
    assert store.trace_for("event-1") is None


def test_publication_key_matches_replay_engine(tmp_path):
    store = SQLiteOutbox(tmp_path / "events.sqlite")
    assert commit_tool_invocation(store, subject="alice", idempotency_key="id1", payload=PAYLOAD)
    key = publication_replay_key("alice:id1", "created", PAYLOAD)

    class Event:
        event_id = "alice:id1"
        event_type = "created"
        payload = PAYLOAD

    engine = EventReplayEngine(outbox=None, publisher=lambda _event: True)
    assert engine.idempotency_key(Event()) == key


@pytest.mark.asyncio
async def test_replay_store_marks_publication_after_tool_commit(tmp_path):
    store = SQLiteOutbox(tmp_path / "events.sqlite")
    assert commit_tool_invocation(store, subject="alice", idempotency_key="id1", payload=PAYLOAD)
    replay = SQLiteReplayStore(tmp_path / "replay.sqlite")
    key = publication_replay_key("alice:id1", "created", PAYLOAD)
    async with replay.claim(key) as (done, complete):
        assert done is False
        complete()
    async with replay.claim(key) as (done, _complete):
        assert done is True
    assert not commit_tool_invocation(store, subject="alice", idempotency_key="id1", payload=PAYLOAD)
