"""MCP SDK v2 adapter. Skipped unless ``mcp.server.mcpserver`` is installed."""

import json
import time

import httpx
import jwt
import pytest

pytest.importorskip("mcp.server.mcpserver")
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp.server.auth.provider import AccessToken
from mcp.server.mcpserver.exceptions import ToolError

from integration_automation_patterns.mcp_server_v2 import (
    DEPRECATED_MCP_FEATURES,
    JWTVerifier,
    advertised_deprecated_features,
    create_mcp_server,
)
from integration_automation_patterns.sqlite_outbox import SQLiteOutbox
from integration_automation_patterns.trace_context import TraceContext

PROTOCOL = "2026-07-28"
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


def _meta(**extra):
    meta = {
        "io.modelcontextprotocol/protocolVersion": PROTOCOL,
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    meta.update(extra)
    return meta


@pytest.mark.asyncio
@pytest.mark.parametrize("resource_path", ["/mcp", "/api/events/mcp"])
async def test_sdk_v2_http_auth_schema_replay_and_trace(tmp_path, resource_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public = (
        key.public_key()
        .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
        .decode()
    )
    issuer, audience = "https://issuer.example", "https://events.example" + resource_path
    verifier = JWTVerifier(public, issuer, audience, {"alice": frozenset({"events:write"}), "bob": frozenset()})
    store, audits = SQLiteOutbox(tmp_path / "mcp.db"), []
    server = create_mcp_server(store, verifier, audits.append, approved_permissions=frozenset({"events:write"}))
    app = server.streamable_http_app()

    def token(**overrides):
        claims = {
            "sub": "alice",
            "iss": issuer,
            "aud": audience,
            "iat": int(time.time()),
            "exp": int(time.time()) + 60,
            "scope": "events:write",
        }
        claims.update(overrides)
        return jwt.encode(claims, key, algorithm="RS256")

    async with server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://events.example"
        ) as client:

            async def invoke(
                arguments,
                bearer=None,
                origin="https://events.example",
                *,
                method="tools/call",
                meta=None,
            ):
                headers = {
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": PROTOCOL,
                    "Mcp-Method": method,
                    "Mcp-Name": "enqueue_event",
                    "Origin": origin,
                }
                if bearer:
                    headers["Authorization"] = "Bearer " + bearer
                return await client.post(
                    resource_path,
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": "rpc-new-every-call",
                        "method": method,
                        "params": {
                            "name": "enqueue_event",
                            "arguments": arguments,
                            "_meta": _meta() if meta is None else meta,
                        },
                    },
                )

            args = {"request": {"request_id": "id1", "event_type": "created", "value": "sensitive-value"}}
            assert (await invoke(args)).status_code == 401
            assert (await invoke(args, token(aud="https://wrong.example"))).status_code == 401
            assert (await invoke(args, token(sub="bob"))).status_code == 403
            assert (await invoke(args, token(iss="https://untrusted.example"))).status_code == 401
            assert (await invoke(args, token(scope=""))).status_code == 403
            assert (await invoke(args, token(sub="unknown"))).status_code == 401
            assert (await invoke(args, token(exp=int(time.time()) - 10))).status_code == 401
            valid = token()
            assert (await invoke(args, valid, origin="https://untrusted.example")).status_code == 403
            missing_method = await client.post(
                resource_path,
                headers={
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": PROTOCOL,
                    "Authorization": "Bearer " + valid,
                    "Origin": "https://events.example",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": "rpc-header",
                    "method": "tools/call",
                    "params": {"name": "enqueue_event", "arguments": args, "_meta": _meta()},
                },
            )
            assert missing_method.status_code != 200
            result = await invoke(args, valid, meta=_meta(traceparent=TRACEPARENT, baggage="userId=alice"))
            assert result.status_code == 200, result.text
            body = result.json()["result"]
            assert not body.get("isError"), result.text
            assert body["structuredContent"] == {"created": True}
            again = await invoke(args, valid, meta=_meta(traceparent=TRACEPARENT))
            assert again.json()["result"]["structuredContent"] == {"created": False}
            for invalid in [
                {"request": json.dumps(args["request"])},
                {**args, "extra": "blocked"},
                {"request": {**args["request"], "value": {"nested": "bad"}}},
                {"request": {**args["request"], "extra": True}},
                {"request": {**args["request"], "request_id": 7}},
                {"request": {**args["request"], "value": "changed"}},
            ]:
                rejected = await invoke(invalid, valid)
                assert rejected.json()["result"]["isError"], rejected.text
    assert len(store.pending()) == 1
    assert store.trace_for("alice:id1") == TraceContext(traceparent=TRACEPARENT, baggage="userId=alice")
    assert "sensitive-value" not in str(audits)
    assert "alice" not in str(audits)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["async_function", "async_callable", "awaitable_result", "before", "after"])
async def test_v2_audit_acknowledgment_keeps_commit_marker(tmp_path, monkeypatch, failure):
    import integration_automation_patterns.mcp_support as module

    verifier = JWTVerifier(
        "unused for verified-token callback test",
        "https://issuer.example",
        "https://events.example/mcp",
        {"alice": frozenset({"events:write"})},
    )
    store = SQLiteOutbox(tmp_path / "audit.db")
    token = AccessToken(token="synthetic", client_id="client", subject="alice", scopes=["events:write"])
    monkeypatch.setattr(module, "get_access_token", lambda: token)

    async def async_sink(record):
        pytest.fail("Unacknowledged coroutine must never run")

    class AsyncSink:
        async def __call__(self, record):
            pytest.fail("Async callable must be rejected")

    def sink(record):
        if failure == "awaitable_result":
            return async_sink(record)
        if failure == "before" or record["decision"] == "created":
            raise OSError("sensitive sink details must not reach the client")

    if failure == "async_function":
        configured_sink = async_sink
    elif failure == "async_callable":
        configured_sink = AsyncSink()
    else:
        configured_sink = sink
    if failure in {"async_function", "async_callable"}:
        with pytest.raises(TypeError, match="synchronously"):
            create_mcp_server(store, verifier, configured_sink, approved_permissions=frozenset({"events:write"}))
        assert store.pending() == []
        return
    server = create_mcp_server(store, verifier, configured_sink, approved_permissions=frozenset({"events:write"}))
    args = {"request": {"request_id": "id1", "event_type": "test", "value": "synthetic"}}
    with pytest.raises(ToolError, match=f"event_committed={failure == 'after'}") as error:
        await server.call_tool("enqueue_event", args)
    assert "sensitive sink details" not in str(error.value)
    assert len(store.pending()) == int(failure == "after")
    if failure == "after":
        await server.call_tool("enqueue_event", args)
        assert len(store.pending()) == 1


def test_v2_server_does_not_advertise_deprecated_features(tmp_path):
    verifier = JWTVerifier(
        "unused",
        "https://issuer.example",
        "https://events.example/mcp",
        {"alice": frozenset({"events:write"})},
    )
    server = create_mcp_server(
        SQLiteOutbox(tmp_path / "caps.db"),
        verifier,
        lambda _record: None,
        approved_permissions=frozenset({"events:write"}),
    )
    assert advertised_deprecated_features(server) == frozenset()
    assert set(DEPRECATED_MCP_FEATURES) == {"roots", "sampling", "logging"}


def test_v2_module_does_not_import_removed_fastmcp_package():
    import integration_automation_patterns.mcp_server_v2 as server

    assert "fastmcp" not in server.__dict__
