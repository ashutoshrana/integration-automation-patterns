"""SDK-neutral MCP resource-server pieces shared by the v1 and v2 adapters.

Identity, grants, and approved permissions are operator configuration.
Tool arguments never supply them.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import urlparse

import jwt
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import AccessToken
from pydantic import BaseModel, ConfigDict, Field

from .mcp_idempotency import commit_tool_invocation
from .sqlite_outbox import SQLiteOutbox
from .trace_context import TraceContext


class MCPAuditDeliveryError(RuntimeError):
    """Audit acknowledgment failed; event_committed identifies the enqueue boundary."""

    def __init__(self, *, event_committed: bool) -> None:
        self.event_committed = event_committed
        super().__init__(f"Audit acknowledgment failed (event_committed={event_committed})")


class EnqueueRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    request_id: str = Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_-]+$")
    event_type: str = Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_.-]+$")
    value: str = Field(max_length=1000)


class JWTVerifier:
    def __init__(self, public_key: str, issuer: str, audience: str, grants: Mapping[str, frozenset[str]]) -> None:
        if any(urlparse(url).scheme != "https" for url in (issuer, audience)):
            raise ValueError("issuer and resource must use HTTPS")
        resource = urlparse(audience)
        if not resource.hostname or resource.username is not None or resource.password is not None:
            raise ValueError("resource must have a host and no embedded credentials")
        if resource.query or resource.fragment:
            raise ValueError("resource must not contain a query or fragment")
        self.public_key, self.issuer, self.audience = public_key, issuer, audience
        self.grants = dict(grants)

    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            claims = jwt.decode(
                token,
                self.public_key,
                algorithms=["RS256"],
                audience=self.audience,
                issuer=self.issuer,
                options={"require": ["exp", "iat", "sub", "aud", "iss"]},
            )
            subject = claims["sub"]
            scope = claims.get("scope", "")
            if not isinstance(subject, str) or not isinstance(scope, str) or subject not in self.grants:
                return None
            scopes = sorted(set(scope.split()) & self.grants[subject])
            return AccessToken(
                token=token,
                client_id=str(claims.get("client_id", subject)),
                subject=subject,
                scopes=scopes,
                expires_at=int(claims["exp"]),
                resource=self.audience,
            )
        except (jwt.PyJWTError, ValueError, TypeError):
            return None


def configure_mcp_tool(
    audit_sink: Callable[[dict[str, str]], object],
    *,
    approved_permissions: frozenset[str],
    declared_permissions: frozenset[str],
) -> None:
    if declared_permissions != approved_permissions or declared_permissions != frozenset({"events:write"}):
        raise ValueError("manifest permissions differ from operator approval")
    if inspect.iscoroutinefunction(audit_sink) or inspect.iscoroutinefunction(getattr(audit_sink, "__call__", None)):
        raise TypeError("Audit sinks must acknowledge synchronously")


def emit_audit(
    audit_sink: Callable[[dict[str, str]], object],
    decision: str,
    *,
    event_committed: bool = False,
) -> None:
    try:
        acknowledged = audit_sink({"tool": "enqueue_event", "decision": decision})
        if inspect.isawaitable(acknowledged):
            if inspect.iscoroutine(acknowledged):
                acknowledged.close()
            raise TypeError("Audit sinks must acknowledge synchronously")
    except Exception as exc:
        raise MCPAuditDeliveryError(event_committed=event_committed) from exc


def perform_enqueue(
    store: SQLiteOutbox,
    audit_sink: Callable[[dict[str, str]], object],
    request: EnqueueRequest,
    *,
    trace: TraceContext | None = None,
) -> dict[str, bool]:
    token = get_access_token()
    if token is None or not token.subject or "events:write" not in token.scopes:
        emit_audit(audit_sink, "denied")
        raise PermissionError("authenticated events:write permission required")
    emit_audit(audit_sink, "authorized")
    created = commit_tool_invocation(
        store,
        subject=token.subject,
        idempotency_key=request.request_id,
        payload=request.model_dump(),
        trace=trace,
    )
    emit_audit(audit_sink, "created" if created else "replay", event_committed=True)
    return {"created": created}


def trace_from_mcp_meta(meta: Any) -> TraceContext | None:
    """Read W3C trace keys from an MCP ``_meta`` object. Other keys are ignored."""
    if meta is None:
        return None
    if hasattr(meta, "model_dump"):
        dumped = meta.model_dump(mode="python")
        data = dumped if isinstance(dumped, Mapping) else None
    elif isinstance(meta, Mapping):
        data = meta
    else:
        data = None
    if data is None:
        return None
    from .trace_context import trace_from_mappings

    return trace_from_mappings(data)
