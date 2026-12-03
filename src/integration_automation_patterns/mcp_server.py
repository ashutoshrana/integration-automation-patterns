"""Optional MCP SDK v1 resource server with verified identity and durable replay protection.

Issuer/public key, resource URL, subject grants and approved permissions are
operator configuration, never values supplied in a tool invocation. Rotate keys
by rebuilding the verifier. TLS termination is a deployment responsibility.

This module imports ``mcp.server.fastmcp``, which MCP Python SDK v2 removed.
Install the ``mcp`` extra (``mcp>=1.30,<2``) to use it. The v2 adapter is
``mcp_server_v2``.
"""

from typing import Any
from urllib.parse import urlparse

from mcp.server.auth.settings import AuthSettings
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.tools.base import Tool
from mcp.server.fastmcp.utilities.func_metadata import FuncMetadata
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyHttpUrl

from .mcp_support import (
    EnqueueRequest,
    JWTVerifier,
    MCPAuditDeliveryError,
    configure_mcp_tool,
    perform_enqueue,
)
from .sqlite_outbox import SQLiteOutbox

__all__ = [
    "EnqueueRequest",
    "JWTVerifier",
    "MCPAuditDeliveryError",
    "create_mcp_server",
]


class StrictMetadata(FuncMetadata):
    """Do not let SDK convenience parsing coerce JSON strings into objects."""

    def pre_parse_json(self, data: dict[str, Any]) -> dict[str, Any]:
        return data


def _strict_tool(tool: Tool) -> Tool:
    tool.fn_metadata = StrictMetadata(**tool.fn_metadata.model_dump())
    tool.fn_metadata.arg_model.model_config["extra"] = "forbid"
    tool.fn_metadata.arg_model.model_config["strict"] = True
    tool.fn_metadata.arg_model.model_rebuild(force=True)
    tool.parameters = tool.fn_metadata.arg_model.model_json_schema()
    return tool


def create_mcp_server(
    store: SQLiteOutbox,
    verifier: JWTVerifier,
    audit_sink: Any,
    *,
    approved_permissions: frozenset[str],
    declared_permissions: frozenset[str] = frozenset({"events:write"}),
) -> FastMCP[Any]:
    """Return an authenticated Streamable HTTP server. Audit contains no arguments/tokens/subject."""
    configure_mcp_tool(
        audit_sink,
        approved_permissions=approved_permissions,
        declared_permissions=declared_permissions,
    )

    def enqueue_event(request: EnqueueRequest) -> dict[str, bool]:
        return perform_enqueue(store, audit_sink, request)

    server: FastMCP[Any] = FastMCP(
        "durable-events",
        tools=[_strict_tool(Tool.from_function(enqueue_event))],
        token_verifier=verifier,
        stateless_http=True,
        json_response=True,
        streamable_http_path=urlparse(verifier.audience).path or "/",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[urlparse(verifier.audience).netloc],
            allowed_origins=[f"https://{urlparse(verifier.audience).netloc}"],
        ),
        auth=AuthSettings(
            issuer_url=AnyHttpUrl(verifier.issuer),
            resource_server_url=AnyHttpUrl(verifier.audience),
            required_scopes=["events:write"],
            validate_token_resource=True,
        ),
    )
    return server
