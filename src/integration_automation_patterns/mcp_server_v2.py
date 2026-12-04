"""MCP Python SDK v2 resource server for the 2026-07-28 stateless transport.

SDK v2 renames ``FastMCP`` to ``MCPServer`` and removes ``mcp.server.fastmcp``.
Transport settings move from the constructor to ``streamable_http_app``. This
wrapper keeps the v1 call shape: ``server.streamable_http_app()`` still returns
the authenticated JSON endpoint, including a nested resource path.

Install the ``mcp-v2`` extra. Do not install it beside the v1 ``mcp`` extra.
The v1 module stays on ``mcp>=1.30,<2``.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse

from mcp.server.auth.settings import AuthSettings
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools.base import Tool
from mcp.server.mcpserver.utilities.func_metadata import FuncMetadata
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyHttpUrl

from . import __version__
from .mcp_support import (
    EnqueueRequest,
    JWTVerifier,
    MCPAuditDeliveryError,
    configure_mcp_tool,
    perform_enqueue,
    trace_from_mcp_meta,
)
from .sqlite_outbox import SQLiteOutbox

__all__ = [
    "DEPRECATED_MCP_FEATURES",
    "EnqueueRequest",
    "JWTVerifier",
    "MCPAuditDeliveryError",
    "advertised_deprecated_features",
    "create_mcp_server",
]

# Protocol 2026-07-28 (SEP-2577) deprecates these three features. This server
# does not register them. Replacements are the supported path.
DEPRECATED_MCP_FEATURES: dict[str, str] = {
    "roots": "Pass directories or files as tool arguments or resource URIs.",
    "sampling": "Call the model provider from application code. Do not ask the MCP client to sample.",
    "logging": "Write server logs to stderr or export OpenTelemetry. Trace context already travels in _meta.",
}


def advertised_deprecated_features(server: Any) -> frozenset[str]:
    """Return any deprecated roots, sampling, or logging features this server still exposes."""
    lowlevel = server._lowlevel_server
    capabilities = lowlevel.get_capabilities(protocol_version="2026-07-28")
    handlers = set(lowlevel._request_handlers)
    found: set[str] = set()
    if getattr(capabilities, "logging", None) is not None or "logging/setLevel" in handlers:
        found.add("logging")
    if "roots/list" in handlers:
        found.add("roots")
    if "sampling/createMessage" in handlers:
        found.add("sampling")
    return frozenset(found)


class StrictMetadata(FuncMetadata):
    """Do not let SDK convenience parsing coerce JSON strings into objects."""

    def pre_parse_json(self, data: dict[str, Any]) -> dict[str, Any]:
        return data


class _V2Server:
    """Bind the v2 transport arguments so callers still call ``streamable_http_app()``."""

    def __init__(self, server: MCPServer[Any], http_kwargs: dict[str, Any]) -> None:
        self._server = server
        self._http_kwargs = http_kwargs

    def streamable_http_app(self) -> Any:
        return self._server.streamable_http_app(**self._http_kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._server, name)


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
    audit_sink: Callable[[dict[str, str]], object],
    *,
    approved_permissions: frozenset[str],
    declared_permissions: frozenset[str] = frozenset({"events:write"}),
) -> Any:
    """Return an authenticated stateless Streamable HTTP server for SDK v2."""
    configure_mcp_tool(
        audit_sink,
        approved_permissions=approved_permissions,
        declared_permissions=declared_permissions,
    )

    def enqueue_event(request: EnqueueRequest, ctx: Context[Any, Any] | None = None) -> dict[str, bool]:
        request_context = getattr(ctx, "_request_context", None)
        meta = None if request_context is None else request_context.meta
        try:
            return perform_enqueue(store, audit_sink, request, trace=trace_from_mcp_meta(meta))
        except MCPAuditDeliveryError as exc:
            # SDK v2 hides unexpected exception text. ToolError keeps the commit marker visible.
            raise ToolError(str(exc)) from exc
        except PermissionError as exc:
            raise ToolError(str(exc)) from exc

    resource = urlparse(verifier.audience)
    server: MCPServer[Any] = MCPServer(
        "durable-events",
        version=__version__,
        tools=[_strict_tool(Tool.from_function(enqueue_event, context_kwarg="ctx"))],
        token_verifier=verifier,
        auth=AuthSettings(
            issuer_url=AnyHttpUrl(verifier.issuer),
            resource_server_url=AnyHttpUrl(verifier.audience),
            required_scopes=["events:write"],
            validate_token_resource=True,
        ),
    )
    return _V2Server(
        server,
        {
            "json_response": True,
            "stateless_http": True,
            "streamable_http_path": resource.path or "/",
            "transport_security": TransportSecuritySettings(
                enable_dns_rebinding_protection=True,
                allowed_hosts=[resource.netloc],
                allowed_origins=[f"https://{resource.netloc}"],
            ),
        },
    )
