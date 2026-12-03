"""W3C trace-context carrier shared by envelopes, webhooks, brokers, and MCP.

MCP 2026-07-28 propagates ``traceparent``, ``tracestate``, and ``baggage`` in
request ``_meta``. The same three fields travel on event envelopes and broker
headers so one trace can cross those paths. Invalid carriers are ignored by
the parsers; constructing ``TraceContext`` directly still rejects them.
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, TypeVar, cast

_EnvelopeT = TypeVar("_EnvelopeT")

_TRACEPARENT = re.compile(r"^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16
_MAX_TRACESTATE = 512
_MAX_BAGGAGE = 8192


def _reject_controls(value: str, label: str, limit: int) -> str:
    if len(value) > limit or any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError(f"{label} is too long or contains control characters")
    return value


@dataclass(frozen=True, slots=True)
class TraceContext:
    """One W3C traceparent plus optional tracestate and baggage."""

    traceparent: str
    tracestate: str = ""
    baggage: str = ""

    def __post_init__(self) -> None:
        parent = self.traceparent.strip().lower()
        if not _TRACEPARENT.fullmatch(parent):
            raise ValueError("traceparent must be version-traceid-spanid-flags in lowercase hex")
        version, trace_id, span_id, _flags = parent.split("-")
        if version != "00" or trace_id == _ZERO_TRACE_ID or span_id == _ZERO_SPAN_ID:
            raise ValueError("traceparent version must be 00 and the ids must be non-zero")
        object.__setattr__(self, "traceparent", parent)
        tracestate = _reject_controls(self.tracestate, "tracestate", _MAX_TRACESTATE) if self.tracestate else ""
        baggage = _reject_controls(self.baggage, "baggage", _MAX_BAGGAGE) if self.baggage else ""
        object.__setattr__(self, "tracestate", tracestate)
        object.__setattr__(self, "baggage", baggage)

    def as_carrier(self) -> dict[str, str]:
        """Header or ``_meta`` keys. Empty optional fields are omitted."""
        carrier = {"traceparent": self.traceparent}
        if self.tracestate:
            carrier["tracestate"] = self.tracestate
        if self.baggage:
            carrier["baggage"] = self.baggage
        return carrier

    def as_record(self) -> dict[str, str]:
        """Stable record, including empty optional fields."""
        return {"traceparent": self.traceparent, "tracestate": self.tracestate, "baggage": self.baggage}


def _carrier_value(source: Mapping[str, Any], name: str) -> str:
    for key, value in source.items():
        if str(key).lower() == name and isinstance(value, str):
            return value
    return ""


def trace_from_mappings(*sources: Mapping[str, Any] | None) -> TraceContext | None:
    """Return the first valid traceparent among the mappings, or None.

    Transport headers should be passed before a JSON body so a header wins.
    A present but invalid traceparent is skipped rather than failing the
    business message.
    """
    for source in sources:
        if not source:
            continue
        parent = _carrier_value(source, "traceparent")
        if not parent:
            continue
        try:
            return TraceContext(
                traceparent=parent,
                tracestate=_carrier_value(source, "tracestate"),
                baggage=_carrier_value(source, "baggage"),
            )
        except ValueError:
            continue
    return None


def normalize_carrier(headers: Mapping[str, Any] | list[Any] | None) -> dict[str, str]:
    """Accept a header dict or a Kafka ``(key, value)`` list of str or bytes."""
    if headers is None:
        return {}
    items: list[tuple[Any, Any]]
    if isinstance(headers, Mapping):
        items = list(headers.items())
    else:
        items = []
        for item in headers:
            if isinstance(item, tuple) and len(item) == 2:
                items.append((item[0], item[1]))
    carrier: dict[str, str] = {}
    for key, value in items:
        if isinstance(key, bytes):
            key = key.decode("utf-8", "replace")
        if isinstance(value, bytes):
            value = value.decode("utf-8", "replace")
        if isinstance(key, str) and isinstance(value, str):
            carrier[key] = value
    return carrier


def trace_fields_from(*sources: Mapping[str, Any] | None) -> tuple[str, str, str]:
    trace = trace_from_mappings(*sources)
    if trace is None:
        return "", "", ""
    return trace.traceparent, trace.tracestate, trace.baggage


def trace_body_fields(traceparent: str, tracestate: str, baggage: str) -> dict[str, str]:
    if not traceparent:
        return {}
    fields = {"traceparent": traceparent}
    if tracestate:
        fields["tracestate"] = tracestate
    if baggage:
        fields["baggage"] = baggage
    return fields


def copy_with_trace(envelope: _EnvelopeT, trace: TraceContext | None) -> _EnvelopeT:
    source = cast(Any, envelope)
    if trace is None:
        return cast(_EnvelopeT, dataclasses.replace(source, traceparent="", tracestate="", baggage=""))
    return cast(
        _EnvelopeT,
        dataclasses.replace(
            source,
            traceparent=trace.traceparent,
            tracestate=trace.tracestate,
            baggage=trace.baggage,
        ),
    )
