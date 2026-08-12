"""span_to_event — convert an ended OTel span into a ProducerEvent.

Go analog of sdk/go/emission/spantoevent.go.

The event's kind is the span name, its occurrence time is the span's start time, its
attributes are the span's attributes minus the two reserved keys, and its causal
predecessors come from the parent and link attributes described in the package doc.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional

from sentinel_probe_sdk.int128 import from_big_int, time_to_nanoseconds

# Reserved attribute keys. They carry causal-edge metadata and are never emitted as
# ProducerEvent attributes. Same string constants as the Go reference.
AttributeEventID = "sentinel.event.id"
AttributeParentEventID = "sentinel.parent.event.id"

# Malformed-link sources reported through SpanConversion.on_malformed_link.
MalformedLinkSourceParent = "parent"
MalformedLinkSourceLink = "link"


@dataclass
class SpanConversion:
    """Everything ``SpanToEvent`` needs beyond the span itself.

    Named ``SpanConversion`` rather than ``SpanContext`` (the TypeScript name) because
    OTel's ``SpanContext`` appears in this very conversion and shadowing it would be
    actively confusing.
    """

    span: Any
    """The ended span to convert. In tests, build it with a span stub/record."""

    sequence: Optional[Any] = None
    """The host-assigned sequence coordinate. Sequence assignment is out of SDK scope:
    Probes are thin (ADR-0006)."""

    schema_version: str = ""
    """Schema version of the emitted event."""

    acknowledged_epoch: Optional[int] = None
    """The filter epoch this Probe has acknowledged, typically
    ``ProbeClient.acknowledged_epoch()``. ``None`` means none is held; it does not mean 0."""

    claimed_capabilities: List[int] = field(default_factory=list)
    """The source capabilities the source asserts. Claims only: the receiver owns effective
    capabilities, tier, integrity and observation time by construction."""

    claimed_sensitivity: int = 0
    """Claimed sensitivity of the event."""

    event_id: str = ""
    """The reserved ``sentinel.event.id`` the producer assigned at span start."""

    on_malformed_link: Optional[Callable[[str, str], None]] = None
    """When non-None, called once per causal predecessor that had to fall back to a hex span
    ID because the producer contract was violated. ``source`` is
    ``MalformedLinkSourceParent`` or ``MalformedLinkSourceLink``."""


def span_to_event(conversion: SpanConversion):
    """Convert an ended OTel span into a ProducerEvent."""
    from sentinel.model.v1 import event_pb2

    span = conversion.span

    event = event_pb2.ProducerEvent()
    event.id = conversion.event_id
    if conversion.sequence is not None:
        event.sequence.CopyFrom(conversion.sequence)
    event.schema_version = conversion.schema_version
    if conversion.acknowledged_epoch is not None:
        event.acknowledged_filter_epoch = conversion.acknowledged_epoch
    event.kind = _span_name(span)
    event.occurrence_time.CopyFrom(build_occurrence_time(span))
    _map_attributes(span, event)
    event.claimed_capabilities.extend(conversion.claimed_capabilities)
    event.claimed_sensitivity = conversion.claimed_sensitivity
    event.causal_predecessor_ids.extend(
        _collect_causal_predecessors(span, conversion.on_malformed_link)
    )
    return event


# Alias matching the Go reference's PascalCase function name (SpanToEvent), so the public
# barrel re-exports the same identifier the Go SDK uses.
SpanToEvent = span_to_event


def build_occurrence_time(span):
    """Convert a span's start time into an OccurrenceTime in the "unix" clock domain.

    ``uncertainty_nanoseconds`` is always 0, mirroring the reference exactly.

    TODO(#33): ``SOURCE_CAPABILITY_BOUNDED_CLOCK_UNCERTAINTY`` has no Probe-side input
    today and ``SpanConversion`` deliberately carries no field to supply one.
    """
    from sentinel.model.v1 import common_pb2

    occurrence = common_pb2.OccurrenceTime()
    occurrence.clock_domain_id = "unix"
    occurrence.nanoseconds.CopyFrom(from_big_int(time_to_nanoseconds(_span_start_time(span))))
    occurrence.uncertainty_nanoseconds = 0
    return occurrence


# Alias matching the Go reference's PascalCase function name.
BuildOccurrenceTime = build_occurrence_time


def _span_name(span) -> str:
    """Return the span's name (event kind)."""
    # OTel Python spans have .name; span stubs in tests may use the same.
    return span.name


def _span_start_time(span):
    """Return the span's start time as a datetime."""
    # OTel Python SDK spans expose .start_time as a datetime.
    return span.start_time


def _span_attributes(span) -> list:
    """Return the span's attributes as a list of (key, value) pairs."""
    # OTel Python uses .attributes as a dict or MappingProxyType (real spans).
    attrs = getattr(span, "attributes", None)
    if attrs is None:
        return []
    # MappingProxyType and dict both support .items(); bare lists do not.
    if hasattr(attrs, "items"):
        return list(attrs.items())
    return list(attrs)


def _map_attributes(span, event) -> None:
    """Map span attributes onto the event, skipping reserved keys and empty values."""

    for key, value in _span_attributes(span):
        key_str = str(key)
        if key_str == AttributeEventID or key_str == AttributeParentEventID:
            continue  # reserved: causal-edge metadata, not a domain attribute
        mapped = _map_value(value)
        if mapped is None:
            continue  # skip empties, as the reference skips null/undefined
        event.attributes.add(key=key_str, value=mapped)


def _map_value(value) -> Optional[Any]:
    """Map one Python/OTel attribute value onto the AttributeValue oneof.

    Returns ``None`` for None (EMPTY), mirroring the reference skipping null and undefined.
    """
    from sentinel.model.v1 import event_pb2

    if value is None:
        return None
    if isinstance(value, bool):  # bool before int because bool is a subclass of int
        return event_pb2.AttributeValue(bool_value=value)
    if isinstance(value, int):
        return event_pb2.AttributeValue(integer_value=value)
    if isinstance(value, float):
        # D14: type-directed, so float 3.0 stays a double. TypeScript is value-directed
        # and would emit integer_value here.
        return event_pb2.AttributeValue(double_value=value)
    if isinstance(value, str):
        return event_pb2.AttributeValue(string_value=value)
    if isinstance(value, (bytes, bytearray)):
        return event_pb2.AttributeValue(bytes_value=bytes(value))
    if isinstance(value, (list, tuple)):
        values = []
        for item in value:
            mapped = _map_value(item)
            if mapped is None:
                continue  # skip empties, as the reference skips null members
            values.append(mapped)
        arr = event_pb2.AttributeArray(values=values)
        return event_pb2.AttributeValue(array_value=arr)
    if isinstance(value, dict):
        from sentinel.model.v1 import event_pb2 as _ev

        entries = []
        for k, v in value.items():
            mapped = _map_value(v)
            if mapped is None:
                continue
            entries.append(_ev.AttributeEntry(key=str(k), value=mapped))
        attr_map = _ev.AttributeMap(entries=entries)
        return _ev.AttributeValue(map_value=attr_map)
    # An unrecognised type is skipped rather than guessed at, because inventing a mapping
    # would put data in the wrong oneof arm.
    return None


def _collect_causal_predecessors(
    span, on_malformed_link: Optional[Callable[[str, str], None]]
) -> List[str]:
    """Read the parent edge and every link edge, in that order."""
    predecessors: List[str] = []
    attrs = _span_attributes(span)

    # Parent: the child span carries the parent's event ID under the reserved key.
    parent_event_id, ok = _string_attribute(attrs, AttributeParentEventID)
    if ok:
        predecessors.append(parent_event_id)
    else:
        parent = _span_parent(span)
        if _is_valid_span_context(parent):
            span_id = _span_id_hex(parent)
            predecessors.append(span_id)
            if on_malformed_link is not None:
                on_malformed_link(MalformedLinkSourceParent, span_id)

    # Links: each link carries its target's event ID in that link's OWN attributes.
    for link in _span_links(span):
        link_attrs = _link_attributes(link)
        link_event_id, link_ok = _string_attribute(link_attrs, AttributeEventID)
        if link_ok:
            predecessors.append(link_event_id)
            continue
        span_id = _span_id_hex(_link_span_context(link))
        predecessors.append(span_id)
        if on_malformed_link is not None:
            on_malformed_link(MalformedLinkSourceLink, span_id)

    return predecessors


def _string_attribute(attrs, key: str) -> tuple:
    """Return the value of ``key`` when present AND holds a string.

    A non-string value under a reserved key is treated as absent, matching the reference's
    ``typeof x === "string"`` guard.
    """
    for k, v in attrs:
        if str(k) != key:
            continue
        if not isinstance(v, str):
            return "", False
        return v, True
    return "", False


# ---------------------------------------------------------------------------
# OTel span accessors — abstracted so tests can supply stub spans without the full
# OTel SDK installed.
# ---------------------------------------------------------------------------


def _span_parent(span):
    """Return the span's parent SpanContext, or a zero/None if it is a root span."""
    return getattr(span, "parent", None)


def _is_valid_span_context(ctx) -> bool:
    """Report whether a SpanContext is valid (has a real trace/span ID).

    OTel Python's ``SpanContext.is_valid`` is the correct emptiness test; a root span
    yields a zero SpanContext, not None.
    """
    if ctx is None:
        return False
    is_valid = getattr(ctx, "is_valid", None)
    if is_valid is not None:
        return is_valid
    # Fallback for stubs without is_valid
    span_id = getattr(ctx, "span_id", None)
    trace_id = getattr(ctx, "trace_id", None)
    if span_id is None or trace_id is None:
        return False
    # OTel uses bytes; a zero span_id is invalid
    if isinstance(span_id, (bytes, bytearray)):
        return any(b != 0 for b in span_id)
    return bool(span_id)


def _span_id_hex(ctx) -> str:
    """Return the hex SpanID from a SpanContext."""
    span_id = getattr(ctx, "span_id", None)
    if span_id is None:
        return ""
    if isinstance(span_id, str):
        return span_id
    # OTel uses bytes(8) for span_id; format as 16-char hex
    if isinstance(span_id, (bytes, bytearray)):
        return span_id.hex()
    return str(span_id)


def _span_links(span) -> list:
    """Return the span's links."""
    links = getattr(span, "links", None)
    if links is None:
        return []
    return list(links)


def _link_span_context(link):
    """Return a link's SpanContext."""
    return getattr(link, "span_context", None) or getattr(link, "span_context", None)


def _link_attributes(link) -> list:
    """Return a link's attributes as (key, value) pairs."""
    attrs = getattr(link, "attributes", None)
    if attrs is None:
        return []
    if hasattr(attrs, "items"):
        return list(attrs.items())
    return list(attrs)
