"""span_to_event — convert an ended OTel span into a ProducerEvent.

Go analog of sdk/go/emission/spantoevent.go.

The event's kind is the span name and its occurrence time is the span's start time.
Domain attributes are the span attributes other than the ``sentinel.*`` contract keys.
Causal predecessors come only from ``sentinel.parent.event.id`` and from
``sentinel.event.id`` on each link. A missing id is refused. A span id is not a
substitute: missing evidence is not a predecessor.

An OTel ``ReadableSpan`` records ``start_time`` as integer nanoseconds. A ``datetime``
is still accepted for the existing stubs and is converted with ``time_to_nanoseconds``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional

from sentinel_probe_sdk.int128 import from_big_int, time_to_nanoseconds

# Reserved attribute keys. They carry the #398 span contract and are never emitted as
# ProducerEvent domain attributes.
AttributeEventID = "sentinel.event.id"
AttributeParentEventID = "sentinel.parent.event.id"
AttributeSequenceEpoch = "sentinel.sequence.epoch"
AttributeSequenceNumber = "sentinel.sequence.number"
AttributeSchemaVersion = "sentinel.schema.version"
AttributeAcknowledgedFilterEpoch = "sentinel.acknowledged_filter_epoch"
AttributeClaimedSensitivity = "sentinel.claimed_sensitivity"
AttributeClaimedCapabilities = "sentinel.claimed_capabilities"

_CONTRACT_KEYS = frozenset(
    {
        AttributeEventID,
        AttributeParentEventID,
        AttributeSequenceEpoch,
        AttributeSequenceNumber,
        AttributeSchemaVersion,
        AttributeAcknowledgedFilterEpoch,
        AttributeClaimedSensitivity,
        AttributeClaimedCapabilities,
    }
)

# Malformed-link sources reported through SpanConversion.on_malformed_link before the
# conversion is refused.
MalformedLinkSourceParent = "parent"
MalformedLinkSourceLink = "link"


class SpanRejected(Exception):
    """The span cannot become a ProducerEvent.

    Missing causal ids, unknown ``sentinel.*`` keys, and non-finite doubles raise this.
    The span id is not written into ``causal_predecessor_ids``.
    """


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

    allow_unattributed_remote_parent: bool = False
    """Accept a span whose parent is REMOTE and carries no ``sentinel.parent.event.id`` (its
    caller is not a Probe). The event has no causal predecessor from that parent; a span id is
    never substituted. A LOCAL parent without the id is still refused."""

    on_malformed_link: Optional[Callable[[str, str], None]] = None
    """When non-None, called once per causal predecessor that had to fall back to a hex span
    ID because the producer contract was violated. ``source`` is
    ``MalformedLinkSourceParent`` or ``MalformedLinkSourceLink``."""


def span_to_event(conversion: SpanConversion):
    """Convert an ended OTel span into a ProducerEvent.

    Contract attributes on the span win when ``SpanConversion`` still holds its default.
    A conversion value that disagrees with the span is refused. Causal ids that are
    missing are refused rather than replaced with a span id.
    """
    from sentinel.model.v1 import event_pb2

    span = conversion.span
    _reject_span_events(span)
    attrs = _span_attributes(span)

    event = event_pb2.ProducerEvent()
    event.id = _agree_default(
        _optional_string(attrs, AttributeEventID), conversion.event_id, "", "event id"
    )
    sequence_epoch = _optional_int(attrs, AttributeSequenceEpoch)
    sequence_number = _optional_int(attrs, AttributeSequenceNumber)
    if (sequence_epoch is None) != (sequence_number is None):
        raise SpanRejected("sequence epoch and number are both required")
    if conversion.sequence is not None:
        if sequence_epoch is not None and sequence_epoch != conversion.sequence.epoch:
            raise SpanRejected("sequence epoch disagrees with the span attribute")
        if sequence_number is not None and sequence_number != conversion.sequence.sequence:
            raise SpanRejected("sequence number disagrees with the span attribute")
        event.sequence.CopyFrom(conversion.sequence)
    elif sequence_epoch is not None and sequence_number is not None:
        event.sequence.epoch = sequence_epoch
        event.sequence.sequence = sequence_number
    event.schema_version = _agree_default(
        _optional_string(attrs, AttributeSchemaVersion),
        conversion.schema_version,
        "",
        "schema version",
    )
    filter_epoch = _agree_optional(
        _optional_int(attrs, AttributeAcknowledgedFilterEpoch),
        conversion.acknowledged_epoch,
        "acknowledged filter epoch",
    )
    if filter_epoch is not None:
        event.acknowledged_filter_epoch = filter_epoch
    event.kind = _span_name(span)
    event.occurrence_time.CopyFrom(build_occurrence_time(span))
    _map_attributes(span, event)
    event.claimed_capabilities.extend(_agree_capabilities(attrs, conversion.claimed_capabilities))
    event.claimed_sensitivity = _agree_sensitivity(attrs, conversion.claimed_sensitivity)
    event.causal_predecessor_ids.extend(
        _collect_causal_predecessors(
            span,
            conversion.on_malformed_link,
            allow_unattributed_remote_parent=conversion.allow_unattributed_remote_parent,
        )
    )
    return event


def event_from_ended_span(span, *, allow_unattributed_remote_parent: bool = False):
    """Read a ProducerEvent from an ended span's #398 attributes.

    Every required contract field must already be on the span. This is the mapping
    the OTLP exporter refuses to send when it fails, and it agrees with
    ``span_to_event`` when that conversion carries the same values.

    ``allow_unattributed_remote_parent`` accepts a span whose remote parent carries no
    ``sentinel.parent.event.id``: the Event is a causal root (see
    ``is_unattributed_remote_parent``). A local parent without the id is still refused.
    """
    from sentinel.model.v1 import event_pb2

    _reject_not_ended(span)
    _reject_span_events(span)
    attrs = _span_attributes(span)
    event_id = _optional_string(attrs, AttributeEventID)
    if not event_id:
        raise SpanRejected("missing sentinel.event.id")
    sequence_epoch = _optional_int(attrs, AttributeSequenceEpoch)
    sequence_number = _optional_int(attrs, AttributeSequenceNumber)
    if sequence_epoch is None or sequence_number is None:
        raise SpanRejected("missing sentinel.sequence.epoch or sentinel.sequence.number")
    schema_version = _optional_string(attrs, AttributeSchemaVersion)
    if not schema_version:
        raise SpanRejected("missing sentinel.schema.version")
    filter_epoch = _optional_int(attrs, AttributeAcknowledgedFilterEpoch)
    if filter_epoch is None:
        raise SpanRejected("missing sentinel.acknowledged_filter_epoch")
    sensitivity_name = _optional_string(attrs, AttributeClaimedSensitivity)
    if sensitivity_name is None:
        raise SpanRejected("missing sentinel.claimed_sensitivity")

    event = event_pb2.ProducerEvent()
    event.id = event_id
    event.sequence.epoch = sequence_epoch
    event.sequence.sequence = sequence_number
    event.schema_version = schema_version
    event.acknowledged_filter_epoch = filter_epoch
    event.kind = _span_name(span)
    event.occurrence_time.CopyFrom(build_occurrence_time(span))
    _map_attributes(span, event)
    capabilities = _capabilities_from_span(attrs)
    event.claimed_capabilities.extend([] if capabilities is None else capabilities)
    event.claimed_sensitivity = _sensitivity_value(sensitivity_name)
    event.causal_predecessor_ids.extend(
        _collect_causal_predecessors(
            span, None, allow_unattributed_remote_parent=allow_unattributed_remote_parent
        )
    )
    return event


def is_unattributed_remote_parent(span) -> bool:
    """Report whether the span's parent is remote and no ``sentinel.parent.event.id`` names it.

    That is the shape of a span whose caller is not a Probe (a browser, curl, a harness,
    an uninstrumented service): it carries a W3C ``traceparent`` and no Event id.
    """
    parent = _span_parent(span)
    if not _is_valid_span_context(parent) or not getattr(parent, "is_remote", False):
        return False
    return _optional_string(_span_attributes(span), AttributeParentEventID) is None


def contract_attributes(
    *,
    event_id: str,
    sequence_epoch: int,
    sequence_number: int,
    schema_version: str,
    acknowledged_filter_epoch: int,
    claimed_sensitivity: str,
    claimed_capabilities: Optional[List[str]] = None,
    parent_event_id: Optional[str] = None,
    domain: Optional[dict] = None,
) -> dict:
    """Return the span attributes an ended producer span must carry.

    ``domain`` keys are copied after the contract keys. A ``sentinel.*`` domain key
    is refused here so it cannot be exported as a second contract field.
    """
    attributes = {
        AttributeEventID: event_id,
        AttributeSequenceEpoch: sequence_epoch,
        AttributeSequenceNumber: sequence_number,
        AttributeSchemaVersion: schema_version,
        AttributeAcknowledgedFilterEpoch: acknowledged_filter_epoch,
        AttributeClaimedSensitivity: claimed_sensitivity,
    }
    if claimed_capabilities:
        attributes[AttributeClaimedCapabilities] = list(claimed_capabilities)
    if parent_event_id is not None:
        attributes[AttributeParentEventID] = parent_event_id
    if domain:
        for key, value in domain.items():
            if str(key).startswith("sentinel."):
                raise SpanRejected(f"unknown sentinel attribute {key}")
            attributes[key] = value
    return attributes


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
    occurrence.nanoseconds.CopyFrom(from_big_int(_start_nanoseconds(span)))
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
    """Map span attributes onto the event, skipping contract keys and empty values."""

    for key, value in _span_attributes(span):
        key_str = str(key)
        if key_str in _CONTRACT_KEYS:
            continue
        if key_str.startswith("sentinel."):
            raise SpanRejected(f"unknown sentinel attribute {key_str}")
        mapped = _map_value(value, key_str)
        if mapped is None:
            continue  # skip empties, as the reference skips null/undefined
        event.attributes.add(key=key_str, value=mapped)


def _map_value(value, key: str = "value") -> Optional[Any]:
    """Map one Python/OTel attribute value onto the AttributeValue oneof.

    Returns ``None`` for None (EMPTY), mirroring the reference skipping null and undefined.
    A non-finite double is refused. A nested ``sentinel.*`` key is refused.
    """
    from sentinel.model.v1 import event_pb2

    if value is None:
        return None
    if isinstance(value, bool):  # bool before int because bool is a subclass of int
        return event_pb2.AttributeValue(bool_value=value)
    if isinstance(value, int):
        return event_pb2.AttributeValue(integer_value=value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SpanRejected(f"non-finite double {key}")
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
            mapped = _map_value(item, key)
            if mapped is None:
                continue  # skip empties, as the reference skips null members
            values.append(mapped)
        arr = event_pb2.AttributeArray(values=values)
        return event_pb2.AttributeValue(array_value=arr)
    if isinstance(value, dict):
        entries = []
        for item_key, item_value in value.items():
            nested = str(item_key)
            if nested.startswith("sentinel."):
                raise SpanRejected(f"unknown sentinel attribute {nested}")
            mapped = _map_value(item_value, nested)
            if mapped is None:
                continue
            entries.append(event_pb2.AttributeEntry(key=nested, value=mapped))
        attr_map = event_pb2.AttributeMap(entries=entries)
        return event_pb2.AttributeValue(map_value=attr_map)
    # An unrecognised type is skipped rather than guessed at, because inventing a mapping
    # would put data in the wrong oneof arm.
    return None


def _collect_causal_predecessors(
    span,
    on_malformed_link: Optional[Callable[[str, str], None]],
    *,
    allow_unattributed_remote_parent: bool = False,
) -> List[str]:
    """Read the parent edge and every link edge, in that order.

    A parent span id or a link span id without the sentinel event id is refused.
    """
    predecessors: List[str] = []
    attrs = _span_attributes(span)

    parent_event_id = _optional_string(attrs, AttributeParentEventID)
    if parent_event_id:
        predecessors.append(parent_event_id)
    elif parent_event_id == "":
        raise SpanRejected("missing sentinel.parent.event.id")
    else:
        parent = _span_parent(span)
        if allow_unattributed_remote_parent and is_unattributed_remote_parent(span):
            pass  # a causal root: the remote caller is not a Probe, so there is no edge
        elif _is_valid_span_context(parent):
            span_id = _span_id_hex(parent)
            if on_malformed_link is not None:
                on_malformed_link(MalformedLinkSourceParent, span_id)
            raise SpanRejected("missing sentinel.parent.event.id")

    for index, link in enumerate(_span_links(span)):
        if _dropped(link) != 0:
            raise SpanRejected("dropped link attributes")
        link_attrs = _link_attributes(link)
        for key, value in link_attrs:
            key_str = str(key)
            if key_str == AttributeEventID:
                continue
            if key_str.startswith("sentinel."):
                raise SpanRejected(f"unknown sentinel attribute {key_str}")
            _map_value(value, key_str)
        link_event_id = _optional_string(link_attrs, AttributeEventID)
        if not link_event_id:
            span_id = _span_id_hex(_link_span_context(link))
            if on_malformed_link is not None:
                on_malformed_link(MalformedLinkSourceLink, span_id)
            raise SpanRejected(f"link {index} is missing sentinel.event.id")
        predecessors.append(link_event_id)

    return predecessors


def _optional_string(attrs, key: str) -> Optional[str]:
    """Return the string at ``key``, ``None`` when the key is absent.

    A non-string value under a contract key is refused. The previous fallback treated
    that as a missing id and substituted a span id.
    """
    for item_key, value in attrs:
        if str(item_key) != key:
            continue
        if not isinstance(value, str):
            raise SpanRejected(f"{key} expected a string")
        return value
    return None


def _optional_int(attrs, key: str) -> Optional[int]:
    """Return a non-negative integer at ``key``, or ``None`` when the key is absent."""
    for item_key, value in attrs:
        if str(item_key) != key:
            continue
        if isinstance(value, bool) or not isinstance(value, int):
            raise SpanRejected(f"{key} expected an integer")
        if value < 0:
            raise SpanRejected(f"{key} integer must be zero or positive")
        return value
    return None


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
    if callable(is_valid):
        return bool(is_valid())
    if isinstance(is_valid, bool):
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
    if ctx is None:
        return ""
    span_id = getattr(ctx, "span_id", None)
    if span_id is None:
        return ""
    if isinstance(span_id, str):
        return span_id
    # The SDK's SpanContext stores the id as an int. Stubs in tests use bytes.
    if isinstance(span_id, int):
        return f"{span_id:016x}"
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
    """Return a link's SpanContext.

    Stubs use ``span_context``. The OpenTelemetry SDK's ``Link`` uses ``context``.
    """
    return getattr(link, "span_context", None) or getattr(link, "context", None)


def _start_nanoseconds(span) -> int:
    """Return the span start as integer nanoseconds.

    An ``int`` is already the SDK's nanosecond reading. A ``datetime`` is converted.
    Multiplying an integer nanosecond reading by 10**9 would move the occurrence.
    """
    start = _span_start_time(span)
    if isinstance(start, int):
        return start
    return time_to_nanoseconds(start)


def _agree_default(span_value, conversion_value, default, name: str):
    if span_value is None:
        return conversion_value
    if conversion_value == default or conversion_value == span_value:
        return span_value
    raise SpanRejected(f"{name} disagrees with the span attribute")


def _agree_optional(span_value, conversion_value, name: str):
    if span_value is None:
        return conversion_value
    if conversion_value is None or conversion_value == span_value:
        return span_value
    raise SpanRejected(f"{name} disagrees with the span attribute")


def _agree_sensitivity(attrs, conversion_value: int) -> int:
    name = _optional_string(attrs, AttributeClaimedSensitivity)
    if name is None:
        return conversion_value
    parsed = _sensitivity_value(name)
    if conversion_value not in (0, parsed):
        raise SpanRejected("claimed sensitivity disagrees with the span attribute")
    return parsed


def _agree_capabilities(attrs, conversion_value: List[int]) -> List[int]:
    parsed = _capabilities_from_span(attrs)
    if parsed is None:
        return list(conversion_value)
    if conversion_value and list(conversion_value) != parsed:
        raise SpanRejected("claimed capabilities disagree with the span attribute")
    return parsed


def _sensitivity_value(name: str) -> int:
    from sentinel.model.v1 import common_pb2

    if name == "SENSITIVITY_UNSPECIFIED":
        raise SpanRejected("sentinel.claimed_sensitivity is unspecified")
    try:
        value = common_pb2.Sensitivity.Value(name)
    except ValueError:
        raise SpanRejected("sentinel.claimed_sensitivity is not a proto enum name") from None
    if value == 0:
        raise SpanRejected("sentinel.claimed_sensitivity is unspecified")
    return value


def _capability_value(name: str) -> int:
    from sentinel.model.v1 import common_pb2

    if name == "SOURCE_CAPABILITY_UNSPECIFIED":
        raise SpanRejected("sentinel.claimed_capabilities contains an unspecified name")
    try:
        value = common_pb2.SourceCapability.Value(name)
    except ValueError:
        raise SpanRejected(
            "sentinel.claimed_capabilities is not a string array of proto enum names"
        ) from None
    if value == 0:
        raise SpanRejected("sentinel.claimed_capabilities contains an unspecified name")
    return value


def _capabilities_from_span(attrs) -> Optional[List[int]]:
    present = False
    raw = None
    for key, value in attrs:
        if str(key) != AttributeClaimedCapabilities:
            continue
        present = True
        raw = value
        break
    if not present:
        return None
    if isinstance(raw, (str, bytes)) or not isinstance(raw, (list, tuple)):
        raise SpanRejected("sentinel.claimed_capabilities expected a string array")
    values = []
    for item in raw:
        if not isinstance(item, str):
            raise SpanRejected("sentinel.claimed_capabilities expected a string array")
        values.append(_capability_value(item))
    return values


def _reject_not_ended(span) -> None:
    end = getattr(span, "end_time", None)
    if not isinstance(end, int) or end <= 0:
        raise SpanRejected("span has no end time")
    start = _start_nanoseconds(span)
    if end < start:
        raise SpanRejected("span ends before it starts")
    if _dropped(span) != 0:
        raise SpanRejected("dropped span evidence")


def _dropped(value) -> int:
    total = 0
    for name in (
        "dropped_attributes",
        "dropped_attributes_count",
        "dropped_links",
        "dropped_links_count",
        "dropped_events",
        "dropped_events_count",
    ):
        total += int(getattr(value, name, 0) or 0)
    return total


def _reject_span_events(span) -> None:
    events = getattr(span, "events", None)
    if not events:
        return
    for event in events:
        if _dropped(event) != 0:
            raise SpanRejected("dropped span-event attributes")
        for key, value in _span_attributes(event):
            key_str = str(key)
            if key_str.startswith("sentinel."):
                raise SpanRejected(f"unknown sentinel attribute {key_str}")
            _map_value(value, key_str)


def _link_attributes(link) -> list:
    """Return a link's attributes as (key, value) pairs."""
    attrs = getattr(link, "attributes", None)
    if attrs is None:
        return []
    if hasattr(attrs, "items"):
        return list(attrs.items())
    return list(attrs)
