"""Parent Event id propagation across a process boundary.

A W3C ``traceparent`` carries a span id, never an Event id, and a span id is not a
causal predecessor. The caller's current Event id therefore travels next to it in the
``x-sentinel-parent-event-id`` header (HTTP and message headers), and the receiving Probe
puts it in ``sentinel.parent.event.id``. The ``sentinel`` member of W3C ``tracestate``
(``sentinel=<eventId>``) is accepted as a fallback on extract.

A carrier is a ``MutableMapping`` (HTTP headers, a dict) or, for message headers, a list of
``(name, value)`` pairs (the Kafka idiom). A mapping holds ``str``; a list holds ``bytes``
on inject and either on extract. Lookups are case-insensitive.
"""

from __future__ import annotations

from typing import Any, List, Mapping, MutableMapping, Optional

#: The header that carries the caller's current Event id.
PARENT_EVENT_ID_HEADER = "x-sentinel-parent-event-id"
#: The W3C ``tracestate`` list-member key that carries it as a fallback.
TRACESTATE_KEY = "sentinel"

_MAX_EVENT_ID_BYTES = 512


def inject_parent_event_id(carrier: MutableMapping[str, Any] | List[Any], event_id: str) -> None:
    """Write ``event_id`` into ``carrier`` under ``x-sentinel-parent-event-id``.

    Replaces an existing header of that name (any case). An Event id that is empty, too
    long or holds a control character cannot be a header value and raises ``ValueError``.
    """
    if not _valid_event_id(event_id):
        raise ValueError("event_id must be a non-empty printable string of at most 512 bytes")
    if isinstance(carrier, list):
        carrier[:] = [pair for pair in carrier if not _is_header(pair[0])]
        carrier.append((PARENT_EVENT_ID_HEADER, event_id.encode("utf-8")))
        return
    for key in [k for k in carrier if _is_header(k)]:
        del carrier[key]
    carrier[PARENT_EVENT_ID_HEADER] = event_id


def extract_parent_event_id(carrier: Mapping[str, Any] | List[Any] | None) -> Optional[str]:
    """Read the caller's Event id from ``carrier``, or ``None`` when it names none.

    The ``x-sentinel-parent-event-id`` header wins; otherwise the ``sentinel`` member of
    ``tracestate``. A value that is not a valid Event id is ignored, never half-used.
    """
    if carrier is None:
        return None
    header = _lookup(carrier, PARENT_EVENT_ID_HEADER)
    if header is not None:
        candidate = header.strip()
        if _valid_event_id(candidate):
            return candidate
    state = _lookup(carrier, "tracestate")
    if state is not None:
        for member in state.split(","):
            key, separator, value = member.strip().partition("=")
            if separator and key.strip() == TRACESTATE_KEY:
                candidate = value.strip()
                if _valid_event_id(candidate):
                    return candidate
    return None


def _is_header(name: Any) -> bool:
    if isinstance(name, (bytes, bytearray)):
        name = bytes(name).decode("latin-1")
    return str(name).lower() == PARENT_EVENT_ID_HEADER


def _lookup(carrier: Mapping[str, Any] | List[Any], name: str) -> Optional[str]:
    items = carrier if isinstance(carrier, list) else list(carrier.items())
    for key, value in items:
        if isinstance(key, (bytes, bytearray)):
            key = bytes(key).decode("latin-1")
        if str(key).lower() != name:
            continue
        if isinstance(value, (list, tuple)):
            value = value[0] if value else None
        if isinstance(value, (bytes, bytearray)):
            try:
                value = bytes(value).decode("utf-8")
            except UnicodeDecodeError:
                return None
        return value if isinstance(value, str) else None
    return None


def _valid_event_id(value: Any) -> bool:
    if not isinstance(value, str) or not value or len(value.encode("utf-8")) > _MAX_EVENT_ID_BYTES:
        return False
    return all(ch.isprintable() for ch in value)
