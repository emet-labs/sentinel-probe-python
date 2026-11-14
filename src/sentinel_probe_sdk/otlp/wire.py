"""Encode and decode the Probe's OTLP/HTTP protobuf bodies.

Decoders operate on uncompressed protobuf. Gzip is inflated by the HTTP caller.
Resource attributes are not authority. A non-finite double still rejects the body.
"""

from __future__ import annotations

import math
from typing import List, Optional

from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from opentelemetry.proto.common.v1 import common_pb2
from opentelemetry.proto.logs.v1 import logs_pb2
from opentelemetry.proto.trace.v1 import trace_pb2

from sentinel_probe_sdk.emission.span_to_event import (
    _link_attributes,
    _link_span_context,
    _span_attributes,
    _span_links,
    _span_parent,
    _start_nanoseconds,
    event_from_ended_span,
    is_unattributed_remote_parent,
)
from sentinel_probe_sdk.otlp.errors import RejectedLog, UnspecifiedDecisionAction

PAYLOAD_TYPE = "sentinel.payload.type"
REQUEST_ID = "sentinel.request_id"
SOURCE_HANDLE = "sentinel.source_handle"
COMPLETENESS_TYPE = "sentinel.model.v1.ProducerCompletenessSignal"
VERDICT_TYPE = "sentinel.model.v1.Verdict"
FILTER_TYPE = "sentinel.model.v1.EventFilter"
DECIDE_TYPE = "sentinel.probe.v1.DecideResponse"

_RETURN_ATTRIBUTES = {
    VERDICT_TYPE: frozenset({PAYLOAD_TYPE}),
    FILTER_TYPE: frozenset({PAYLOAD_TYPE}),
    DECIDE_TYPE: frozenset({PAYLOAD_TYPE, REQUEST_ID}),
}


class DecodedLog:
    """One accepted return payload."""

    def __init__(self, payload_type: str, message):
        self.payload_type = payload_type
        self.message = message


def encode_trace_export(spans, *, allow_unattributed_remote_parent: bool = False) -> bytes:
    """Encode ended spans as one uncompressed ``ExportTraceServiceRequest``.

    ``event_from_ended_span`` runs first. A span that would store a span id as
    causality is not encoded.

    With ``allow_unattributed_remote_parent`` a span whose remote parent carries no
    ``sentinel.parent.event.id`` is encoded as a causal root: its parent span id is left out
    of the copy sent to Sentinel (the periphery refuses a parent span id with no parent
    Event id). The span object itself is not changed.
    """
    encoded = [
        _encode_span(span, allow_unattributed_remote_parent=allow_unattributed_remote_parent)
        for span in spans
    ]
    request = trace_service_pb2.ExportTraceServiceRequest(
        resource_spans=[
            trace_pb2.ResourceSpans(
                scope_spans=[trace_pb2.ScopeSpans(spans=encoded)],
            )
        ]
    )
    return request.SerializeToString()


def encode_completeness_export(signal, source_handle: str) -> bytes:
    """Encode one producer completeness signal as an OTLP log export."""
    record = logs_pb2.LogRecord(
        body=common_pb2.AnyValue(bytes_value=signal.SerializeToString()),
        attributes=[
            _string_kv(PAYLOAD_TYPE, COMPLETENESS_TYPE),
            _string_kv(SOURCE_HANDLE, source_handle),
        ],
    )
    request = logs_service_pb2.ExportLogsServiceRequest(
        resource_logs=[logs_pb2.ResourceLogs(scope_logs=[logs_pb2.ScopeLogs(log_records=[record])])]
    )
    return request.SerializeToString()


def decode_return_logs(body: bytes) -> List[DecodedLog]:
    """Decode Verdict, EventFilter, and DecideResponse logs.

    Any other payload type, a non-bytes body, an extra ``sentinel.*`` attribute,
    or an unspecified decision action rejects the whole export.
    """
    request = logs_service_pb2.ExportLogsServiceRequest()
    try:
        request.ParseFromString(body)
    except Exception as exc:
        raise RejectedLog("OTLP log export is not valid protobuf") from exc
    decoded: List[DecodedLog] = []
    for resource_logs in request.resource_logs:
        _reject_side_attributes(getattr(resource_logs, "resource", None))
        for scope_logs in resource_logs.scope_logs:
            _reject_side_attributes(getattr(scope_logs, "scope", None))
            for record in scope_logs.log_records:
                decoded.append(_decode_record(record))
    return decoded


def _encode_span(span, *, allow_unattributed_remote_parent: bool = False) -> trace_pb2.Span:
    event_from_ended_span(span, allow_unattributed_remote_parent=allow_unattributed_remote_parent)
    root = allow_unattributed_remote_parent and is_unattributed_remote_parent(span)
    context = getattr(span, "context", None)
    parent = _span_parent(span)
    proto_links = []
    for link in _span_links(span):
        link_context = _link_span_context(link)
        proto_links.append(
            trace_pb2.Span.Link(
                trace_id=_id_bytes(link_context, "trace_id", 16),
                span_id=_id_bytes(link_context, "span_id", 8),
                attributes=_attribute_kvs(_link_attributes(link)),
            )
        )
    return trace_pb2.Span(
        trace_id=_id_bytes(context, "trace_id", 16),
        span_id=_id_bytes(context, "span_id", 8),
        parent_span_id=(
            b"" if root else _id_bytes(parent, "span_id", 8) if _parent_bytes(parent) else b""
        ),
        name=span.name,
        start_time_unix_nano=_start_nanoseconds(span),
        end_time_unix_nano=span.end_time,
        attributes=_attribute_kvs(_span_attributes(span)),
        links=proto_links,
    )


def _parent_bytes(parent) -> bool:
    from sentinel_probe_sdk.emission.span_to_event import _is_valid_span_context

    return _is_valid_span_context(parent)


def _id_bytes(ctx, attr: str, width: int) -> bytes:
    if ctx is None:
        return b""
    value = getattr(ctx, attr, None)
    if isinstance(value, int):
        if value == 0:
            return b""
        return value.to_bytes(width, "big")
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        if len(raw) == width and any(byte != 0 for byte in raw):
            return raw
    return b""


def _attribute_kvs(attributes) -> list:
    pairs = []
    for key, value in attributes:
        if value is None:
            continue
        pairs.append(common_pb2.KeyValue(key=str(key), value=_any_value(value, str(key))))
    return pairs


def _any_value(value, key: str):
    any_value = common_pb2.AnyValue()
    if isinstance(value, bool):
        any_value.bool_value = value
    elif isinstance(value, int):
        any_value.int_value = value
    elif isinstance(value, float):
        if not math.isfinite(value):
            from sentinel_probe_sdk.emission.span_to_event import SpanRejected

            raise SpanRejected(f"non-finite double {key}")
        any_value.double_value = value
    elif isinstance(value, str):
        any_value.string_value = value
    elif isinstance(value, (bytes, bytearray)):
        any_value.bytes_value = bytes(value)
    elif isinstance(value, (list, tuple)):
        for item in value:
            if item is None:
                continue
            any_value.array_value.values.append(_any_value(item, key))
    else:
        from sentinel_probe_sdk.emission.span_to_event import SpanRejected

        raise SpanRejected(f"unsupported attribute {key}")
    return any_value


def _string_kv(key: str, value: str) -> common_pb2.KeyValue:
    return common_pb2.KeyValue(key=key, value=common_pb2.AnyValue(string_value=value))


def _decode_record(record) -> DecodedLog:
    if int(getattr(record, "dropped_attributes_count", 0) or 0) != 0:
        raise RejectedLog("dropped log attributes")
    payload_type, request_id = _record_attributes(record)
    allowed = _RETURN_ATTRIBUTES.get(payload_type)
    if allowed is None:
        raise RejectedLog(f"unsupported sentinel.payload.type {payload_type}")
    body = _bytes_body(record)
    if payload_type == VERDICT_TYPE:
        from sentinel.model.v1 import verdict_pb2

        message = verdict_pb2.Verdict()
        _parse(message, body, "Verdict")
        return DecodedLog(payload_type, message)
    if payload_type == FILTER_TYPE:
        from sentinel.model.v1 import filter_pb2

        message = filter_pb2.EventFilter()
        _parse(message, body, "EventFilter")
        return DecodedLog(payload_type, message)
    from sentinel.probe.v1 import decision_pb2

    message = decision_pb2.DecideResponse()
    _parse(message, body, "DecideResponse")
    if not message.request_id.strip():
        raise RejectedLog("DecideResponse request_id is empty")
    if request_id is None:
        raise RejectedLog("missing sentinel.request_id")
    if request_id != message.request_id:
        raise RejectedLog("sentinel.request_id does not equal DecideResponse.request_id")
    _require_action(message.action, message.request_id, "DecideResponse action")
    for index, specification in enumerate(message.specifications):
        _require_action(
            specification.action,
            message.request_id,
            f"Specification decision {index} action",
        )
    return DecodedLog(payload_type, message)


def _record_attributes(record):
    payload_type: Optional[str] = None
    request_id: Optional[str] = None
    seen = set()
    for attribute in record.attributes:
        key = attribute.key
        if key in seen:
            raise RejectedLog(f"duplicate attribute {key}")
        seen.add(key)
        if key.startswith("sentinel."):
            text = _require_string(attribute.value, key)
            if key == PAYLOAD_TYPE:
                payload_type = text
            elif key == REQUEST_ID:
                request_id = text
            else:
                raise RejectedLog(f"unknown sentinel attribute {key}")
        else:
            _reject_non_finite(attribute.value, key)
    if payload_type is None:
        raise RejectedLog("missing sentinel.payload.type")
    allowed = _RETURN_ATTRIBUTES.get(payload_type)
    if allowed is not None:
        extra = {key for key in seen if key.startswith("sentinel.")} - allowed
        if extra:
            name = sorted(extra)[0]
            raise RejectedLog(f"unknown sentinel attribute {name}")
        if payload_type != DECIDE_TYPE and request_id is not None:
            raise RejectedLog("sentinel.request_id is only valid on DecideResponse")
    return payload_type, request_id


def _bytes_body(record) -> bytes:
    body = record.body
    if body is None or body.WhichOneof("value") != "bytes_value":
        raise RejectedLog("log body must be protobuf bytes")
    return body.bytes_value


def _require_string(value, key: str) -> str:
    if value is None or value.WhichOneof("value") != "string_value":
        raise RejectedLog(f"{key} expected a string")
    return value.string_value


def _require_action(action: int, request_id: str, what: str) -> None:
    from sentinel.probe.v1 import decision_pb2

    permit = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
    deny = decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")
    defer = decision_pb2.DecisionAction.Value("DECISION_ACTION_DEFER")
    if action == decision_pb2.DecisionAction.Value("DECISION_ACTION_UNSPECIFIED"):
        raise UnspecifiedDecisionAction(f"{what} must not be unspecified", request_id)
    if action not in (permit, deny, defer):
        raise RejectedLog(f"unknown {what}: {action}")


def _parse(message, body: bytes, name: str) -> None:
    try:
        message.ParseFromString(body)
    except Exception as exc:
        raise RejectedLog(f"{name} is not valid protobuf") from exc


def _reject_side_attributes(holder) -> None:
    if holder is None:
        return
    if int(getattr(holder, "dropped_attributes_count", 0) or 0) != 0:
        raise RejectedLog("dropped attributes")
    for attribute in getattr(holder, "attributes", []):
        _reject_non_finite(attribute.value, attribute.key)


def _reject_non_finite(value, key: str) -> None:
    if value is None:
        return
    which = value.WhichOneof("value")
    if which == "double_value" and not math.isfinite(value.double_value):
        raise RejectedLog(f"non-finite double {key}")
    if which == "array_value":
        for item in value.array_value.values:
            _reject_non_finite(item, key)
    if which == "kvlist_value":
        for entry in value.kvlist_value.values:
            if entry.key.startswith("sentinel."):
                raise RejectedLog(f"unknown sentinel attribute {entry.key}")
            _reject_non_finite(entry.value, entry.key)
