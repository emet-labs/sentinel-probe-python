"""Read ``partial_success.rejected_spans`` from an OTLP trace export answer (#461)."""

from __future__ import annotations

from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2


class UndecodableResponse(ValueError):
    """A 2xx trace export answer whose body does not decode: an export failure."""


def rejected_spans(body: bytes) -> int:
    """Return ``ExportTraceServiceResponse.partial_success.rejected_spans`` (see ``rejection_of``)."""
    return rejection_of(body)[0]


def rejection_of(body: bytes) -> tuple[int, str]:
    """Return ``(rejected_spans, error_message)`` of ``ExportTraceServiceResponse.partial_success``.

    An empty body, or one without ``partial_success``, rejects nothing. Sentinel
    counts conflicts, admission refusals and Events above a closed boundary as
    rejected; a duplicate is reported with zero rejected spans and a message. An
    export succeeded only on HTTP 2xx with zero rejected spans.

    Raises:
        UndecodableResponse: the body does not decode, or the count is negative.
    """
    response = trace_service_pb2.ExportTraceServiceResponse()
    try:
        response.ParseFromString(bytes(body))
    except DecodeError as error:
        raise UndecodableResponse(f"undecodable trace export response: {error}") from error
    rejected = response.partial_success.rejected_spans
    if rejected < 0:
        raise UndecodableResponse(f"negative rejected_spans {rejected}")
    return rejected, response.partial_success.error_message
