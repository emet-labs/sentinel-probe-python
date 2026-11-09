"""OTLP/HTTP protobuf export to Sentinel.

``POST /v1/traces`` carries ended spans. ``POST /v1/logs`` carries one
``ProducerCompletenessSignal``. Both send ``Content-Type: application/x-protobuf``
and ``x-sentinel-source-handle``. The Decide RPC is not called.
"""

from __future__ import annotations

from typing import Optional

import httpx
from opentelemetry.sdk.trace import SpanProcessor

from sentinel_probe_sdk.int128 import from_big_int
from sentinel_probe_sdk.otlp.errors import ExportError
from sentinel_probe_sdk.otlp.wire import encode_completeness_export, encode_trace_export


class OtlpClient:
    """Posts uncompressed OTLP/HTTP protobuf to one Sentinel base URL."""

    def __init__(
        self, endpoint: str, source_handle: str, http_client: Optional[httpx.Client] = None
    ):
        if not endpoint:
            raise ValueError("OTLP endpoint is required")
        if not source_handle:
            raise ValueError("x-sentinel-source-handle is required")
        self._endpoint = endpoint.rstrip("/")
        self._source_handle = source_handle
        self._client = http_client if http_client is not None else httpx.Client()
        self._owns_client = http_client is None

    @property
    def source_handle(self) -> str:
        return self._source_handle

    def export_span(self, span) -> None:
        """Export one ended span. A refused span is not posted."""
        self._post("/v1/traces", encode_trace_export([span]))

    def export_completeness(self, signal) -> None:
        """Export one producer completeness signal."""
        self._post("/v1/logs", encode_completeness_export(signal, self._source_handle))

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _post(self, path: str, payload: bytes) -> None:
        response = self._client.post(
            self._endpoint + path,
            content=payload,
            headers={
                "Content-Type": "application/x-protobuf",
                "x-sentinel-source-handle": self._source_handle,
            },
        )
        if response.status_code != 200:
            raise ExportError(response.status_code, response.content)


class OtlpSpanProcessor(SpanProcessor):
    """Exports each span when it ends. There is no batch timer and no wall clock."""

    def __init__(self, client: OtlpClient):
        self._client = client

    def on_end(self, span) -> None:
        self._client.export_span(span)

    def shutdown(self) -> None:
        self._client.close()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


def producer_completeness_signal(
    *,
    sequence_epoch: int,
    reported_at_ns: int,
    filter_epoch: int,
    last_emitted: Optional[int] = None,
    complete_through: Optional[int] = None,
):
    """Build an active ``ProducerCompletenessSignal`` on the unix clock.

    ``reported_at_ns`` is the occurrence the caller supplies. This function does
    not read a clock.
    """
    from sentinel.model.v1 import common_pb2

    signal = common_pb2.ProducerCompletenessSignal()
    signal.sequence_epoch = sequence_epoch
    if last_emitted is not None:
        signal.last_emitted = last_emitted
    if complete_through is not None:
        signal.complete_through = complete_through
    occurrence = _occurrence(reported_at_ns)
    signal.producer_reported_at.CopyFrom(occurrence)
    signal.acknowledged_filter_epoch = filter_epoch
    signal.activity = common_pb2.SourceActivityState.Value("SOURCE_ACTIVITY_STATE_ACTIVE")
    signal.activity_since.CopyFrom(occurrence)
    return signal


def _occurrence(nanoseconds: int):
    from sentinel.model.v1 import common_pb2

    occurrence = common_pb2.OccurrenceTime()
    occurrence.clock_domain_id = "unix"
    occurrence.nanoseconds.CopyFrom(from_big_int(nanoseconds))
    occurrence.uncertainty_nanoseconds = 0
    return occurrence
