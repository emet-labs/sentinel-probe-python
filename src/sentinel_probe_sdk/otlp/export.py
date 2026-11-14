"""OTLP/HTTP protobuf export to Sentinel.

``POST /v1/traces`` carries ended spans. ``POST /v1/logs`` carries one
``ProducerCompletenessSignal``. Both send ``Content-Type: application/x-protobuf``
and ``x-sentinel-source-handle``. The Decide RPC is not called.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Optional

import httpx
from opentelemetry.sdk.trace import SpanProcessor

from sentinel_probe_sdk.int128 import from_big_int
from sentinel_probe_sdk.otlp.errors import ExportError
from sentinel_probe_sdk.otlp.partial_success import UndecodableResponse, rejected_spans
from sentinel_probe_sdk.otlp.wire import encode_completeness_export, encode_trace_export

if TYPE_CHECKING:
    from sentinel_probe_sdk.emission.sequence import SequenceAllocator, Slot

_LOG = logging.getLogger(__name__)
_SEQUENCE_EPOCH = "sentinel.sequence.epoch"
_SEQUENCE_NUMBER = "sentinel.sequence.number"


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

    def export_span_checked(self, span) -> int:
        """Export one ended span and return Sentinel's ``rejected_spans`` (#461).

        The export succeeded only when this returns 0. A refused span, a non-200
        answer, or an undecodable answer (``UndecodableResponse``) raises.
        """
        return rejected_spans(self._post("/v1/traces", encode_trace_export([span])))

    def export_completeness(self, signal) -> None:
        """Export one producer completeness signal."""
        self._post("/v1/logs", encode_completeness_export(signal, self._source_handle))

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _post(self, path: str, payload: bytes) -> bytes:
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
        return response.content


class OtlpSpanProcessor(SpanProcessor):
    """Exports each span when it ends. There is no batch timer and no wall clock.

    With a ``sequence`` allocator (#461), each span gets ``sentinel.sequence.epoch``
    and ``sentinel.sequence.number`` when it starts, unless it already carries
    both, and its slot is marked when it ends: exported only on HTTP 200 with zero
    rejected spans; failed on a rejection, an undecodable answer, a refused span or
    a failed post. Failures raise as they always have, except a rejection or an
    undecodable 200 answer, which is logged. Pass the sequence attributes at start
    or not at all: a slot stamped at start and then overwritten is never marked and
    holds its epoch open.
    """

    def __init__(self, client: OtlpClient, sequence: Optional[SequenceAllocator] = None):
        self._client = client
        self._sequence = sequence

    def on_start(self, span, parent_context=None) -> None:
        if self._sequence is None:
            return
        attributes = span.attributes or {}
        if _SEQUENCE_EPOCH in attributes and _SEQUENCE_NUMBER in attributes:
            return
        slot = self._sequence.allocate()
        span.set_attribute(_SEQUENCE_EPOCH, slot.epoch)
        span.set_attribute(_SEQUENCE_NUMBER, slot.number)

    def on_end(self, span) -> None:
        if self._sequence is None:
            self._client.export_span(span)
            return
        slot = _slot_of(span)
        try:
            rejected = self._client.export_span_checked(span)
        except UndecodableResponse as error:
            self._mark(slot, exported=False)
            _LOG.warning("Sentinel's answer to a trace export does not decode: %s", error)
            return
        except BaseException:
            self._mark(slot, exported=False)
            raise
        self._mark(slot, exported=rejected == 0)
        if rejected:
            _LOG.warning("Sentinel rejected %d span(s) of a trace export", rejected)

    def _mark(self, slot: Optional[Slot], *, exported: bool) -> None:
        if slot is None or self._sequence is None:
            return
        if exported:
            self._sequence.mark_exported(slot)
        else:
            self._sequence.mark_failed(slot)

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
    not read a clock. It sets ``activity_since`` to the report instant, so two
    reports are never a restatement; a periodic heartbeat uses
    ``sentinel_probe_sdk.otlp.heartbeat.build_completeness_signal``.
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


def _slot_of(span) -> Optional[Slot]:
    from sentinel_probe_sdk.emission.sequence import Slot

    attributes = span.attributes or {}
    epoch = attributes.get(_SEQUENCE_EPOCH)
    number = attributes.get(_SEQUENCE_NUMBER)
    if (
        isinstance(epoch, int)
        and isinstance(number, int)
        and not isinstance(epoch, bool)
        and not isinstance(number, bool)
        and epoch >= 0
        and number >= 0
    ):
        return Slot(epoch, number)
    return None
