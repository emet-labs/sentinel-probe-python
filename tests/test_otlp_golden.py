"""Golden OTLP exports in testdata/otlp.

The files are the decoder's fixtures. This test reads them and does not edit the
Probe conformance manifest.
"""

from __future__ import annotations

from pathlib import Path

from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.emission.span_to_event import event_from_ended_span
from sentinel_probe_sdk.int128 import to_big_int
from sentinel_probe_sdk.otlp.export import producer_completeness_signal
from sentinel_probe_sdk.otlp.wire import (
    COMPLETENESS_TYPE,
    SOURCE_HANDLE,
    decode_return_logs,
    encode_completeness_export,
)

_ROOT = Path(__file__).resolve().parents[3]
_GOLDEN = _ROOT / "testdata" / "otlp"
_WHEN = 1_700_000_000_000_000_000


class _Context:
    def __init__(self, span_id: bytes, trace_id: bytes):
        self.span_id = span_id
        self.trace_id = trace_id

    @property
    def is_valid(self) -> bool:
        return any(self.span_id) and any(self.trace_id)


class _Link:
    def __init__(self, proto):
        self.context = _Context(proto.span_id, proto.trace_id)
        self.attributes = _pairs(proto.attributes)
        self.dropped_attributes_count = proto.dropped_attributes_count


class _Span:
    def __init__(self, proto):
        self.name = proto.name
        self.start_time = proto.start_time_unix_nano
        self.end_time = proto.end_time_unix_nano
        self.attributes = _pairs(proto.attributes)
        self.parent = (
            _Context(proto.parent_span_id, b"\x11" * 16) if any(proto.parent_span_id) else None
        )
        self.links = [_Link(link) for link in proto.links]
        self.events = list(proto.events)
        self.dropped_attributes_count = proto.dropped_attributes_count
        self.dropped_links_count = proto.dropped_links_count
        self.dropped_events_count = proto.dropped_events_count


def _pairs(attributes):
    return [(item.key, _python(item.value)) for item in attributes]


def _python(value):
    which = value.WhichOneof("value")
    if which == "string_value":
        return value.string_value
    if which == "int_value":
        return value.int_value
    if which == "bool_value":
        return value.bool_value
    if which == "double_value":
        return value.double_value
    if which == "bytes_value":
        return value.bytes_value
    if which == "array_value":
        return [_python(item) for item in value.array_value.values]
    return None


def _string_attr(record, key):
    for attribute in record.attributes:
        if attribute.key == key and attribute.value.WhichOneof("value") == "string_value":
            return attribute.value.string_value
    return None


def test_charge_ship_golden_matches_span_to_event():
    request = trace_service_pb2.ExportTraceServiceRequest()
    request.ParseFromString((_GOLDEN / "charge-ship.bin").read_bytes())
    spans = [
        span
        for resource in request.resource_spans
        for scope in resource.scope_spans
        for span in scope.spans
    ]
    events = [event_from_ended_span(_Span(span)) for span in spans]
    assert [event.kind for event in events] == [
        "sagashop.payment.charge.completed",
        "sagashop.order.ship.requested",
    ]
    assert events[0].id == "01f0c0ffee-charge"
    assert list(events[0].causal_predecessor_ids) == []
    assert events[1].id == "01f0c0ffee-ship"
    assert list(events[1].causal_predecessor_ids) == ["01f0c0ffee-charge"]
    for event, sequence in zip(events, (1, 2)):
        assert event.schema_version == "sagashop-contract-v1"
        assert event.sequence.epoch == 7
        assert event.sequence.sequence == sequence
        assert event.acknowledged_filter_epoch == 4
        assert event.claimed_sensitivity == common_pb2.Sensitivity.Value("SENSITIVITY_INTERNAL")
        assert event.occurrence_time.clock_domain_id == "unix"
        assert event.occurrence_time.uncertainty_nanoseconds == 0
    assert _domain(events[0], "sagashop.payment.status") == "success"
    assert _domain(events[0], "sagashop.order.id") == "order-1001"
    assert _domain(events[1], "sagashop.order.id") == "order-1001"


def test_completeness_golden_and_encoder_agree():
    request = logs_service_pb2.ExportLogsServiceRequest()
    request.ParseFromString((_GOLDEN / "completeness-order.bin").read_bytes())
    records = [
        record
        for resource in request.resource_logs
        for scope in resource.scope_logs
        for record in scope.log_records
    ]
    assert len(records) == 1
    record = records[0]
    assert _string_attr(record, "sentinel.payload.type") == COMPLETENESS_TYPE
    assert _string_attr(record, SOURCE_HANDLE) == "sagashop-order"
    assert _string_attr(record, "sentinel.request_id") is None
    assert record.body.WhichOneof("value") == "bytes_value"
    golden = common_pb2.ProducerCompletenessSignal()
    golden.ParseFromString(record.body.bytes_value)
    encoded = producer_completeness_signal(
        sequence_epoch=golden.sequence_epoch,
        reported_at_ns=to_big_int(golden.producer_reported_at.nanoseconds),
        filter_epoch=golden.acknowledged_filter_epoch,
        last_emitted=golden.last_emitted,
        complete_through=golden.complete_through,
    )
    again = common_pb2.ProducerCompletenessSignal()
    again.ParseFromString(encoded.SerializeToString())
    assert again.SerializeToString() == golden.SerializeToString()
    export = logs_service_pb2.ExportLogsServiceRequest()
    export.ParseFromString(encode_completeness_export(encoded, "sagashop-order"))
    exported = export.resource_logs[0].scope_logs[0].log_records[0]
    assert _string_attr(exported, "sentinel.payload.type") == COMPLETENESS_TYPE
    assert _string_attr(exported, SOURCE_HANDLE) == "sagashop-order"
    assert exported.body.bytes_value == golden.SerializeToString()


def test_return_goldens_decode():
    verdicts = decode_return_logs((_GOLDEN / "verdict.bin").read_bytes())
    filters = decode_return_logs((_GOLDEN / "event-filter.bin").read_bytes())
    decisions = decode_return_logs((_GOLDEN / "decide-response.bin").read_bytes())
    assert len(verdicts) == 1
    assert verdicts[0].payload_type == "sentinel.model.v1.Verdict"
    assert verdicts[0].message.id
    assert len(filters) == 1
    assert filters[0].payload_type == "sentinel.model.v1.EventFilter"
    assert len(decisions) == 1
    assert decisions[0].payload_type == "sentinel.probe.v1.DecideResponse"
    from sentinel.probe.v1 import decision_pb2

    assert decisions[0].message.action != decision_pb2.DecisionAction.Value(
        "DECISION_ACTION_UNSPECIFIED"
    )


def _domain(event, key):
    for entry in event.attributes:
        if entry.key == key:
            return entry.value.string_value
    raise AssertionError(key)
