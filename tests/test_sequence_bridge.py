"""The Probe tracer with a sequence allocator (#461), against a fake Sentinel.

Partial-success decoding, ``export_span_checked``, and slot marking from each
answer. The fake Sentinel is an in-process ``httpx.MockTransport``.
"""

from __future__ import annotations

import httpx
import pytest

from sentinel_probe_sdk.emission.otel_bridge import Options, new_probe_tracer
from sentinel_probe_sdk.emission.sequence import SequenceAllocator, SequenceError, Slot
from sentinel_probe_sdk.emission.span_to_event import SpanRejected, contract_attributes
from sentinel_probe_sdk.otlp.errors import ExportError
from sentinel_probe_sdk.otlp.export import ExportOptions
from sentinel_probe_sdk.otlp.partial_success import UndecodableResponse, rejected_spans

E = 1_794_000_000_000
_START = 1_700_000_000_000_000_000


def clock():
    return E * 1_000_000


@pytest.mark.parametrize(
    "body, expected",
    [
        ("", 0),
        ("0a020802", 2),
        ("48070a0208030a050801120178", 1),
    ],
)
def test_rejected_spans_decodes(body, expected):
    assert rejected_spans(bytes.fromhex(body)) == expected


@pytest.mark.parametrize("body", ["0a0508", "0a0b08ffffffffffffffffff01"])
def test_rejected_spans_refuses_an_undecodable_body(body):
    with pytest.raises(UndecodableResponse):
        rejected_spans(bytes.fromhex(body))


def sentinel(replies):
    """An httpx client whose trace exports get the next reply in turn."""
    received = []

    def handler(request: httpx.Request) -> httpx.Response:
        received.append(request)
        status, body = replies.pop(0) if replies else (200, "")
        return httpx.Response(status, content=bytes.fromhex(body))

    return httpx.Client(transport=httpx.MockTransport(handler)), received


def tracer_for(client, allocator, errors=None):
    export = ExportOptions(
        synchronous=True, on_error=None if errors is None else errors.append, max_attempts=1
    )
    return new_probe_tracer(
        Options(
            tracer_name="probe.test",
            endpoint="http://127.0.0.1:9",
            source_handle="sagashop-payment",
            http_client=client,
            sequence=allocator,
            export=export,
        )
    )


def host_attributes(event_id: str) -> dict:
    attributes = contract_attributes(
        event_id=event_id,
        sequence_epoch=0,
        sequence_number=0,
        schema_version="sagashop-contract-v1",
        acknowledged_filter_epoch=0,
        claimed_sensitivity="SENSITIVITY_INTERNAL",
    )
    del attributes["sentinel.sequence.epoch"]
    del attributes["sentinel.sequence.number"]
    return attributes


def start(tracer, event_id: str, extra=None):
    return tracer.tracer.start_span(
        "sagashop.payment.charge.completed",
        attributes={**host_attributes(event_id), **(extra or {})},
        start_time=_START,
    )


def test_export_span_checked_returns_the_rejected_count_and_raises_on_refusal():
    client, _ = sentinel([(200, "0a020801"), (200, ""), (409, ""), (200, "0a0508")])
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer = tracer_for(client, allocator)
    span = start(tracer, "charge-1")
    span.end(end_time=_START + 1)  # exported (and marked failed: one rejected)
    otlp = tracer.otlp
    assert otlp.export_span_checked(span) == 0
    with pytest.raises(ExportError):
        otlp.export_span_checked(span)
    with pytest.raises(UndecodableResponse):
        otlp.export_span_checked(span)


def test_the_slot_is_stamped_at_start_and_marked_exported_on_a_clean_200():
    client, received = sentinel([(200, "")])
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer = tracer_for(client, allocator)
    span = start(tracer, "charge-1")
    assert span.attributes["sentinel.sequence.epoch"] == E
    assert span.attributes["sentinel.sequence.number"] == 1
    assert allocator.declaration().complete_through == 0
    span.end(end_time=_START + 1)
    assert len(received) == 1
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.complete_through) == (1, 1)


def test_a_rejection_an_error_or_an_undecodable_answer_marks_failed():
    client, received = sentinel([(200, "0a020801"), (400, ""), (200, "0a0508"), (200, "")])
    allocator = SequenceAllocator(now_unix_ns=clock)
    errors = []
    tracer = tracer_for(client, allocator, errors)
    start(tracer, "charge-1").end(end_time=_START + 1)
    start(tracer, "charge-2").end(end_time=_START + 1)  # does not raise into the host
    assert any(isinstance(error, ExportError) for error in errors)
    start(tracer, "charge-3").end(end_time=_START + 1)
    start(tracer, "charge-4").end(end_time=_START + 1)
    assert len(received) == 4
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.complete_through) == (4, 0)
    for number in (1, 2, 3):
        allocator.mark_exported(Slot(E, number))  # FAILED, not lost
    assert allocator.declaration().complete_through == 4


def test_a_host_reserved_slot_is_left_alone_and_marked():
    client, _ = sentinel([(200, "")])
    allocator = SequenceAllocator(now_unix_ns=clock)
    reserved = allocator.allocate()
    tracer = tracer_for(client, allocator)
    start(
        tracer,
        "charge-1",
        {"sentinel.sequence.epoch": reserved.epoch, "sentinel.sequence.number": reserved.number},
    ).end(end_time=_START + 1)
    assert allocator.highest_allocated() == 1
    assert allocator.declaration().complete_through == 1


def test_a_client_side_refusal_marks_failed_and_posts_nothing():
    client, received = sentinel([])
    allocator = SequenceAllocator(now_unix_ns=clock)
    errors = []
    tracer = tracer_for(client, allocator, errors)
    attributes = host_attributes("charge-1")
    del attributes["sentinel.event.id"]
    span = tracer.tracer.start_span(
        "sagashop.payment.charge.completed", attributes=attributes, start_time=_START
    )
    span.end(end_time=_START + 1)  # does not raise into the host
    assert [type(error) for error in errors] == [SpanRejected]
    assert received == []
    assert allocator.declaration().complete_through == 0
    allocator.mark_exported(Slot(E, 1))
    assert allocator.declaration().complete_through == 1


def test_a_hook_entry_that_fails_after_the_attempt_is_still_counted():
    client, _ = sentinel([(200, "")])

    class Failing(SequenceAllocator):
        def allocate(self):
            raise SequenceError("sequence-overflow", "allocation failed")

    allocator = Failing(now_unix_ns=clock)
    tracer = tracer_for(client, allocator)
    with pytest.raises(SequenceError):
        tracer.emit(
            "sagashop.payment.charge.completed",
            event_id="charge-1",
            schema_version="sagashop-contract-v1",
            acknowledged_filter_epoch=0,
            start_time_unix_nano=_START,
        )
    declared = allocator.declaration()
    assert declared.attempted == 1 and declared.last_emitted == 0


def test_a_span_that_carries_its_own_slot_counts_no_attempt():
    client, _ = sentinel([(200, "")])
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer = tracer_for(client, allocator)
    reserved = allocator.allocate()
    start(
        tracer,
        "charge-1",
        {
            "sentinel.sequence.epoch": reserved.epoch,
            "sentinel.sequence.number": reserved.number,
        },
    ).end(end_time=_START + 1)
    assert allocator.declaration().attempted == 0


def test_emit_allocates_when_both_sequence_fields_are_omitted():
    client, _ = sentinel([(200, "")])
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer = tracer_for(client, allocator)
    span = tracer.emit(
        "sagashop.payment.charge.completed",
        event_id="charge-1",
        schema_version="sagashop-contract-v1",
        acknowledged_filter_epoch=0,
        start_time_unix_nano=_START,
    )
    assert span.attributes["sentinel.sequence.number"] == 1
    assert allocator.declaration().complete_through == 1
    with pytest.raises(ValueError):
        tracer.emit(
            "sagashop.payment.charge.completed",
            event_id="charge-2",
            sequence_epoch=E,
            schema_version="sagashop-contract-v1",
            acknowledged_filter_epoch=0,
            start_time_unix_nano=_START,
        )


def test_sequence_requires_an_endpoint():
    with pytest.raises(ValueError):
        new_probe_tracer(
            Options(tracer_name="probe.test", sequence=SequenceAllocator(now_unix_ns=clock))
        )
