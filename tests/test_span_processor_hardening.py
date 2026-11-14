"""The span processor never fails the host, and it exports for real deployments.

Unattributed remote parents, the bounded asynchronous exporter with retries, the held
Event Filter on the span path, parent Event id propagation and the receiver bind address.
The fake Sentinel is an in-process ``httpx.MockTransport``.
"""

from __future__ import annotations

import threading
import time

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags
from sentinel.model.v1 import filter_pb2

from sentinel_probe_sdk import (
    PARENT_EVENT_ID_HEADER,
    ExportOptions,
    FilterStore,
    LogReceiver,
    extract_parent_event_id,
    inject_parent_event_id,
)
from sentinel_probe_sdk.emission.otel_bridge import Options, new_probe_tracer
from sentinel_probe_sdk.emission.sequence import SequenceAllocator, Slot
from sentinel_probe_sdk.emission.span_to_event import SpanRejected, contract_attributes
from sentinel_probe_sdk.otlp.errors import DuplicateEventId, ExportError
from sentinel_probe_sdk.otlp.export import (
    OtlpClient,
    OtlpSpanProcessor,
    RateLimitedLog,
    retry_delay_seconds,
)

E = 1_794_000_000_000
_START = 1_700_000_000_000_000_000
_KIND = "sagashop.payment.charge.completed"


def clock():
    return E * 1_000_000


class Sentinel:
    """A fake Sentinel: one scripted reply per request, every request kept."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.requests = []
        self.gate = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.gate is not None:
            self.gate.wait(timeout=5)
        self.requests.append(request)
        reply = self.replies.pop(0) if self.replies else 200
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, tuple):
            return httpx.Response(reply[0], content=reply[1])
        return httpx.Response(reply, content=b"")

    def client(self) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self))

    def spans(self):
        decoded = []
        for request in self.requests:
            export = trace_service_pb2.ExportTraceServiceRequest()
            export.ParseFromString(request.content)
            decoded.extend(export.resource_spans[0].scope_spans[0].spans)
        return decoded


def make(fake, allocator=None, **export):
    errors = []
    options = ExportOptions(on_error=errors.append, **export)
    tracer = new_probe_tracer(
        Options(
            tracer_name="probe.test",
            endpoint="http://127.0.0.1:9",
            source_handle="sagashop-payment",
            http_client=fake.client(),
            sequence=allocator,
            export=options,
        )
    )
    return tracer, errors


def attributes(event_id="charge-1", parent=None):
    stamped = contract_attributes(
        event_id=event_id,
        sequence_epoch=0,
        sequence_number=0,
        schema_version="sagashop-contract-v1",
        acknowledged_filter_epoch=0,
        claimed_sensitivity="SENSITIVITY_INTERNAL",
        parent_event_id=parent,
    )
    del stamped["sentinel.sequence.epoch"]
    del stamped["sentinel.sequence.number"]
    return stamped


def remote_parent_context():
    """A context whose current span is a REMOTE span, as an extracted ``traceparent`` gives."""
    remote = SpanContext(
        trace_id=0x0AF7651916CD43DD8448EB211C80319C,
        span_id=0xB7AD6B7169203331,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    return trace.set_span_in_context(NonRecordingSpan(remote))


def end(tracer, name=_KIND, event_id="charge-1", context=None, parent=None, extra=None):
    span = tracer.tracer.start_span(
        name,
        context=context,
        attributes={**attributes(event_id, parent), **(extra or {})},
        start_time=_START,
    )
    span.end(end_time=_START + 1)
    return span


def eventually(check, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return True
        time.sleep(0.01)
    return check()


# ---- 1. nothing raises out of the span end ----------------------------------------


@pytest.mark.parametrize("synchronous", [True, False])
@pytest.mark.parametrize(
    "reply",
    [httpx.ConnectError("refused"), (500, b"boom"), (200, bytes.fromhex("0a020801"))],
    ids=["transport", "http-500", "rejected"],
)
def test_a_failing_export_does_not_raise_out_of_the_span_end(synchronous, reply):
    fake = Sentinel(reply)
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(
        fake, allocator, synchronous=synchronous, max_attempts=1, failed_retry_interval_seconds=0
    )
    end(tracer)  # must not raise
    tracer.provider.force_flush()
    assert eventually(lambda: len(errors) == 1)
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.complete_through) == (1, 0)
    allocator.mark_exported(Slot(E, 1))  # FAILED, not lost
    assert allocator.declaration().complete_through == 1
    tracer.provider.shutdown()


def test_a_refused_span_marks_failed_and_posts_nothing_without_raising():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, synchronous=True)
    stamped = attributes()
    del stamped["sentinel.event.id"]
    tracer.tracer.start_span(_KIND, attributes=stamped, start_time=_START).end(end_time=_START + 1)
    assert [type(error) for error in errors] == [SpanRejected]
    assert fake.requests == []
    assert allocator.declaration().complete_through == 0


def test_a_raising_on_error_callback_does_not_break_the_span_end():
    fake = Sentinel((500, b"x"))
    processor = OtlpSpanProcessor(
        OtlpClient("http://127.0.0.1:9", "h", fake.client()),
        None,
        ExportOptions(synchronous=True, on_error=lambda error: 1 / 0, max_attempts=1),
    )
    tracer = new_probe_tracer(Options(tracer_name="t", provider_options=[processor]))
    end(tracer)


def test_the_error_log_is_rate_limited():
    lines = []

    class Logger:
        def warning(self, fmt, *args):
            lines.append(fmt % args)

    now = [0.0]
    log = RateLimitedLog("x", 60.0, now=lambda: now[0], logger=Logger())
    assert log("a") and not log("b") and not log("c")
    now[0] = 61.0
    assert log("d")
    assert lines == ["x: a", "x: d (2 similar suppressed)"]


def test_an_export_error_carries_the_response_body():
    error = ExportError(400, b"parent_span_id without sentinel.parent.event.id")
    assert error.status == 400
    assert "HTTP 400" in str(error)
    assert "parent_span_id without sentinel.parent.event.id" in str(error)
    assert len(str(ExportError(500, b"x" * 5000))) < 700


# ---- 2. unattributed remote parent -------------------------------------------------


def test_a_remote_parent_without_an_event_id_is_refused_by_default():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, synchronous=True)
    end(tracer, context=remote_parent_context())
    assert [type(error) for error in errors] == [SpanRejected]
    assert fake.requests == []
    assert allocator.declaration().complete_through == 0


def test_an_unattributed_remote_parent_is_exported_as_a_causal_root():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, synchronous=True, allow_unattributed_remote_parent=True)
    end(tracer, context=remote_parent_context())
    assert errors == []
    (span,) = fake.spans()
    assert span.parent_span_id == b""  # the periphery refuses a parent span id with no Event id
    assert span.trace_id.hex() == "0af7651916cd43dd8448eb211c80319c"
    assert "sentinel.parent.event.id" not in {item.key for item in span.attributes}
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.complete_through) == (1, 1)


def test_an_attributed_remote_parent_keeps_its_span_id_and_edge():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, synchronous=True, allow_unattributed_remote_parent=True)
    end(tracer, context=remote_parent_context(), parent="caller-event")
    assert errors == []
    (span,) = fake.spans()
    assert span.parent_span_id.hex() == "b7ad6b7169203331"
    assert "caller-event" in [
        item.value.string_value
        for item in span.attributes
        if item.key == "sentinel.parent.event.id"
    ]


def test_a_local_parent_without_an_event_id_is_still_refused():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, synchronous=True, allow_unattributed_remote_parent=True)
    parent = tracer.tracer.start_span(
        "parent", attributes=attributes("parent-1", None), start_time=_START
    )
    context = trace.set_span_in_context(parent)
    end(tracer, event_id="child-1", context=context)
    assert any(isinstance(error, SpanRejected) for error in errors)
    assert [s.name for s in fake.spans()] == []


# ---- 3. propagation helpers ----------------------------------------------------------


def test_inject_and_extract_round_trip_through_a_mapping():
    carrier = {"X-Sentinel-Parent-Event-Id": "old"}
    inject_parent_event_id(carrier, "shop-order:7:3")
    assert carrier == {PARENT_EVENT_ID_HEADER: "shop-order:7:3"}
    assert extract_parent_event_id({"X-SENTINEL-PARENT-EVENT-ID": "a:1:2"}) == "a:1:2"
    assert extract_parent_event_id(carrier) == "shop-order:7:3"


def test_message_headers_are_a_list_of_pairs():
    headers = [("other", b"1"), ("x-sentinel-parent-event-id", b"stale")]
    inject_parent_event_id(headers, "evt-9")
    assert headers == [("other", b"1"), (PARENT_EVENT_ID_HEADER, b"evt-9")]
    assert extract_parent_event_id(headers) == "evt-9"
    assert extract_parent_event_id([("X-Sentinel-Parent-Event-Id", b"evt-1")]) == "evt-1"


def test_tracestate_is_the_extract_fallback_and_the_header_wins():
    state = {"tracestate": "vendor=1, sentinel=shop-payment:3:4 ,other=x"}
    assert extract_parent_event_id(state) == "shop-payment:3:4"
    both = {**state, PARENT_EVENT_ID_HEADER: "from-header"}
    assert extract_parent_event_id(both) == "from-header"


@pytest.mark.parametrize(
    "carrier",
    [
        None,
        {},
        {"tracestate": "vendor=1"},
        {PARENT_EVENT_ID_HEADER: ""},
        {"tracestate": "sentinel="},
    ],
)
def test_extract_returns_none_when_no_event_id_is_named(carrier):
    assert extract_parent_event_id(carrier) is None


@pytest.mark.parametrize("bad", ["", "a\nb", "x" * 600])
def test_inject_refuses_an_event_id_that_is_not_a_header_value(bad):
    with pytest.raises(ValueError):
        inject_parent_event_id({}, bad)


# ---- 4. bounded async exporter, retries, flush --------------------------------------


def test_async_export_leaves_the_ending_thread_and_flush_drains():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator)
    for number in range(5):
        end(tracer, event_id=f"charge-{number}")
    assert tracer.provider.force_flush(10_000)
    assert len(fake.spans()) == 5
    assert allocator.declaration().complete_through == 5
    assert errors == []
    tracer.provider.shutdown()


def test_a_transport_error_is_retried_then_exported():
    fake = Sentinel(httpx.ConnectError("a"), httpx.ReadTimeout("b"), 200)
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0)
    end(tracer)
    assert eventually(lambda: allocator.declaration().complete_through == 1)
    assert len(fake.requests) == 3
    assert errors == []
    tracer.provider.shutdown()


def test_an_http_error_status_is_not_retried():
    fake = Sentinel((400, b"bad span"), 200)
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0, failed_retry_interval_seconds=0)
    end(tracer)
    assert eventually(lambda: len(errors) == 1)
    assert len(fake.requests) == 1
    assert isinstance(errors[0], ExportError) and "bad span" in str(errors[0])
    assert allocator.declaration().complete_through == 0
    tracer.provider.shutdown()


@pytest.mark.parametrize("status", [408, 425, 429, 500, 502, 503, 504])
def test_a_retryable_http_status_is_retried_then_exported(status):
    fake = Sentinel((status, b"later"), (status, b"later"), 200)
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0, failed_retry_interval_seconds=0)
    end(tracer)
    assert eventually(lambda: allocator.declaration().complete_through == 1)
    assert len(fake.requests) == 3
    assert errors == []
    tracer.provider.shutdown()


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 413, 422, 501])
def test_every_other_http_status_is_final(status):
    fake = Sentinel((status, b"no"), 200)
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0, failed_retry_interval_seconds=0)
    end(tracer)
    assert eventually(lambda: len(errors) == 1)
    assert len(fake.requests) == 1
    assert isinstance(errors[0], ExportError) and errors[0].status == status
    assert allocator.declaration().complete_through == 0
    tracer.provider.shutdown()


def test_a_retryable_status_that_outlasts_the_attempts_fails_the_slot_until_a_retry_exports_it():
    fake = Sentinel(*[(503, b"busy")] * 5)  # five attempts fail, then the deferred retry gets 200
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0, failed_retry_interval_seconds=0.05)
    end(tracer)
    assert eventually(lambda: len(errors) == 1)
    assert eventually(lambda: allocator.declaration().complete_through == 1)
    assert len(fake.requests) == 6
    tracer.provider.shutdown()


def test_the_defaults_are_the_standard_retry_policy():
    options = ExportOptions()
    assert (options.max_attempts, options.backoff_seconds, options.max_backoff_seconds) == (
        5,
        0.1,
        5.0,
    )


def test_the_retry_delay_is_exponential_with_jitter_and_capped():
    low, high = (lambda: 0.0), (lambda: 1.0)
    assert [retry_delay_seconds(n, 0.1, 5.0, jitter=high) for n in (1, 2, 3, 4)] == [
        pytest.approx(0.1),
        pytest.approx(0.2),
        pytest.approx(0.4),
        pytest.approx(0.8),
    ]
    assert retry_delay_seconds(2, 0.1, 5.0, jitter=low) == pytest.approx(0.1)
    assert retry_delay_seconds(30, 0.1, 5.0, jitter=high) == 5.0
    assert retry_delay_seconds(1, 0.1, 5.0, retry_after_seconds=2.0, jitter=high) == 2.0
    assert retry_delay_seconds(1, 0.1, 5.0, retry_after_seconds=3600.0, jitter=high) == 5.0
    assert retry_delay_seconds(1, 0.1, 5.0, retry_after_seconds=0.0, jitter=high) == pytest.approx(
        0.1
    )


class _RetryAfterSentinel(Sentinel):
    def __call__(self, request):
        self.requests.append(request)
        if len(self.requests) == 1:
            return httpx.Response(self.status, headers={"Retry-After": self.header}, content=b"")
        return httpx.Response(200, content=b"")


@pytest.mark.parametrize(
    ("status", "header", "expected"),
    [(429, "2", 2.0), (503, "3600", 5.0), (500, "4", None)],
)
def test_retry_after_is_honored_on_429_and_503_and_capped(monkeypatch, status, header, expected):
    waits = []
    monkeypatch.setattr(
        OtlpSpanProcessor, "_sleep", lambda self, seconds: waits.append(seconds) or True
    )
    fake = _RetryAfterSentinel()
    fake.status, fake.header = status, header
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, synchronous=True, failed_retry_interval_seconds=0)
    end(tracer)
    assert errors == [] and allocator.declaration().complete_through == 1
    assert len(waits) == 1
    if expected is None:
        assert waits[0] <= 0.1  # a 500 ignores Retry-After: plain backoff
    else:
        assert waits[0] == expected
    tracer.provider.shutdown()


def test_an_http_date_retry_after_is_parsed():
    from sentinel_probe_sdk.otlp.export import _retry_after_seconds

    assert _retry_after_seconds(429, "Wed, 21 Oct 2015 07:28:00 GMT") == 0.0
    assert _retry_after_seconds(429, "garbage") is None
    assert _retry_after_seconds(503, None) is None


def _refusal(message: str) -> bytes:
    response = trace_service_pb2.ExportTraceServiceResponse()
    response.partial_success.rejected_spans = 1
    response.partial_success.error_message = message
    return response.SerializeToString()


@pytest.mark.parametrize("kind", ["evidence_conflict", "identity_conflict"])
def test_a_refused_duplicate_event_id_keeps_the_slot_failed_and_is_not_retried(kind):
    refusal = (200, _refusal(f"append_events conflicted: {kind}"))
    fake = Sentinel(200, refusal, 200)
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0, failed_retry_interval_seconds=0.05)
    end(tracer, event_id="charge-1")
    assert tracer.provider.force_flush(10_000)
    end(tracer, event_id="charge-1")  # slot 2: the same Event id again, refused
    end(tracer, event_id="charge-2")  # slot 3
    assert tracer.provider.force_flush(10_000)
    assert len(errors) == 1 and isinstance(errors[0], DuplicateEventId)
    assert errors[0].reason == "duplicate-event-id"
    declaration = allocator.declaration()
    # Slots 1 and 3 exported, slot 2 FAILED: complete_through stops at 1.
    assert (declaration.last_emitted, declaration.complete_through) == (3, 1)
    time.sleep(0.3)  # longer than the failed-retry interval: no retry loop for the refusal
    assert len(fake.requests) == 3
    assert allocator.declaration().complete_through == 1
    tracer.provider.shutdown()


def test_slot_conflict_also_stays_failed_as_a_plain_rejection():
    fake = Sentinel((200, _refusal("append_events conflicted: slot_conflict")))
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, backoff_seconds=0, failed_retry_interval_seconds=0)
    end(tracer)
    assert tracer.provider.force_flush(10_000)
    assert len(errors) == 1 and not isinstance(errors[0], DuplicateEventId)
    assert allocator.declaration().complete_through == 0
    assert len(fake.requests) == 1
    tracer.provider.shutdown()


def test_after_n_attempts_the_slot_is_failed_and_a_later_retry_exports_it():
    down = [httpx.ConnectError("down")] * 3
    fake = Sentinel(*down)  # three attempts fail, the deferred retry then gets 200
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(
        fake,
        allocator,
        max_attempts=3,
        backoff_seconds=0,
        failed_retry_interval_seconds=0.05,
    )
    end(tracer)
    assert eventually(lambda: len(errors) == 1)
    assert eventually(lambda: allocator.declaration().complete_through == 1)
    assert len(fake.requests) == 4
    tracer.provider.shutdown()


def test_a_full_queue_drops_the_event_and_fails_its_slot():
    fake = Sentinel()
    fake.gate = threading.Event()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, errors = make(fake, allocator, queue_size=1)
    try:
        for number in range(4):  # 1 in flight at the gate, 1 queued, the rest overflow
            end(tracer, event_id=f"charge-{number}")
        assert eventually(lambda: len(errors) >= 1)
        assert all("queue is full" in str(error) for error in errors)
        failed = len(errors)
    finally:
        fake.gate.set()
    tracer.provider.force_flush()
    declared = allocator.declaration()
    assert declared.last_emitted == 4
    assert declared.complete_through < 4  # a dropped Event is missing evidence, never a pass
    assert failed >= 1
    tracer.provider.shutdown()


def test_shutdown_flushes_before_the_final_signal_and_closes_the_client():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    tracer, _ = make(fake, allocator)
    for number in range(3):
        end(tracer, event_id=f"charge-{number}")
    tracer.provider.shutdown()  # no explicit flush
    assert len(fake.spans()) == 3
    assert allocator.declaration().complete_through == 3
    end(tracer, event_id="late")  # after shutdown: no raise (OTel ignores it)


def test_spans_still_queued_when_the_drain_times_out_are_failed():
    fake = Sentinel()
    fake.gate = threading.Event()
    allocator = SequenceAllocator(now_unix_ns=clock)
    errors = []
    processor = OtlpSpanProcessor(
        OtlpClient("http://127.0.0.1:9", "h", fake.client()),
        allocator,
        ExportOptions(on_error=errors.append, flush_timeout_seconds=0.05, queue_size=8),
    )
    tracer = new_probe_tracer(Options(tracer_name="t", provider_options=[processor]))
    for number in range(3):
        end(tracer, event_id=f"charge-{number}")
    threading.Timer(0.3, fake.gate.set).start()
    processor.shutdown()
    assert allocator.declaration().complete_through < 3
    assert any("shut down" in str(error) for error in errors)


# ---- 5. a held Event Filter on the span path ------------------------------------------


def event_filter(*kinds, epoch=6):
    held = filter_pb2.EventFilter()
    held.epoch = epoch
    spec = filter_pb2.SpecificationFilter(specification_id="s", specification_version="1")
    spec.event_match.event_kinds.extend(kinds)
    spec.event_match.delivery_mode = filter_pb2.DeliveryMode.Value("DELIVERY_MODE_SHIP_ASYNC")
    held.specifications.append(spec)
    return held


def test_an_event_no_specification_selects_is_not_exported_and_is_marked_filtered():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    store = FilterStore(event_filter("sagashop.order.created"))
    tracer, errors = make(fake, allocator, synchronous=True, filter_store=store)
    end(tracer)
    assert fake.requests == [] and errors == []
    declared = allocator.declaration()
    assert [(r.first, r.last, r.filter_epoch) for r in declared.filtered] == [(1, 1, 6)]
    assert declared.complete_through == 0  # a FILTERED slot blocks until #542


def test_a_selected_event_is_exported_and_an_empty_store_exports_everything():
    fake = Sentinel()
    allocator = SequenceAllocator(now_unix_ns=clock)
    store = FilterStore()
    tracer, _ = make(fake, allocator, synchronous=True, filter_store=store)
    end(tracer, event_id="a")  # no filter held yet
    store.set(event_filter(_KIND))
    end(tracer, event_id="b")  # selected
    assert len(fake.spans()) == 2
    assert allocator.declaration().complete_through == 2


# ---- 6. the receiver bind address ------------------------------------------------------


def test_the_receiver_binds_loopback_by_default():
    receiver = LogReceiver()
    try:
        assert receiver.address[0] == "127.0.0.1"
        assert receiver.url.startswith("http://127.0.0.1:")
    finally:
        receiver.close()


def test_the_receiver_can_bind_every_interface_on_a_chosen_port():
    probe = LogReceiver()
    port = probe.address[1]
    probe.close()
    receiver = LogReceiver(host="0.0.0.0", port=port).start()
    try:
        assert receiver.address == ("0.0.0.0", port)
        assert receiver.url == f"http://127.0.0.1:{port}/v1/logs"
        response = httpx.post(
            receiver.url, content=b"", headers={"Content-Type": "application/x-protobuf"}
        )
        assert response.status_code == 200
    finally:
        receiver.close()


def test_the_receiver_refuses_a_bad_port():
    with pytest.raises(ValueError):
        LogReceiver(port=70000)


def test_the_probe_client_exposes_its_filter_store_for_the_exporter():
    from sentinel_probe_sdk import Config, ProbeClient

    client = ProbeClient(Config(source_handle="h"), None)
    assert client.filter_store.get() is None
    client.set_filter(event_filter("x"))
    assert client.filter_store.get() is not None
    assert client.filter_store.epoch() == 6
