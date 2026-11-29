"""OTLP/HTTP trace export stamps the #398 attributes and the source header."""

from __future__ import annotations

import httpx
import pytest
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2

from sentinel_probe_sdk.emission.otel_bridge import Options, new_probe_tracer
from sentinel_probe_sdk.emission.span_to_event import event_from_ended_span

_START = 1_700_000_000_000_000_000


class _Link:
    def __init__(self, proto):
        self.context = None
        self.attributes = [
            (item.key, _python(item.value))
            for item in proto.attributes
            if _python(item.value) is not None
        ]
        self.dropped_attributes_count = proto.dropped_attributes_count


class _Ended:
    """Adapter so event_from_ended_span can read an encoded OTLP span."""

    def __init__(self, proto):
        self.name = proto.name
        self.start_time = proto.start_time_unix_nano
        self.end_time = proto.end_time_unix_nano
        self.attributes = [
            (item.key, _python(item.value))
            for item in proto.attributes
            if _python(item.value) is not None
        ]
        self.parent = None
        self.links = [_Link(link) for link in proto.links]
        self.events = []


def _python(value):
    which = value.WhichOneof("value")
    if which == "string_value":
        return value.string_value
    if which == "int_value":
        return value.int_value
    if which == "bool_value":
        return value.bool_value
    if which == "array_value":
        return [_python(item) for item in value.array_value.values]
    return None


def test_export_posts_protobuf_traces_with_the_source_handle():
    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, content=b"")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    tracer = new_probe_tracer(
        Options(
            tracer_name="probe.test",
            service_name="sagashop-order",
            endpoint="http://127.0.0.1:9",
            source_handle="sagashop-order",
            http_client=client,
        )
    )
    try:
        tracer.emit(
            "sagashop.order.ship.requested",
            event_id="01f0c0ffee-ship",
            sequence_epoch=7,
            sequence_number=2,
            schema_version="sagashop-contract-v1",
            acknowledged_filter_epoch=4,
            start_time_unix_nano=_START,
            end_time_unix_nano=_START + 5_000_000,
            parent_event_id="01f0c0ffee-charge",
            attributes={"sagashop.order.id": "order-1001"},
            links=["01f0c0ffee-other"],
        )
    finally:
        tracer.provider.shutdown()

    assert len(captured) == 1
    request = captured[0]
    assert request.url.path == "/v1/traces"
    assert request.headers["content-type"] == "application/x-protobuf"
    assert request.headers["x-sentinel-source-handle"] == "sagashop-order"
    export = trace_service_pb2.ExportTraceServiceRequest()
    export.ParseFromString(request.content)
    span = export.resource_spans[0].scope_spans[0].spans[0]
    event = event_from_ended_span(_Ended(span))
    assert event.id == "01f0c0ffee-ship"
    assert event.kind == "sagashop.order.ship.requested"
    assert "01f0c0ffee-charge" in event.causal_predecessor_ids
    assert "01f0c0ffee-other" in event.causal_predecessor_ids
    assert event.sequence.epoch == 7
    assert event.sequence.sequence == 2
    assert event.acknowledged_filter_epoch == 4
    assert event.schema_version == "sagashop-contract-v1"


def test_missing_link_event_id_is_not_exported():
    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, content=b"")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    tracer = new_probe_tracer(
        Options(
            tracer_name="probe.test",
            service_name="sagashop-order",
            endpoint="http://127.0.0.1:9",
            source_handle="sagashop-order",
            http_client=client,
        )
    )
    try:
        from opentelemetry.trace import Link

        from sentinel_probe_sdk.emission.otel_bridge import _span_context_for
        from sentinel_probe_sdk.emission.span_to_event import contract_attributes

        span = tracer.tracer.start_span(
            "sagashop.order.ship.requested",
            attributes=contract_attributes(
                event_id="01f0c0ffee-ship",
                sequence_epoch=7,
                sequence_number=2,
                schema_version="sagashop-contract-v1",
                acknowledged_filter_epoch=4,
                claimed_sensitivity="SENSITIVITY_INTERNAL",
            ),
            links=[Link(context=_span_context_for("missing"))],
            start_time=_START,
        )
        span.end(end_time=_START + 1)  # never raises into the host
    finally:
        tracer.provider.shutdown()
    assert captured == []


# The bearer-token table every Probe SDK shares (#705).
_REFUSED_BEARER_TOKENS = ["", "  ", "two words", "a=b", "===", "tok\r\nx-evil: 1"]


def _export_span_and_completeness(bearer_token):
    from sentinel_probe_sdk.otlp.export import producer_completeness_signal

    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, content=b"")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    tracer = new_probe_tracer(
        Options(
            tracer_name="probe.test",
            endpoint="http://127.0.0.1:9",
            source_handle="sagashop-order",
            http_client=client,
            bearer_token=bearer_token,
        )
    )
    try:
        tracer.emit(
            "sagashop.order.ship.requested",
            event_id="01f0c0ffee-ship",
            sequence_epoch=7,
            sequence_number=2,
            schema_version="sagashop-contract-v1",
            acknowledged_filter_epoch=4,
            start_time_unix_nano=_START,
            end_time_unix_nano=_START + 5_000_000,
        )
    finally:
        tracer.provider.shutdown()
    tracer.otlp.export_completeness(
        producer_completeness_signal(
            sequence_epoch=7, reported_at_ns=_START, filter_epoch=4, last_emitted=2
        )
    )
    return captured


def test_no_bearer_token_sends_no_authorization():
    captured = _export_span_and_completeness(None)
    assert [request.url.path for request in captured] == ["/v1/traces", "/v1/logs"]
    assert all("authorization" not in request.headers for request in captured)


def test_bearer_token_reaches_traces_and_completeness():
    captured = _export_span_and_completeness(" probe-token ")
    assert [request.url.path for request in captured] == ["/v1/traces", "/v1/logs"]
    for request in captured:
        assert request.headers["authorization"] == "Bearer probe-token"
        assert request.headers["x-sentinel-source-handle"] == "sagashop-order"


def test_bearer_token_accepts_every_b64token_character():
    from sentinel_probe_sdk.otlp.export import OtlpClient, producer_completeness_signal

    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, content=b"")

    client = OtlpClient(
        "http://127.0.0.1:9",
        "sagashop-order",
        httpx.Client(transport=httpx.MockTransport(handler)),
        bearer_token="a-b.c_d~e+f/g==",
    )
    client.export_completeness(
        producer_completeness_signal(sequence_epoch=7, reported_at_ns=_START, filter_epoch=4)
    )
    assert captured[0].headers["authorization"] == "Bearer a-b.c_d~e+f/g=="


def test_invalid_bearer_tokens_are_refused_without_echoing_them():
    from sentinel_probe_sdk.otlp.export import OtlpClient

    for token in _REFUSED_BEARER_TOKENS:
        with pytest.raises(ValueError) as direct:
            OtlpClient("http://127.0.0.1:9", "sagashop-order", bearer_token=token)
        with pytest.raises(ValueError) as tracer:
            new_probe_tracer(
                Options(
                    tracer_name="probe.test",
                    endpoint="http://127.0.0.1:9",
                    source_handle="sagashop-order",
                    bearer_token=token,
                )
            )
        for raised in (direct, tracer):
            message = str(raised.value)
            assert message.startswith("bearer token must")
            if token.strip():
                assert token.strip() not in message


def test_bearer_token_is_not_in_the_options_repr():
    assert "probe-token" not in repr(Options(bearer_token="probe-token"))
