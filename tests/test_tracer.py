"""test_tracer — service.name is merged over the SDK default resource.

Mirrors the resource half of sdk/go/emission/spantoevent_test.go
(TestProbeTracerServiceNameMergesOverTheDefaultResource). The provider is built
through new_probe_tracer and the assertions read its resource attributes.
"""

from __future__ import annotations

import contextlib

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import SpanProcessor, TracerProvider

from sentinel_probe_sdk.emission.otel_bridge import Options, ProbeTracer, new_probe_tracer

_SDK_ATTRIBUTES = (
    "telemetry.sdk.name",
    "telemetry.sdk.language",
    "telemetry.sdk.version",
)


class _RecordingProcessor(SpanProcessor):
    """Records ended spans. Subclassing SpanProcessor supplies ``_on_ending``."""

    def __init__(self) -> None:
        self.ended: list = []

    def on_end(self, span) -> None:
        self.ended.append(span)


@contextlib.contextmanager
def _shutdown(tracer: ProbeTracer):
    try:
        yield tracer
    finally:
        tracer.provider.shutdown()


def _processor_list(provider):
    return provider._active_span_processor._span_processors


def test_service_name_merges_over_the_default_resource(monkeypatch):
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=prod")
    default = Resource.create({})
    recorder = _RecordingProcessor()

    with _shutdown(
        new_probe_tracer(
            Options(
                tracer_name="probe.test",
                service_name="sagashop-order",
                provider_options=[recorder],
            )
        )
    ) as tracer:
        assert _processor_list(tracer.provider) == (recorder,)

        with tracer.tracer.start_as_current_span("order.charge"):
            pass
        assert len(recorder.ended) == 1

        attributes = dict(tracer.provider.resource.attributes)
        assert attributes["service.name"] == "sagashop-order"
        for key in _SDK_ATTRIBUTES:
            assert attributes[key] == default.attributes[key]
        assert attributes["deployment.environment"] == "prod"
        for key, value in default.attributes.items():
            if key == "service.name":
                continue
            assert attributes[key] == value
        assert tracer.provider.resource.schema_url == default.schema_url
        assert recorder.ended[0].resource.attributes["service.name"] == "sagashop-order"


def test_empty_service_name_leaves_the_sdk_default_resource():
    baseline = TracerProvider()
    try:
        with _shutdown(
            new_probe_tracer(Options(tracer_name="probe.test", service_name=""))
        ) as tracer:
            assert tracer.provider.resource == baseline.resource
            assert _processor_list(tracer.provider) == ()
    finally:
        baseline.shutdown()
