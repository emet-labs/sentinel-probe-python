"""test_otel_bridge — mirrors the ProbeTracer tests in
sdk/go/emission/spantoevent_test.go (the tracer-specific tests).
"""

import contextlib

from sentinel_probe_sdk.emission.otel_bridge import Options, ProbeTracer, new_probe_tracer
from sentinel_probe_sdk.emission.span_to_event import SpanConversion, SpanToEvent


@contextlib.contextmanager
def _shutdown(tracer: ProbeTracer):
    try:
        yield tracer
    finally:
        tracer.provider.shutdown()


def _stub_span():
    """Return a minimal stub span for ToEvent comparison."""
    from tests.test_emission import SpanStub

    return SpanStub(name="x", attributes={"k": "v"})


def test_probe_tracer_returns_usable_tracer_and_provider():
    with _shutdown(
        new_probe_tracer(Options(tracer_name="probe.test", service_name="sagashop"))
    ) as tracer:
        assert tracer.tracer is not None
        assert tracer.provider is not None


def test_probe_tracer_to_event_matches_span_to_event():
    tracer = new_probe_tracer(Options(tracer_name="probe.test", service_name="sagashop"))
    with _shutdown(tracer):
        conversion = SpanConversion(
            span=_stub_span(),
            schema_version="sentinel.model.v1",
            event_id="evt-1",
        )
        via_method = tracer.to_event(conversion)
        via_func = SpanToEvent(conversion)
        assert via_method.kind == via_func.kind
        assert len(via_method.attributes) == len(via_func.attributes)


def test_probe_tracer_without_service_name():
    with _shutdown(new_probe_tracer(Options(tracer_name="probe.test"))) as tracer:
        assert tracer.tracer is not None


def test_probe_tracer_does_not_write_to_callers_option_list():
    shared = []  # caller-owned list
    with _shutdown(
        new_probe_tracer(
            Options(
                tracer_name="probe.test",
                service_name="sagashop-order",
                provider_options=shared,
            )
        )
    ):
        pass
    assert len(shared) == 0, "the caller's list must not be mutated"
