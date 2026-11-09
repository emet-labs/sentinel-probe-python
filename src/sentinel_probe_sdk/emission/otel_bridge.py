"""otel_bridge — build the Probe's tracer provider and tracer.

Go analog of sdk/go/emission/tracer.go.

No exporter is configured, deliberately. ADR-0002 makes OTel an adapter rather than the
substrate, so the host owns export: it attaches an OTLP span processor to the provider.
The SDK never chooses where spans go.

The caller owns the returned provider's lifecycle and must call ``shutdown`` on it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, List


@dataclass
class Options:
    """Configure the Probe's tracer.

    Attributes:
        tracer_name: Identifies the instrumentation scope, e.g. the Probe's package path.
        service_name: Populates the resource's ``service.name``, MERGED over the default
            resource so ``telemetry.sdk.*`` and anything the operator set through
            ``OTEL_RESOURCE_ATTRIBUTES`` survive. Empty means no resource option is added
            at all, leaving OTel's default in place.
        provider_options: Appended to the TracerProvider construction, letting a host
            attach span processors, samplers, or its own resource. The list is cloned before
            use, so the caller's backing list is never written to.
    """

    tracer_name: str = ""
    service_name: str = ""
    provider_options: List[Any] = field(default_factory=list)


@dataclass
class ProbeTracer:
    """Bundles the tracer a Probe emits with, its provider, and the conversion into
    ProducerEvents."""

    tracer: Any = None
    provider: Any = None

    def to_event(self, conversion):
        """Convert an ended span into a ProducerEvent.

        Convenience wrapper over ``span_to_event``, mirroring the reference's
        ``ProbeTracer.toEvent``.
        """
        from sentinel_probe_sdk.emission.span_to_event import span_to_event

        return span_to_event(conversion)


def new_probe_tracer(options: Options) -> ProbeTracer:
    """Build a TracerProvider and a tracer for a Probe.

    No exporter is configured, deliberately. The caller owns the returned provider's
    lifecycle and must call ``shutdown`` on it.
    """
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider

    # Clone rather than append in place: the Go reference copies before appending a
    # resource option, and the clone keeps a caller-owned list unmodified.
    provider_options = list(options.provider_options)

    kwargs: dict[str, Any] = {}
    processors: List[Any] = []
    for opt in provider_options:
        if hasattr(opt, "on_start") or hasattr(opt, "on_end"):
            # Span processor: TracerProvider takes processors via add_span_processor, and
            # more than one is allowed. Checked before resource so a processor is not
            # mistaken for a resource carrier.
            processors.append(opt)
        elif hasattr(opt, "should_sample"):
            kwargs["sampler"] = opt
        elif isinstance(opt, Resource):
            kwargs["resource"] = opt
        elif hasattr(opt, "resource") and not callable(opt.resource):
            kwargs["resource"] = opt.resource

    if options.service_name:
        # MERGE over the default resource rather than replacing it. A resource that
        # carries only service.name drops telemetry.sdk.* and anything the operator set
        # through OTEL_RESOURCE_ATTRIBUTES. This overwrites a caller-supplied resource,
        # matching sdk/go/emission/tracer.go where WithResource is appended last.
        kwargs["resource"] = _merge_service_name(options.service_name)

    # One provider. No exporter is added; the host attaches export as a span processor.
    provider = TracerProvider(**kwargs)
    for processor in processors:
        provider.add_span_processor(processor)
    tracer = provider.get_tracer(options.tracer_name)
    return ProbeTracer(tracer=tracer, provider=provider)


def _merge_service_name(service_name: str):
    """Merge ``service.name`` over the SDK default resource.

    ``Resource.create({})`` is the resource ``TracerProvider`` builds when none is
    supplied, so ``telemetry.sdk.*`` and ``OTEL_RESOURCE_ATTRIBUTES`` are the base.
    The overlay is a bare ``Resource``, not ``Resource.create``: ``create`` detects
    again and may attach a schema URL, and ``Resource.merge`` then keeps the old
    resource — dropping ``service.name`` — when the two schema URLs differ.
    """
    from opentelemetry.sdk.resources import Resource

    default = Resource.create({})
    return default.merge(Resource({"service.name": service_name}))
