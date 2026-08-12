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
    from opentelemetry.sdk import resources as _resources
    from opentelemetry.sdk import trace as _sdktrace

    try:
        from opentelemetry.semconv.resource import ResourceAttributes

        service_name_attr = ResourceAttributes.SERVICE_NAME
        schema_url = ResourceAttributes.SCHEMA_URL
    except ImportError:
        # Fallback for older/newer semconv layouts
        from opentelemetry.semconv._attributes import _OTEL_SERVICE_NAME as service_name_attr

        schema_url = "https://opentelemetry.io/schemas/1.43.0"

    # Clone rather than append in place: appending to a caller-owned list writes into the
    # caller's backing array whenever cap > len (Python lists don't have this issue, but
    # the clone mirrors the Go reference's defensive copy and makes the intent explicit).
    provider_options = list(options.provider_options)

    if options.service_name:
        # MERGE over the default resource rather than replacing it. NewWithAttributes on
        # its own would silently drop telemetry.sdk.* and anything the operator set through
        # OTEL_RESOURCE_ATTRIBUTES.
        merged, err = (
            _resources.Resource.merge(
                _resources.Resource.create({}),
                _resources.Resource.create({service_name_attr: options.service_name}, schema_url),
            )
            if False
            else (_merge_resource(service_name_attr, options.service_name, schema_url), None)
        )

        # Use the more robust merge path
        try:
            merged = _merge_resource(service_name_attr, options.service_name, schema_url)
        except Exception:
            # If merge fails, fall back to a resource with just service.name
            merged = _resources.Resource.create(
                {service_name_attr: options.service_name}, schema_url
            )

        provider_options.append(_sdktrace.TracerProvider(resource=merged))

    # Build the provider from the options. OTel Python's TracerProvider takes keyword
    # arguments, not a variadic option list like Go.
    kwargs: dict[str, Any] = {}
    for opt in provider_options:
        if isinstance(opt, _sdktrace.TracerProvider):
            # If a full TracerProvider was passed (e.g. from the merge path above), extract
            # its resource. We can't merge a provider into another provider.
            kwargs["resource"] = opt.resource
        elif hasattr(opt, "_resource"):
            kwargs["resource"] = opt.resource
        elif hasattr(opt, "resource") and not callable(opt.resource):
            kwargs["resource"] = opt.resource
        elif hasattr(opt, "on_start") or hasattr(opt, "on_end"):
            # Span processor: append rather than replace (TracerProvider supports only one
            # via kwargs, so add_span_processor is used below for multiple).
            pass
        elif hasattr(opt, "should_sample"):
            kwargs["sampler"] = opt
        else:
            # Unknown option type: try to extract a resource attribute.
            if hasattr(opt, "resource"):
                kwargs["resource"] = opt.resource

    provider = _sdktrace.TracerProvider(**kwargs)

    # Attach span processors that were in provider_options (OTel Python uses
    # add_span_processor for multiple processors, unlike Go's variadic option list).
    for opt in provider_options:
        if hasattr(opt, "on_start") or hasattr(opt, "on_end"):
            provider.add_span_processor(opt)
    tracer = provider.get_tracer(options.tracer_name)
    return ProbeTracer(tracer=tracer, provider=provider)


def _merge_resource(service_name_attr, service_name, schema_url):
    """Merge a service.name resource over the default resource, preserving telemetry.sdk.*

    Falls back to Resource.create with just service.name if the default resource merge
    is unavailable.
    """
    from opentelemetry.sdk import resources as _resources

    default = _resources.Resource.create({})
    service_resource = _resources.Resource.create({service_name_attr: service_name}, schema_url)
    # Resource.merge returns (resource, error) in some versions, just resource in others
    result = _resources.Resource.merge(default, service_resource)
    if isinstance(result, tuple):
        return result[0]
    return result
