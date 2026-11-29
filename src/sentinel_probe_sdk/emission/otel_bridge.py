"""otel_bridge — build the Probe's tracer provider and tracer.

Go analog of sdk/go/emission/tracer.go.

When ``endpoint`` and ``source_handle`` are set, the provider exports OTLP/HTTP
protobuf to ``{endpoint}/v1/traces`` with ``x-sentinel-source-handle``. That is the
Probe wire: the ADR-0002 limit on OTel talk-back is excepted for this client, so
the SDK does choose where those spans go. Caller span processors are still
attached, ahead of the exporter. An empty endpoint adds no exporter.

``service.name`` is merged over the SDK default resource, so ``telemetry.sdk.*``
survives. The caller owns the returned provider's lifecycle and must call
``shutdown`` on it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, List, Optional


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
        endpoint: Sentinel base URL. Empty means this client does not export.
        source_handle: Value of ``x-sentinel-source-handle``. Required when ``endpoint``
            is set.
        bearer_token: Client credential this Probe presents as ``Authorization: Bearer``
            when Sentinel requires API authentication (``SENTINEL_API_TOKENS_FILE``,
            #457). Omit it for a loopback Sentinel without a token file. A blank or
            non-``b64token`` value is refused at construction. Requires ``endpoint``;
            never shown in ``repr``.
        http_client: Optional ``httpx.Client``. The caller keeps ownership of it.
        sequence: Optional ``SequenceAllocator`` for this source (#461). The exporter
            stamps each span's slot when it starts, unless the span carries both
            sequence attributes, and marks the slot from Sentinel's answer. Requires
            ``endpoint``.
        export: Optional ``sentinel_probe_sdk.otlp.export.ExportOptions``: the unattributed
            remote parent option, the held Event Filter, the ``on_error`` callback and the
            async exporter's queue, retry and flush policy. The default is the bounded
            asynchronous exporter, which never raises into the host.
    """

    tracer_name: str = ""
    service_name: str = ""
    provider_options: List[Any] = field(default_factory=list)
    endpoint: str = ""
    source_handle: str = ""
    http_client: Any = None
    sequence: Any = None
    export: Any = None
    bearer_token: Optional[str] = field(default=None, repr=False)


@dataclass
class ProbeTracer:
    """Bundles the tracer a Probe emits with, its provider, and the conversion into
    ProducerEvents."""

    tracer: Any = None
    provider: Any = None
    otlp: Any = None
    sequence: Any = None

    def emit(
        self,
        name: str,
        *,
        event_id: str,
        sequence_epoch: Optional[int] = None,
        sequence_number: Optional[int] = None,
        schema_version: str,
        acknowledged_filter_epoch: int,
        start_time_unix_nano: int,
        end_time_unix_nano: Optional[int] = None,
        attributes: Optional[dict] = None,
        parent_event_id: Optional[str] = None,
        claimed_sensitivity: str = "SENSITIVITY_INTERNAL",
        claimed_capabilities: Optional[List[str]] = None,
        links: Optional[List[str]] = None,
    ):
        """Start and end one producer span, then export it if an endpoint is set.

        ``start_time_unix_nano`` is the occurrence time. This method does not read
        a clock. A missing causal id on a link refuses the span before it is posted.
        With a configured ``sequence``, omit both ``sequence_epoch`` and
        ``sequence_number`` and the allocator assigns the slot.
        """
        from opentelemetry.trace import Link

        from sentinel_probe_sdk.emission.span_to_event import (
            AttributeEventID,
            contract_attributes,
        )

        if sequence_epoch is None and sequence_number is None:
            if self.sequence is None:
                raise ValueError("sequence_epoch and sequence_number need a configured sequence")
            # C1: first call of the hook entry, before any slot exists.
            self.sequence.note_attempt()
            slot = self.sequence.allocate()
            sequence_epoch, sequence_number = slot.epoch, slot.number
        elif sequence_epoch is None or sequence_number is None:
            raise ValueError("pass both sequence_epoch and sequence_number, or neither")
        stamped = contract_attributes(
            event_id=event_id,
            sequence_epoch=sequence_epoch,
            sequence_number=sequence_number,
            schema_version=schema_version,
            acknowledged_filter_epoch=acknowledged_filter_epoch,
            claimed_sensitivity=claimed_sensitivity,
            claimed_capabilities=claimed_capabilities,
            parent_event_id=parent_event_id,
            domain=attributes,
        )
        otel_links = []
        for link_id in links or []:
            otel_links.append(
                Link(
                    context=_span_context_for(link_id),
                    attributes={AttributeEventID: link_id},
                )
            )
        span = self.tracer.start_span(
            name,
            attributes=stamped,
            links=otel_links,
            start_time=start_time_unix_nano,
        )
        end = start_time_unix_nano + 1 if end_time_unix_nano is None else end_time_unix_nano
        span.end(end_time=end)
        return span

    def to_event(self, conversion):
        """Convert an ended span into a ProducerEvent.

        Convenience wrapper over ``span_to_event``, mirroring the reference's
        ``ProbeTracer.toEvent``.
        """
        from sentinel_probe_sdk.emission.span_to_event import span_to_event

        return span_to_event(conversion)


def new_probe_tracer(options: Options) -> ProbeTracer:
    """Build a TracerProvider and a tracer for a Probe.

    An empty ``endpoint`` configures no exporter. A set endpoint exports OTLP/HTTP
    protobuf because that is the Probe wire. The caller owns the provider and must
    call ``shutdown`` on it.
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

    otlp = None
    if options.bearer_token is not None and not options.endpoint:
        raise ValueError("bearer_token requires endpoint: no exporter would present it")
    if options.sequence is not None and not options.endpoint:
        raise ValueError("sequence requires endpoint: nothing would mark its slots")
    if options.endpoint:
        if not options.source_handle:
            raise ValueError("source_handle is required when endpoint is set")
        from sentinel_probe_sdk.otlp.export import OtlpClient, OtlpSpanProcessor

        otlp = OtlpClient(
            options.endpoint,
            options.source_handle,
            options.http_client,
            bearer_token=options.bearer_token,
        )
        processors.append(OtlpSpanProcessor(otlp, options.sequence, options.export))

    provider = TracerProvider(**kwargs)
    for processor in processors:
        provider.add_span_processor(processor)
    tracer = provider.get_tracer(options.tracer_name)
    return ProbeTracer(tracer=tracer, provider=provider, otlp=otlp, sequence=options.sequence)


def _span_context_for(event_id: str):
    """Build a non-zero link context. The event id lives in the link attribute."""
    import hashlib

    from opentelemetry.trace import SpanContext, TraceFlags

    digest = hashlib.sha256(event_id.encode("utf-8")).digest()
    trace_id = int.from_bytes(digest[:16], "big") or 1
    span_id = int.from_bytes(digest[16:24], "big") or 1
    return SpanContext(
        trace_id=trace_id,
        span_id=span_id,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )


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
