"""sentinel_probe_sdk — Python Probe SDK for Sentinel.

Mirrors the Go SDK (sdk/go/) module-for-module. Public re-export barrel so a host
imports everything from one package:

    from sentinel_probe_sdk import ProbeClient, ApplyFilter, Gate, GateOutcome, ...

The generated protobuf code lives under sdk/python/gen/ (gitignored, produced by
``devbox run -- buf generate --template sdk/python/buf.gen.python.yaml``). It is
imported as ``from sentinel.model.v1 import ...`` — NOT ``sentinel_probe_sdk.gen`` —
because protoc-gen-python derives output paths and inter-file imports from the proto
``package`` directive, not from the host package layout. ``sdk/python/gen/`` must be
on ``sys.path`` at runtime; conftest.py handles this for tests, and the build
mechanism for installed use.
"""

from sentinel_probe_sdk.client.filter_store import FilterStore
from sentinel_probe_sdk.client.probe_client import Config, ProbeClient
from sentinel_probe_sdk.config.source_tier import (
    SourceEntry,
    SourceTierConfig,
    TierAnchor,
    TierContributing,
    load_source_tier_config,
    parse_source_tier_config,
    tier_for_handle,
)
from sentinel_probe_sdk.emission.otel_bridge import Options, ProbeTracer, new_probe_tracer
from sentinel_probe_sdk.emission.sequence import (
    EpochDeclaration,
    FilteredRange,
    SequenceAllocator,
    SequenceDeclaration,
    SequenceError,
    Slot,
)
from sentinel_probe_sdk.emission.span_to_event import (
    AttributeAcknowledgedFilterEpoch,
    AttributeClaimedCapabilities,
    AttributeClaimedSensitivity,
    AttributeEventID,
    AttributeParentEventID,
    AttributeSchemaVersion,
    AttributeSequenceEpoch,
    AttributeSequenceNumber,
    BuildOccurrenceTime,
    MalformedLinkSourceLink,
    MalformedLinkSourceParent,
    SpanConversion,
    SpanRejected,
    SpanToEvent,
    build_occurrence_time,
    contract_attributes,
    event_from_ended_span,
)
from sentinel_probe_sdk.enforcement.budget import remaining_transport_budget_ns
from sentinel_probe_sdk.enforcement.gate import (
    Deps,
    GateOutcome,
    GateOutcomeKind,
    gate,
)
from sentinel_probe_sdk.enforcement.gate import (
    Options as GateOptions,
)
from sentinel_probe_sdk.filter.apply_filter import apply_filter
from sentinel_probe_sdk.ids import generate_idempotency_key, generate_request_id
from sentinel_probe_sdk.int128 import (
    from_big_int,
    from_int64,
    time_to_nanoseconds,
    to_big_int,
)
from sentinel_probe_sdk.otlp.epoch_state import save_sealed_epoch, take_sealed_epoch
from sentinel_probe_sdk.otlp.export import (
    ExportOptions,
    OtlpClient,
    OtlpSpanProcessor,
    producer_completeness_signal,
)
from sentinel_probe_sdk.otlp.heartbeat import (
    CompletenessHeartbeat,
    CompletenessReport,
    HeartbeatError,
    build_completeness_signal,
)
from sentinel_probe_sdk.otlp.partial_success import UndecodableResponse, rejected_spans
from sentinel_probe_sdk.otlp.receiver import LogReceiver
from sentinel_probe_sdk.propagation import (
    PARENT_EVENT_ID_HEADER,
    extract_parent_event_id,
    inject_parent_event_id,
)

__all__ = [
    "AttributeAcknowledgedFilterEpoch",
    "AttributeClaimedCapabilities",
    "AttributeClaimedSensitivity",
    "AttributeEventID",
    "AttributeParentEventID",
    "AttributeSchemaVersion",
    "AttributeSequenceEpoch",
    "AttributeSequenceNumber",
    "BuildOccurrenceTime",
    "CompletenessHeartbeat",
    "CompletenessReport",
    "Config",
    "Deps",
    "EpochDeclaration",
    "ExportOptions",
    "FilterStore",
    "FilteredRange",
    "GateOptions",
    "GateOutcome",
    "GateOutcomeKind",
    "HeartbeatError",
    "LogReceiver",
    "MalformedLinkSourceLink",
    "MalformedLinkSourceParent",
    "Options",
    "OtlpClient",
    "OtlpSpanProcessor",
    "PARENT_EVENT_ID_HEADER",
    "ProbeClient",
    "ProbeTracer",
    "SequenceAllocator",
    "SequenceDeclaration",
    "SequenceError",
    "Slot",
    "SourceEntry",
    "SourceTierConfig",
    "SpanConversion",
    "SpanRejected",
    "SpanToEvent",
    "TierAnchor",
    "TierContributing",
    "UndecodableResponse",
    "apply_filter",
    "build_completeness_signal",
    "build_occurrence_time",
    "contract_attributes",
    "event_from_ended_span",
    "extract_parent_event_id",
    "from_big_int",
    "from_int64",
    "gate",
    "generate_idempotency_key",
    "generate_request_id",
    "inject_parent_event_id",
    "load_source_tier_config",
    "new_probe_tracer",
    "parse_source_tier_config",
    "producer_completeness_signal",
    "rejected_spans",
    "remaining_transport_budget_ns",
    "tier_for_handle",
    "time_to_nanoseconds",
    "to_big_int",
    "save_sealed_epoch",
    "take_sealed_epoch",
]
