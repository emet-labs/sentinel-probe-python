"""test_codegen_smoke — mirrors sdk/go/internal/gensmoke/gensmoke_test.go.

Proves the BSR-generated messages construct, survive a binary round-trip, and that the
generated enum constants keep their proto prefix (not stripped like bufbuild/es would).
"""

from sentinel.model.v1 import common_pb2, event_pb2, filter_pb2
from sentinel.probe.v1 import decision_pb2


def test_generated_messages_round_trip():
    """The generated messages construct and survive a binary round-trip, i.e. the codegen
    output is a working protobuf runtime type and cross-file imports resolved correctly."""
    epoch = 7
    req = decision_pb2.DecideRequest()
    req.request_id = "req-1"
    req.idempotency_key = "idem-1"
    req.source_handle = "checkout"
    req.filter_epoch = epoch
    pe = event_pb2.ProducerEvent()
    pe.id = "event-1"
    pe.kind = "order.charged"
    pe.schema_version = "v1"
    pe.claimed_sensitivity = common_pb2.Sensitivity.Value("SENSITIVITY_INTERNAL")
    pe.attributes.add(key="sagashop.order.id", value=event_pb2.AttributeValue(string_value="ord-9"))
    pe.causal_predecessor_ids.append("event-0")
    req.producer_event.CopyFrom(pe)

    wire = req.SerializeToString()
    got = decision_pb2.DecideRequest.FromString(wire)

    assert got.request_id == "req-1"
    assert got.idempotency_key == "idem-1"
    assert got.source_handle == "checkout"
    assert got.HasField("filter_epoch")
    assert got.filter_epoch == epoch
    assert got.producer_event.id == "event-1"
    assert got.producer_event.attributes[0].value.string_value == "ord-9"
    assert list(got.producer_event.causal_predecessor_ids) == ["event-0"]


def test_enum_constants_keep_proto_prefix():
    """protoc-gen-python does NOT strip enum prefixes (unlike bufbuild/es).
    Both name and number are asserted."""
    cases = [
        (filter_pb2.FailMode.Value("FAIL_MODE_UNSPECIFIED"), 0),
        (filter_pb2.FailMode.Value("FAIL_MODE_OPEN"), 1),
        (filter_pb2.FailMode.Value("FAIL_MODE_CLOSED"), 2),
        (filter_pb2.DeliveryMode.Value("DELIVERY_MODE_SHIP_ASYNC"), 1),
        (filter_pb2.DeliveryMode.Value("DELIVERY_MODE_ASK_AND_BLOCK"), 2),
        (common_pb2.SourceTier.Value("SOURCE_TIER_ANCHOR"), 1),
        (common_pb2.SourceTier.Value("SOURCE_TIER_CONTRIBUTING"), 2),
        (common_pb2.Sensitivity.Value("SENSITIVITY_UNSPECIFIED"), 0),
        (common_pb2.SourceCapability.Value("SOURCE_CAPABILITY_BOUNDED_CLOCK_UNCERTAINTY"), 4),
        (decision_pb2.DecisionAction.Value("DECISION_ACTION_UNSPECIFIED"), 0),
        (decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT"), 1),
        (decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY"), 2),
        (decision_pb2.DecisionAction.Value("DECISION_ACTION_DEFER"), 3),
        (decision_pb2.UnresolvedReason.Value("UNRESOLVED_REASON_EVIDENCE_GAP"), 4),
        (decision_pb2.UnresolvedReason.Value("UNRESOLVED_REASON_TIMEOUT"), 5),
    ]
    for got, want in cases:
        assert got == want, f"enum value = {got}, want {want}"


def test_optional_epoch_presence_is_hasfield_shaped():
    """EventFilter.epoch is `optional uint64`, so the generated code emits a field whose
    presence is tested with HasField, not == 0. Every presence check in this SDK must use
    HasField, never == 0 — epoch 0 is a legitimate epoch."""
    absent = filter_pb2.EventFilter()
    assert not absent.HasField("epoch")
    assert absent.epoch == 0  # GetEpoch returns 0 for absent

    present = filter_pb2.EventFilter()
    present.epoch = 0
    assert present.HasField("epoch")  # epoch 0 IS present

    # The wire form does distinguish them
    absent_wire = absent.SerializeToString()
    present_wire = present.SerializeToString()
    assert len(absent_wire) != len(present_wire), (
        "epoch 0 must be encoded on the wire; absent and present differ in length"
    )
