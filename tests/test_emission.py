"""test_emission — mirrors sdk/go/emission/spantoevent_test.go.

Uses stub span objects rather than the full OTel SDK so tests are hermetic and do not
require the OTel SDK at test-execution time.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import List, Optional

from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.emission.span_to_event import (
    AttributeEventID,
    AttributeParentEventID,
    MalformedLinkSourceLink,
    MalformedLinkSourceParent,
    SpanConversion,
    SpanToEvent,
)


@dataclass
class SpanContextStub:
    trace_id: bytes = b"\x00" * 16
    span_id: bytes = b"\x00" * 8

    @property
    def is_valid(self) -> bool:
        return any(b != 0 for b in self.span_id) and any(b != 0 for b in self.trace_id)


@dataclass
class LinkStub:
    span_context: SpanContextStub = field(default_factory=SpanContextStub)
    attributes: dict = field(default_factory=dict)


@dataclass
class SpanStub:
    name: str = "x"
    start_time: datetime = field(
        default_factory=lambda: datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=timezone.utc)
    )
    attributes: dict = field(default_factory=dict)
    parent: Optional[SpanContextStub] = None
    links: List[LinkStub] = field(default_factory=list)


def _span_context(trace_hex, span_hex):
    return SpanContextStub(
        trace_id=bytes.fromhex(trace_hex),
        span_id=bytes.fromhex(span_hex),
    )


def _snapshot(stub=None, **kwargs):
    if stub is None:
        stub = SpanStub(**kwargs)
    elif kwargs:
        # Apply overrides
        for k, v in kwargs.items():
            setattr(stub, k, v)
    return stub


def _convert(span, **conversion_kwargs):
    return SpanToEvent(
        SpanConversion(
            span=span, schema_version="sentinel.model.v1", event_id="evt-1", **conversion_kwargs
        )
    )


def _attribute_value(event, key):
    for entry in event.attributes:
        if entry.key == key:
            return entry.value
    raise AssertionError(f"attribute {key!r} not emitted; got {event.attributes}")


def test_span_name_becomes_event_kind():
    event = _convert(_snapshot(name="transfer.initiated"))
    assert event.kind == "transfer.initiated"


def test_event_id_and_schema_version_are_passed_through():
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(name="x"),
            schema_version="sentinel.model.v1",
            event_id="evt-42",
        )
    )
    assert event.id == "evt-42"
    assert event.schema_version == "sentinel.model.v1"


def test_acknowledged_epoch_is_stamped_including_zero():
    for epoch in [0, 42]:
        event = SpanToEvent(
            SpanConversion(
                span=_snapshot(name="x"),
                acknowledged_epoch=epoch,
            )
        )
        assert event.HasField("acknowledged_filter_epoch")
        assert event.acknowledged_filter_epoch == epoch

    event = SpanToEvent(SpanConversion(span=_snapshot(name="x")))
    assert not event.HasField("acknowledged_filter_epoch")


def test_sequence_capabilities_and_sensitivity_are_passed_through():
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(name="x"),
            sequence=common_pb2.SequenceCoordinate(epoch=2, sequence=11),
            claimed_capabilities=[
                common_pb2.SourceCapability.Value("SOURCE_CAPABILITY_CAUSAL_EDGES"),
                common_pb2.SourceCapability.Value("SOURCE_CAPABILITY_OBSERVE_BEFORE_EFFECT"),
            ],
            claimed_sensitivity=common_pb2.Sensitivity.Value("SENSITIVITY_RESTRICTED"),
        )
    )
    assert event.sequence.epoch == 2
    assert event.sequence.sequence == 11
    assert len(event.claimed_capabilities) == 2
    assert event.claimed_sensitivity == common_pb2.Sensitivity.Value("SENSITIVITY_RESTRICTED")


def test_string_attribute_maps_to_string_value():
    event = _convert(_snapshot(name="x", attributes={"sagashop.order.id": "ord-9"}))
    assert _attribute_value(event, "sagashop.order.id").string_value == "ord-9"


def test_bool_attribute_maps_to_bool_value():
    event = _convert(_snapshot(name="x", attributes={"approved": True}))
    val = _attribute_value(event, "approved")
    assert val.WhichOneof("value") == "bool_value"
    assert val.bool_value is True


def test_int64_attribute_maps_to_integer_value():
    event = _convert(_snapshot(name="x", attributes={"sagashop.amount_cents": -4200}))
    val = _attribute_value(event, "sagashop.amount_cents")
    assert val.WhichOneof("value") == "integer_value"
    assert val.integer_value == -4200


def test_float64_attribute_maps_to_double_value_even_when_integral():
    event = _convert(_snapshot(name="x", attributes={"ratio": 0.25, "integral": 3.0}))
    assert _attribute_value(event, "ratio").double_value == 0.25
    integral = _attribute_value(event, "integral")
    assert integral.WhichOneof("value") == "double_value"


def test_byte_slice_attribute_maps_to_bytes_value():
    event = _convert(_snapshot(name="x", attributes={"payload": b"\xde\xad\xbe\xef"}))
    val = _attribute_value(event, "payload")
    assert val.WhichOneof("value") == "bytes_value"
    assert val.bytes_value == b"\xde\xad\xbe\xef"


def test_homogeneous_slices_map_to_array_value():
    event = _convert(
        _snapshot(
            name="x",
            attributes={
                "tags": ["a", "b"],
                "counts": [1, 2, 3],
                "ratios": [0.5],
                "flags": [True, False],
            },
        )
    )
    tags = _attribute_value(event, "tags").array_value
    assert len(tags.values) == 2
    assert tags.values[1].string_value == "b"
    counts = _attribute_value(event, "counts").array_value
    assert len(counts.values) == 3
    assert counts.values[2].integer_value == 3


def test_heterogeneous_slice_maps_to_array_value():
    event = _convert(
        _snapshot(
            name="x",
            attributes={
                "mixed": ["a", 7, True],
            },
        )
    )
    values = _attribute_value(event, "mixed").array_value.values
    assert len(values) == 3
    assert values[0].string_value == "a"
    assert values[1].integer_value == 7
    assert values[2].bool_value is True


def test_map_attribute_maps_to_map_value():
    event = _convert(
        _snapshot(
            name="x",
            attributes={
                "nested": {"inner": "v", "count": 2, "deeper": {"flag": True}},
            },
        )
    )
    entries = _attribute_value(event, "nested").map_value.entries
    assert len(entries) == 3
    by_key = {e.key: e.value for e in entries}
    assert by_key["inner"].string_value == "v"
    assert by_key["count"].integer_value == 2
    deeper = by_key["deeper"].map_value.entries
    assert len(deeper) == 1
    assert deeper[0].value.bool_value is True


def test_empty_slices_and_maps_map_to_empty_containers():
    event = _convert(
        _snapshot(
            name="x",
            attributes={
                "empty_array": [],
                "empty_map": {},
            },
        )
    )
    arr = _attribute_value(event, "empty_array").array_value
    assert arr is not None
    assert len(arr.values) == 0
    mp = _attribute_value(event, "empty_map").map_value
    assert mp is not None
    assert len(mp.entries) == 0


def test_none_attribute_value_is_skipped():
    event = _convert(_snapshot(name="x", attributes={"empty": None, "kept": "v"}))
    assert len(event.attributes) == 1
    assert event.attributes[0].key == "kept"


def test_reserved_keys_are_excluded_from_attributes():
    event = _convert(
        _snapshot(
            name="x",
            attributes={
                AttributeEventID: "evt-1",
                AttributeParentEventID: "evt-0",
                "kept": "v",
            },
        )
    )
    for entry in event.attributes:
        assert entry.key != AttributeEventID
        assert entry.key != AttributeParentEventID
    assert len(event.attributes) == 1


def test_attribute_order_is_deterministic():
    event = _convert(_snapshot(name="x", attributes={"z": "1", "a": "2", "m": "3"}))
    keys = [e.key for e in event.attributes]
    assert keys == ["z", "a", "m"]


def test_parent_event_id_comes_from_reserved_attribute():
    event = _convert(
        _snapshot(
            name="x",
            parent=_span_context("0102030405060708090a0b0c0d0e0f10", "1112131415161718"),
            attributes={AttributeParentEventID: "evt-parent"},
        )
    )
    assert list(event.causal_predecessor_ids) == ["evt-parent"]


def test_link_predecessor_comes_from_that_links_own_attributes():
    event = _convert(
        _snapshot(
            name="x",
            links=[
                LinkStub(
                    span_context=_span_context(
                        "0102030405060708090a0b0c0d0e0f10", "2122232425262728"
                    ),
                    attributes={AttributeEventID: "evt-linked"},
                )
            ],
        )
    )
    assert list(event.causal_predecessor_ids) == ["evt-linked"]


def test_parent_and_link_produce_exactly_the_joinable_edges():
    malformed = []
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(
                name="x",
                parent=_span_context("0102030405060708090a0b0c0d0e0f10", "1112131415161718"),
                attributes={AttributeParentEventID: "evt-parent"},
                links=[
                    LinkStub(
                        span_context=_span_context(
                            "0102030405060708090a0b0c0d0e0f10", "2122232425262728"
                        ),
                        attributes={AttributeEventID: "evt-second"},
                    ),
                    LinkStub(
                        span_context=_span_context(
                            "0102030405060708090a0b0c0d0e0f10", "3132333435363738"
                        ),
                        attributes={AttributeEventID: "evt-third"},
                    ),
                ],
            ),
            event_id="evt-1",
            on_malformed_link=lambda source, span_id: malformed.append(f"{source}:{span_id}"),
        )
    )
    assert list(event.causal_predecessor_ids) == ["evt-parent", "evt-second", "evt-third"]
    assert len(malformed) == 0


def test_missing_link_event_id_falls_back_to_span_id_and_reports():
    malformed = []
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(
                name="x",
                links=[
                    LinkStub(
                        span_context=_span_context(
                            "0102030405060708090a0b0c0d0e0f10", "2122232425262728"
                        )
                    )
                ],
            ),
            on_malformed_link=lambda source, span_id: malformed.append((source, span_id)),
        )
    )
    assert list(event.causal_predecessor_ids) == ["2122232425262728"]
    assert len(malformed) == 1
    assert malformed[0] == (MalformedLinkSourceLink, "2122232425262728")


def test_missing_parent_event_id_falls_back_to_span_id_and_reports():
    malformed = []
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(
                name="x",
                parent=_span_context("0102030405060708090a0b0c0d0e0f10", "1112131415161718"),
            ),
            on_malformed_link=lambda source, span_id: malformed.append((source, span_id)),
        )
    )
    assert list(event.causal_predecessor_ids) == ["1112131415161718"]
    assert len(malformed) == 1
    assert malformed[0] == (MalformedLinkSourceParent, "1112131415161718")


def test_mistyped_reserved_attribute_takes_the_fallback_path():
    malformed = []
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(
                name="x",
                parent=_span_context("0102030405060708090a0b0c0d0e0f10", "1112131415161718"),
                attributes={AttributeParentEventID: 7},  # mistyped: int, not string
            ),
            on_malformed_link=lambda source, _: malformed.append(source),
        )
    )
    assert list(event.causal_predecessor_ids) == ["1112131415161718"]
    assert malformed == [MalformedLinkSourceParent]
    assert len(event.attributes) == 0


def test_no_parent_and_no_links_yields_no_predecessors():
    called = False
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(name="x"),
            on_malformed_link=lambda source, span_id: setattr(called, "val", True),
        )
    )
    assert len(event.causal_predecessor_ids) == 0


def test_invalid_parent_is_not_an_edge():
    event = _convert(_snapshot(name="x", parent=SpanContextStub()))
    assert len(event.causal_predecessor_ids) == 0


def test_nil_on_malformed_link_is_safe():
    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(
                name="x",
                links=[
                    LinkStub(
                        span_context=_span_context(
                            "0102030405060708090a0b0c0d0e0f10", "2122232425262728"
                        )
                    )
                ],
            ),
        )
    )
    assert len(event.causal_predecessor_ids) == 1
