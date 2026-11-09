"""Random span attributes match span_to_event or are refused.

The seed is pinned in pyproject.toml. The spans carry a fixed start time, so the
property does not read a wall clock.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

from hypothesis import given, settings
from hypothesis import strategies as st
from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.emission.span_to_event import (
    AttributeAcknowledgedFilterEpoch,
    AttributeClaimedSensitivity,
    AttributeEventID,
    AttributeSchemaVersion,
    AttributeSequenceEpoch,
    AttributeSequenceNumber,
    SpanConversion,
    SpanRejected,
    contract_attributes,
    event_from_ended_span,
    span_to_event,
)

_START = 1_700_000_000_000_000_000
_END = _START + 5_000_000

_SAFE_KEY = st.from_regex(r"[a-z][a-z0-9]{0,6}", fullmatch=True)
_SAFE_VALUE = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(2**31), max_value=2**31),
    st.floats(
        min_value=-1e6,
        max_value=1e6,
        allow_nan=False,
        allow_infinity=False,
        width=64,
    ),
    st.text(max_size=12),
    st.lists(
        st.one_of(st.booleans(), st.integers(min_value=-100, max_value=100), st.text(max_size=4)),
        max_size=3,
    ),
)
_SAFE_ATTRS = st.dictionaries(_SAFE_KEY, _SAFE_VALUE, max_size=4)
_POISON = st.sampled_from(
    [
        {"sentinel.not-a-contract": "x"},
        {"ratio": float("nan")},
        {"ratio": float("inf")},
        {AttributeEventID: 5},
        {AttributeClaimedSensitivity: "SENSITIVITY_UNSPECIFIED"},
        {AttributeClaimedSensitivity: "NOT_A_SENSITIVITY"},
        {AttributeSequenceEpoch: -1},
    ]
)


@dataclass
class _Span:
    name: str
    start_time: int
    end_time: int
    attributes: dict
    parent: Optional[object] = None
    links: List[object] = field(default_factory=list)
    events: List[object] = field(default_factory=list)


def _base():
    return contract_attributes(
        event_id="evt-prop",
        sequence_epoch=7,
        sequence_number=1,
        schema_version="sagashop-contract-v1",
        acknowledged_filter_epoch=4,
        claimed_sensitivity="SENSITIVITY_INTERNAL",
        domain={"sagashop.order.id": "order-1001"},
    )


def _expect_reject(attributes: dict) -> bool:
    for key, value in attributes.items():
        if str(key).startswith("sentinel.") and str(key) not in {
            AttributeEventID,
            "sentinel.parent.event.id",
            AttributeSequenceEpoch,
            AttributeSequenceNumber,
            AttributeSchemaVersion,
            AttributeAcknowledgedFilterEpoch,
            AttributeClaimedSensitivity,
            "sentinel.claimed_capabilities",
        }:
            return True
        if _bad(value):
            return True
    if not isinstance(attributes.get(AttributeEventID), str) or not attributes.get(
        AttributeEventID
    ):
        return True
    if not isinstance(attributes.get(AttributeSchemaVersion), str) or not attributes.get(
        AttributeSchemaVersion
    ):
        return True
    for key in (
        AttributeSequenceEpoch,
        AttributeSequenceNumber,
        AttributeAcknowledgedFilterEpoch,
    ):
        value = attributes.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return True
    sensitivity = attributes.get(AttributeClaimedSensitivity)
    if sensitivity != "SENSITIVITY_INTERNAL":
        return True
    return False


def _bad(value) -> bool:
    if isinstance(value, float) and value != value or value in (float("inf"), float("-inf")):
        return True
    if isinstance(value, (list, tuple)) and any(_bad(item) for item in value):
        return True
    return False


@given(extras=_SAFE_ATTRS)
@settings(max_examples=60, deadline=None)
def test_random_domain_attributes_match_span_to_event(extras):
    attributes = _base()
    attributes.update(extras)
    span = _Span(
        name="sagashop.order.ship.requested",
        start_time=_START,
        end_time=_END,
        attributes=attributes,
    )
    wired = event_from_ended_span(span)
    via_conversion = span_to_event(
        SpanConversion(
            span=span,
            event_id=attributes[AttributeEventID],
            sequence=common_pb2.SequenceCoordinate(epoch=7, sequence=1),
            schema_version=attributes[AttributeSchemaVersion],
            acknowledged_epoch=attributes[AttributeAcknowledgedFilterEpoch],
            claimed_sensitivity=common_pb2.Sensitivity.Value("SENSITIVITY_INTERNAL"),
        )
    )
    assert wired.SerializeToString() == via_conversion.SerializeToString()
    for entry in wired.attributes:
        assert not entry.key.startswith("sentinel.")


@given(poison=_POISON)
@settings(max_examples=20, deadline=None)
def test_random_illegal_attributes_are_refused(poison):
    attributes = _base()
    attributes.update(poison)
    span = _Span(
        name="sagashop.order.ship.requested",
        start_time=_START,
        end_time=_END,
        attributes=attributes,
    )
    assert _expect_reject(attributes)
    with pytest_raises(SpanRejected):
        event_from_ended_span(span)


def pytest_raises(error):
    import pytest

    return pytest.raises(error)
