"""test_filter — mirrors sdk/go/filter/apply_test.go."""

from sentinel.model.v1 import common_pb2, event_pb2, filter_pb2

from sentinel_probe_sdk.filter.apply_filter import apply_filter


def _attr(key, value):
    return event_pb2.AttributeEntry(key=key, value=event_pb2.AttributeValue(string_value=value))


def _event(kind, attrs, predecessors=None):
    e = event_pb2.ProducerEvent()
    e.id = "test-event"
    e.kind = kind
    e.schema_version = "sentinel.model.v1"
    e.attributes.extend(attrs)
    if predecessors:
        e.causal_predecessor_ids.extend(predecessors)
    return e


def _spec(kinds, keys):
    s = filter_pb2.SpecificationFilter(
        specification_id="spec-1",
        specification_version="1.0.0",
    )
    s.event_match.event_kinds.extend(kinds)
    s.event_match.projected_attribute_keys.extend(keys)
    s.event_match.delivery_mode = filter_pb2.DeliveryMode.Value("DELIVERY_MODE_SHIP_ASYNC")
    return s


def _event_filter(*specs):
    f = filter_pb2.EventFilter()
    f.epoch = 5
    f.specifications.extend(specs)
    return f


def _keys_of(event):
    return [e.key for e in event.attributes]


def test_no_spec_selects_drops():
    result = apply_filter(
        _event("transfer.initiated", [_attr("amount", "100")]),
        _event_filter(_spec(["approval.granted"], ["approver"])),
    )
    assert result is None


def test_projects_subset():
    result = apply_filter(
        _event(
            "approval.granted",
            [
                _attr("approver", "alice"),
                _attr("binding_id", "b-1"),
                _attr("amount", "1000"),
            ],
        ),
        _event_filter(_spec(["approval.granted"], ["approver", "binding_id"])),
    )
    assert result is not None
    keys = _keys_of(result)
    assert len(keys) == 2
    assert "approver" in keys
    assert "binding_id" in keys
    assert "amount" not in keys


def test_empty_projection_keeps_all():
    result = apply_filter(
        _event("approval.granted", [_attr("approver", "alice"), _attr("amount", "1000")]),
        _event_filter(_spec(["approval.granted"], [])),
    )
    assert result is not None
    assert len(result.attributes) == 2


def test_unions_projected_keys():
    result = apply_filter(
        _event(
            "transfer.initiated",
            [
                _attr("amount", "100"),
                _attr("account", "acc-1"),
                _attr("other", "x"),
            ],
        ),
        _event_filter(
            _spec(["transfer.initiated"], ["amount"]),
            _spec([], ["account"]),  # empty event_kinds matches every kind
        ),
    )
    assert result is not None
    keys = _keys_of(result)
    assert "amount" in keys
    assert "account" in keys
    assert "other" not in keys


def test_project_all_wins_over_subset():
    result = apply_filter(
        _event("x", [_attr("a", "1"), _attr("b", "2")]),
        _event_filter(_spec(["x"], []), _spec(["x"], ["a"])),
    )
    assert result is not None
    assert len(result.attributes) == 2


def test_empty_filter_drops():
    assert apply_filter(_event("anything", [_attr("k", "v")]), _event_filter()) is None


def test_none_filter_drops():
    assert apply_filter(_event("anything", []), None) is None


def test_empty_event_kinds_matches_all():
    result = apply_filter(
        _event("anything", [_attr("k", "v"), _attr("drop", "x")]),
        _event_filter(_spec([], ["k"])),
    )
    assert result is not None
    assert len(result.attributes) == 1
    assert result.attributes[0].key == "k"


def test_never_trims_causal_predecessors():
    result = apply_filter(
        _event("x", [_attr("keep", "v")], ["pred-a", "pred-b"]),
        _event_filter(_spec(["x"], ["keep"])),
    )
    assert result is not None
    assert list(result.causal_predecessor_ids) == ["pred-a", "pred-b"]


def test_drops_unprojected_attribute():
    result = apply_filter(
        _event("x", [_attr("keep", "v"), _attr("drop", "x")]),
        _event_filter(_spec(["x"], ["keep"])),
    )
    assert result is not None
    assert len(result.attributes) == 1
    assert result.attributes[0].key == "keep"


def test_preserves_identity_fields():
    source = _event("approval.granted", [_attr("approver", "alice")], ["parent-1"])
    result = apply_filter(source, _event_filter(_spec(["approval.granted"], ["approver"])))
    assert result is not None
    assert result.kind == "approval.granted"
    assert result.id == "test-event"
    assert result.schema_version == "sentinel.model.v1"
    assert list(result.causal_predecessor_ids) == ["parent-1"]


def test_preserves_acknowledged_epoch_including_zero():
    for epoch in [0, 42]:
        source = event_pb2.ProducerEvent()
        source.id = "evt"
        source.kind = "x"
        source.schema_version = "sentinel.model.v1"
        source.acknowledged_filter_epoch = epoch
        source.attributes.add(key="k", value=event_pb2.AttributeValue(string_value="v"))
        result = apply_filter(source, _event_filter(_spec(["x"], ["k"])))
        assert result is not None
        assert result.HasField("acknowledged_filter_epoch")
        assert result.acknowledged_filter_epoch == epoch

    absent = event_pb2.ProducerEvent()
    absent.id = "evt"
    absent.kind = "x"
    absent.schema_version = "sentinel.model.v1"
    absent.attributes.add(key="k", value=event_pb2.AttributeValue(string_value="v"))
    result = apply_filter(absent, _event_filter(_spec(["x"], ["k"])))
    assert result is not None
    assert not result.HasField("acknowledged_filter_epoch")


def test_preserves_capabilities_sensitivity_and_timing():
    source = event_pb2.ProducerEvent()
    source.id = "evt"
    source.kind = "x"
    source.schema_version = "sentinel.model.v1"
    source.sequence.CopyFrom(common_pb2.SequenceCoordinate(epoch=3, sequence=9))
    source.occurrence_time.CopyFrom(
        common_pb2.OccurrenceTime(
            clock_domain_id="unix",
            nanoseconds=common_pb2.Int128(high=0, low=1700000000123456789),
        )
    )
    source.claimed_capabilities.append(
        common_pb2.SourceCapability.Value("SOURCE_CAPABILITY_CAUSAL_EDGES")
    )
    source.claimed_sensitivity = common_pb2.Sensitivity.Value("SENSITIVITY_CONFIDENTIAL")
    source.attributes.add(key="k", value=event_pb2.AttributeValue(string_value="v"))
    result = apply_filter(source, _event_filter(_spec(["x"], ["k"])))
    assert result is not None
    assert result.sequence.sequence == 9
    assert result.sequence.epoch == 3
    assert result.occurrence_time.clock_domain_id == "unix"
    assert result.occurrence_time.nanoseconds.low == 1700000000123456789
    assert list(result.claimed_capabilities) == list(source.claimed_capabilities)
    assert result.claimed_sensitivity == source.claimed_sensitivity


def test_allocates_fresh_attribute_list():
    source = _event("x", [_attr("a", "1"), _attr("b", "2")])
    result = apply_filter(source, _event_filter(_spec(["x"], [])))
    assert result is not None
    assert len(result.attributes) == len(source.attributes)
    # Mutating the result's attribute list must not affect the source
    result.attributes[0].key = "swapped"
    assert source.attributes[0].key == "a"
