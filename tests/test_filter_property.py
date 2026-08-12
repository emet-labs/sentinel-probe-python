"""test_filter_property — mirrors sdk/go/filter/apply_property_test.go.

The ADR-0006 soundness obligation in executable form. Hypothesis property tests with a
pinned seed (see pyproject.toml ``[tool.hypothesis] seed = 0``) so no wall clock is read at
test-execution time (ADR-0019: hermetic, deterministic).
"""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st
from sentinel.model.v1 import event_pb2, filter_pb2

from sentinel_probe_sdk.filter.apply_filter import apply_filter


def _attr_key_gen():
    return st.builds(lambda s: "key." + s, st.from_regex(r"[a-z]{1,6}", fullmatch=True))


def _kind_gen():
    return st.builds(lambda s: "kind." + s, st.from_regex(r"[a-z]{1,6}", fullmatch=True))


def _attr_entry_gen():
    return st.builds(
        lambda key, value: event_pb2.AttributeEntry(
            key=key, value=event_pb2.AttributeValue(string_value=value)
        ),
        _attr_key_gen(),
        st.text(min_size=0, max_size=20),
    )


def _event_gen():
    return st.builds(
        lambda kind, attrs, causal: event_pb2.ProducerEvent(
            id="prop-event",
            kind=kind,
            schema_version="sentinel.model.v1",
            attributes=attrs,
            causal_predecessor_ids=causal,
        ),
        _kind_gen(),
        st.lists(_attr_entry_gen(), min_size=0, max_size=5),
        st.lists(st.text(min_size=0, max_size=12), min_size=0, max_size=3),
    )


def _spec_gen():
    return st.builds(
        lambda kinds, keys: _build_spec(kinds, keys),
        st.lists(_kind_gen(), min_size=0, max_size=3),
        st.lists(_attr_key_gen(), min_size=0, max_size=5),
    )


def _build_spec(kinds, keys):
    s = filter_pb2.SpecificationFilter(specification_id="spec", specification_version="1.0.0")
    s.event_match.event_kinds.extend(kinds)
    s.event_match.projected_attribute_keys.extend(keys)
    s.event_match.delivery_mode = filter_pb2.DeliveryMode.Value("DELIVERY_MODE_SHIP_ASYNC")
    return s


def _filter_gen():
    return st.builds(
        lambda specs: _build_filter(specs),
        st.lists(_spec_gen(), min_size=0, max_size=5),
    )


def _build_filter(specs):
    f = filter_pb2.EventFilter()
    f.epoch = 1
    f.specifications.extend(specs)
    return f


def _selects(event_kind, spec_kinds):
    return len(spec_kinds) == 0 or event_kind in spec_kinds


def _find_entry(entries, key):
    for e in entries:
        if e.key == key:
            return e
    return None


@settings(max_examples=200, deadline=None)
@given(event=_event_gen(), event_filter=_filter_gen())
def test_apply_filter_soundness(event, event_filter):
    """For every event e and filter f, and every spec s in f that selects e, the
    projection e' satisfies (a) e' is not None, (b) e'.kind == e.kind,
    (c) e'.causal_predecessor_ids == e.causal_predecessor_ids, and (d) every attribute of e
    whose key is in s's projection set — or all of them, when that set is empty — survives
    with its original value. And if no spec selects, e' is None.
    """
    result = apply_filter(event, event_filter)

    any_selects = False
    for spec in event_filter.specifications:
        match = spec.event_match
        kinds = list(match.event_kinds) if match is not None else []
        if not _selects(event.kind, kinds):
            continue
        any_selects = True

        assert result is not None, (
            f"a selecting spec {kinds} must not drop event kind {event.kind!r}"
        )
        assert result.kind == event.kind
        assert list(result.causal_predecessor_ids) == list(event.causal_predecessor_ids)

        if match is not None and len(list(match.projected_attribute_keys)) == 0:
            assert len(result.attributes) == len(event.attributes), (
                "an empty projection set must keep all attributes"
            )
            for original in event.attributes:
                assert _find_entry(result.attributes, original.key) is not None, (
                    f"attribute {original.key!r} dropped despite a project-all spec"
                )
            continue

        if match is not None:
            for key in match.projected_attribute_keys:
                original = _find_entry(event.attributes, key)
                if original is None:
                    continue
                kept = _find_entry(result.attributes, key)
                assert kept is not None, f"projected attribute {key!r} dropped"
                assert kept.value.string_value == original.value.string_value, (
                    f"attribute {key!r} value changed"
                )

    if not any_selects:
        assert result is None, f"no spec selects kind {event.kind!r}, so the event must be dropped"


@settings(max_examples=200, deadline=None)
@given(event=_event_gen(), event_filter=_filter_gen())
def test_always_preserves_causal_predecessors(event, event_filter):
    """Whenever the event survives at all, its causal edges are intact."""
    result = apply_filter(event, event_filter)
    if result is None:
        return
    assert list(result.causal_predecessor_ids) == list(event.causal_predecessor_ids)
