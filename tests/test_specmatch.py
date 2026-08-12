"""test_specmatch — mirrors sdk/go/internal/specmatch/specmatch_test.go."""

from sentinel.model.v1 import event_pb2, filter_pb2

from sentinel_probe_sdk._internal.specmatch import selects


def _with_kinds(*kinds):
    s = filter_pb2.SpecificationFilter()
    s.event_match.event_kinds.extend(kinds)
    return s


def test_selects():
    cases = [
        (
            "empty event_kinds matches every kind",
            _with_kinds(),
            event_pb2.ProducerEvent(kind="anything"),
            True,
        ),
        ("membership hit", _with_kinds("a", "b"), event_pb2.ProducerEvent(kind="b"), True),
        ("membership miss", _with_kinds("a", "b"), event_pb2.ProducerEvent(kind="c"), False),
        (
            "kinds are exact, not prefixes",
            _with_kinds("order"),
            event_pb2.ProducerEvent(kind="order.charged"),
            False,
        ),
        (
            "no EventMatch selects defensively",
            filter_pb2.SpecificationFilter(),
            event_pb2.ProducerEvent(kind="x"),
            True,
        ),
        ("nil spec selects defensively", None, event_pb2.ProducerEvent(kind="x"), True),
        ("empty kind can still be matched", _with_kinds(""), event_pb2.ProducerEvent(), True),
        ("empty kind against a non-empty set", _with_kinds("a"), event_pb2.ProducerEvent(), False),
    ]
    for name, spec, event, want in cases:
        assert selects(spec, event) == want, (
            f"{name}: selects = {selects(spec, event)}, want {want}"
        )
