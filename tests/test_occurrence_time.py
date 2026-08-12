"""test_occurrence_time — mirrors sdk/go/emission/occurrencetime_test.go."""

from datetime import datetime, timezone

from sentinel_probe_sdk.emission.span_to_event import build_occurrence_time
from sentinel_probe_sdk.int128 import time_to_nanoseconds, to_big_int
from tests.test_emission import SpanStub


def _snapshot(**kwargs):
    return SpanStub(**kwargs)


def test_uses_unix_clock_domain_and_zero_uncertainty():
    occ = build_occurrence_time(
        _snapshot(
            name="x",
            start_time=datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=timezone.utc),
        )
    )
    assert occ.clock_domain_id == "unix"
    assert occ.uncertainty_nanoseconds == 0
    # Python datetime has microsecond precision: 123456 us = 123456000 ns
    assert to_big_int(occ.nanoseconds) == 1700000000123456000


def test_comes_from_start_not_end_time():
    occ = build_occurrence_time(
        _snapshot(
            name="x",
            start_time=datetime(2023, 11, 14, 22, 13, 20, 0, tzinfo=timezone.utc),
        )
    )
    assert to_big_int(occ.nanoseconds) == 1700000000000000000


def test_survives_beyond_int64_nanoseconds():
    """An instant beyond 2^64 nanoseconds must span both Int128 words."""
    moment = datetime(3000, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)
    occ = build_occurrence_time(_snapshot(name="x", start_time=moment))
    assert occ.nanoseconds.high != 0
    assert to_big_int(occ.nanoseconds) == time_to_nanoseconds(moment)


def test_before_the_epoch():
    occ = build_occurrence_time(
        _snapshot(
            name="x",
            start_time=datetime(1969, 12, 31, 23, 59, 59, 500000, tzinfo=timezone.utc),
        )
    )
    # -1 second + 500000000 ns = -500000000 ns
    assert to_big_int(occ.nanoseconds) == -500000000
    assert occ.nanoseconds.high == -1


def test_span_to_event_carries_the_occurrence_time():
    from sentinel_probe_sdk.emission.span_to_event import SpanConversion, SpanToEvent

    event = SpanToEvent(
        SpanConversion(
            span=_snapshot(
                name="x", start_time=datetime(2023, 11, 14, 22, 13, 20, 1, tzinfo=timezone.utc)
            ),
        )
    )
    occ = event.occurrence_time
    assert occ is not None
    assert to_big_int(occ.nanoseconds) == 1700000000000001000
