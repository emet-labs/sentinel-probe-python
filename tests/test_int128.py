"""test_int128 — mirrors sdk/go/int128/int128_test.go."""

from datetime import datetime, timezone

from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.int128 import (
    from_big_int,
    from_int64,
    time_to_nanoseconds,
    to_big_int,
)


def _must_big(decimal):
    return int(decimal)


def test_round_trip():
    cases = [
        ("zero", "0"),
        ("one", "1"),
        ("fits in the low word", "1700000000123456789"),
        ("max low word", "18446744073709551615"),
        ("spans both words", "18446744073709551616"),  # 2^64
        ("large positive", "170141183460469231731687303715884105727"),
        ("negative one", "-1"),
        ("negative spanning both words", "-18446744073709551617"),
        ("large negative", "-170141183460469231731687303715884105728"),
    ]
    for name, value in cases:
        want = _must_big(value)
        got = to_big_int(from_big_int(want))
        assert got == want, f"{name}: round-trip = {got}, want {want}"


def test_encode_word_signedness():
    positive = from_big_int(18446744073709551617)  # 2^64 + 1
    assert positive.high == 1
    assert positive.low == 1

    negative = from_big_int(-1)
    assert negative.high == -1
    assert negative.low == 0xFFFFFFFFFFFFFFFF
    assert to_big_int(negative) == -1


def test_from_int64_matches_from_big_int():
    for value in [0, 1, -1, 2**63 - 1, -(2**63), 1700000000123456789, -1700000000123456789]:
        assert to_big_int(from_int64(value)) == to_big_int(from_big_int(value))


def test_to_big_int_is_nil_safe():
    assert to_big_int(None) == 0
    assert to_big_int(common_pb2.Int128()) == 0


def test_time_to_nanoseconds():
    cases = [
        ("epoch", datetime(1970, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc), "0"),
        (
            "whole seconds",
            datetime(2023, 11, 14, 22, 13, 20, 0, tzinfo=timezone.utc),
            "1700000000000000000",
        ),
        (
            "seconds and micros",
            datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=timezone.utc),
            "1700000000123456000",
        ),
        (
            "before the epoch",
            datetime(1969, 12, 31, 23, 59, 59, 500000, tzinfo=timezone.utc),
            "-500000000",
        ),
        (
            "year 3000",
            datetime(3000, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc),
            "32503680000000000000",
        ),
        (
            "year 1000",
            datetime(1000, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc),
            "-30610224000000000000",
        ),
    ]
    for name, time, want in cases:
        got = time_to_nanoseconds(time)
        assert got == int(want), f"{name}: time_to_nanoseconds = {got}, want {want}"


def test_time_to_nanoseconds_round_trips_through_int128():
    for moment in [
        datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=timezone.utc),
        datetime(3000, 1, 1, 0, 0, 0, 1, tzinfo=timezone.utc),
        datetime(1000, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc),
    ]:
        want = time_to_nanoseconds(moment)
        got = to_big_int(from_big_int(want))
        assert got == want, f"{moment}: round-trip = {got}, want {want}"


def test_time_to_nanoseconds_beyond_int64_range():
    moment = datetime(3000, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)
    nanoseconds = time_to_nanoseconds(moment)
    # Python ints are arbitrary precision; check it exceeds int64
    assert nanoseconds > 2**63 - 1
    encoded = from_big_int(nanoseconds)
    assert encoded.high != 0
    assert to_big_int(encoded) == nanoseconds
