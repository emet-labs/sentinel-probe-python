"""int128 — encode/decode sentinel.model.v1.Int128, the 128-bit occurrence-time representation.

Go analog of sdk/go/int128/int128.go. Python has no native int128, so ``int`` (arbitrary
precision) is the canonical representation — the idiomatic equivalent of TypeScript's
``bigint`` and Go's ``math/big.Int``.

Encode direction is the trap. In common.proto, ``low`` is ``fixed64`` (UNSIGNED) and
``high`` is ``sfixed64`` (SIGNED), and the value is ``high * 2**64 + low``:

  - encode: ``low = value % 2**64`` (as unsigned), ``high = value >> 64`` (ARITHMETIC shift);
  - decode: ``value = high * 2**64 + low``, with NO sign correction — ``high`` is already signed.

Worked check for value = -1: ``high = -1``, ``low = 0xFFFFFFFFFFFFFFFF``, and
``-1 * 2**64 + (2**64 - 1) = -1``. Applying a second sign correction on decode is a real
bug; it is not applied here either.
"""

from __future__ import annotations

import math

_TWO_POW_64 = 1 << 64
_LOW_MASK = _TWO_POW_64 - 1  # masks the low 64 bits


def to_big_int(value) -> int:
    """Decode an Int128 into its integer value: ``high * 2**64 + low``.

    A ``None`` or empty Int128 decodes to zero, matching the generated getters' nil-safety.
    """
    if value is None:
        return 0
    high = value.high  # sfixed64: already signed
    low = value.low  # fixed64: already unsigned
    return high * _TWO_POW_64 + low


def from_big_int(value: int):
    """Encode an integer value into an Int128.

    Values outside the signed 128-bit range are truncated to their low 128 bits,
    the same modular behaviour the proto's fixed words have.
    """
    from sentinel.model.v1 import common_pb2

    low = value & _LOW_MASK  # bitwise AND yields the correct unsigned low word for negatives
    high = value >> 64  # arithmetic shift on negatives: floor division
    return common_pb2.Int128(high=high, low=low)


def from_int64(value: int):
    """Encode an int64 without going through big-int arithmetic.

    ``high`` is the sign extension (0 or -1) and ``low`` is the two's-complement bit
    pattern.
    """
    from sentinel.model.v1 import common_pb2

    return common_pb2.Int128(high=value >> 63, low=value & _LOW_MASK)


def time_to_nanoseconds(t) -> int:
    """Return ``t`` as nanoseconds since the Unix epoch.

    Deliberately NOT ``t.timestamp()``-based fractional math alone: the
    ``floor(seconds) * 10**9 + microsecond * 1000`` form is exact for every representable
    time and is the literal analog of Go's ``t.Unix() * 1e9 + t.Nanosecond()``. Python's
    ``datetime`` carries native microsecond precision, so the float-precision hazard that
    motivated the TypeScript design does not exist here — but the Int128 encoding hazard
    above very much does.
    """
    if isinstance(t, (int, float)):
        return int(t * 1_000_000_000)
    if hasattr(t, "timestamp"):
        ts = t.timestamp()
        seconds = math.floor(ts)
        if hasattr(t, "microsecond"):
            # Exact: integer seconds + microsecond * 1000 nanoseconds.
            # floor() handles before-epoch times correctly (e.g. floor(-0.5) = -1).
            return seconds * 10**9 + t.microsecond * 1000
        return int(ts * 1_000_000_000)
    raise TypeError(f"time_to_nanoseconds: unsupported time type {type(t)}")
