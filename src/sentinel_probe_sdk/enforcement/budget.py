"""Budget — compute the remaining transport budget from a monotonic absolute deadline.

Go analog of sdk/go/enforcement/budget.go.

Pure: no clock access, no side effects. The clock is injected through ``Deps.now_monotonic_ns``
and never read inside, so budget behaviour is testable without sleeping.
"""

from __future__ import annotations


def remaining_transport_budget_ns(deadline_ns: int, now_ns: int) -> int:
    """Compute the remaining transport budget from a monotonic absolute deadline.

    ``deadline_ns`` is a monotonic ABSOLUTE, computed by the caller at gate entry as
    ``now_monotonic_ns + latency_budget_ns``. ``now_ns`` is the current monotonic reading,
    injected. A passed deadline yields 0, never a negative budget.

    .. deprecated::
        Not called from ``gate()`` since the effective budget became a minimum over an
        anchor+relative-budget pair (``remaining_budget_ns``, below) rather than a single
        absolute deadline. Kept for API stability and exercised only by its own unit tests;
        new code should use ``remaining_budget_ns``.
    """
    return monotonic_delta_ns(now_ns, deadline_ns) or 0


_MASK = (1 << 64) - 1
_HALF = 1 << 63


def monotonic_delta_ns(start: int, end: int) -> int | None:
    delta = ((end & _MASK) - (start & _MASK)) & _MASK
    return delta if delta < _HALF else None


def remaining_budget_ns(anchor: int, budget: int, now: int) -> int:
    elapsed = monotonic_delta_ns(anchor, now)
    if elapsed is None or elapsed >= budget:
        return 0
    return budget - elapsed


def wait_slice_ns(anchor: int, budget: int, now: int, ceiling_ns: int) -> int:
    """How long a caller may block before it must read the budget again.

    Pure: the clock is the ``now`` argument. An exhausted budget yields 0 so the
    caller stops. The slice never exceeds ``ceiling_ns`` and never exceeds the
    budget still remaining.
    """
    remaining = remaining_budget_ns(anchor, budget, now)
    if remaining == 0 or ceiling_ns <= 0:
        return 0
    if remaining < ceiling_ns:
        return remaining
    return ceiling_ns
