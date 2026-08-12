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
    """
    remaining = deadline_ns - now_ns
    if remaining <= 0:
        return 0
    return remaining
