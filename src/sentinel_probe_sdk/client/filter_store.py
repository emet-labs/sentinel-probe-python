"""FilterStore — holds the current EventFilter for the Probe's source and tracks the
acknowledged epoch.

Go analog of sdk/go/client/filterstore.go.

Reference-swap semantics: ``set`` replaces the held reference atomically and ``get``
returns that stable reference. The store never mutates a held EventFilter in place, so a
caller that snapshots the filter once for an emit-and-enforce flow holds a consistent view
even if a ``set`` lands mid-flow.

In the Go SDK that property is enforced with ``atomic.Pointer``. Python's GIL makes
reference assignment atomic for CPython, but a ``threading.Lock`` is used here to make the
invariant explicit and portable — matching the Go reference's intent even where the runtime
differs.

S1 deadlock fix (adversarial review): ``should_refresh`` must NOT call ``self.epoch()``
within the lock — ``epoch()`` acquires ``self._lock`` and ``threading.Lock`` is NOT
reentrant. Instead, the epoch read is inlined via ``_epoch_of`` directly, exactly as the
Go ``Set`` method calls ``epochOf`` rather than ``Epoch``.

The zero-constructed store is a usable, empty store. All methods are safe for concurrent
use.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    pass


def _epoch_of(filter) -> Optional[int]:
    """Return the held filter's epoch, or ``None`` when no filter or no epoch.

    Nil-safe on the message itself, unlike the generated ``epoch`` property, which
    flattens an absent epoch to 0.
    """
    if filter is None:
        return None
    if not filter.HasField("epoch"):
        return None
    return filter.epoch


def _equal_epoch(a: Optional[int], b: Optional[int]) -> bool:
    """Compare two optional epochs BY VALUE.

    Python's ``==`` compares ``int | None`` by value natively, so no pointer-dereference
    trap exists as it does in Go. The helper exists for parity and readability.
    """
    if a is None or b is None:
        return a is None and b is None
    return a == b


class FilterStore:
    """Thread-safe holder for the current EventFilter.

    Uses ``threading.Lock`` (NOT RLock) for atomic reference swap. The lock is held only
    for pointer reads/swaps, never for application logic, so contention is minimal.
    """

    def __init__(self, initial=None):
        self._current: Optional = initial
        self._lock = threading.Lock()

    def get(self):
        """Return the held EventFilter, or ``None`` before the first ``set``.

        The returned reference is stable until the next ``set``: it is safe to hold it
        across an entire emit-and-enforce flow. Callers must not mutate the pointed-to
        filter.
        """
        with self._lock:
            return self._current

    def epoch(self) -> Optional[int]:
        """Return the held filter's epoch, or ``None`` when no filter is held or the held
        filter declares no epoch.

        ``None`` means "absent". It does not mean zero: epoch 0 is a legitimate epoch and
        is returned as ``0``, not ``None``.
        """
        with self._lock:
            return _epoch_of(self._current)

    def set(self, filter) -> bool:
        """Swap in a new filter. Reports whether the store was actually updated.

        True when the epoch changed or when this is the first ``set``; false when an equal
        epoch is re-pushed.

        Mirrors the TypeScript reference, including the subtle case where the held filter
        and the new filter both carry no epoch: that still counts as an update on the first
        ``set``, because the "not first set" conjunct is what makes the no-op branch
        reachable.
        """
        with self._lock:
            held = self._current
            if held is not None and _equal_epoch(_epoch_of(held), _epoch_of(filter)):
                return False  # epoch unchanged and not the first set -> no update
            self._current = filter
            return True

    def should_refresh(self, new_epoch: Optional[int]) -> bool:
        """Report whether an announced epoch differs from the held one.

        No filter held means refresh; no announced epoch means there is nothing to compare
        against, so do not refresh.

        S1 fix: this method inlines the epoch read via ``_epoch_of`` rather than calling
        ``self.epoch()`` (which would re-acquire ``self._lock`` and deadlock, since
        ``threading.Lock`` is non-reentrant).
        """
        with self._lock:
            held = _epoch_of(self._current)
            if held is None:
                return True  # no filter held -> refresh
            if new_epoch is None:
                return False  # no new epoch to compare
            return not _equal_epoch(held, new_epoch)
