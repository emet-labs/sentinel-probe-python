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


def _replaces(held: Optional[int], offered: Optional[int]) -> bool:
    """Report whether a filter at ``offered`` replaces one held at ``held``.

    An absent offered epoch never replaces; any offered epoch replaces an absent held one;
    otherwise only a strictly greater epoch replaces. Python ints are unbounded, so the
    unsigned 64-bit order is the natural ``>``. Mirrors Go's ``replaces``.
    """
    if offered is None:
        return False
    if held is None:
        return True
    return offered > held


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
        """Swap in a new filter under the epoch order. Reports whether the store was
        actually updated.

        Epochs are unsigned and only move forward (ADR-0006). With *held* the held filter's
        epoch and *new* the offered one's, either of which may be absent:

        - Nothing held: any filter applies, including epoch 0 and an epoch-less one.
        - Held is absent: a filter with an epoch (including 0) replaces it; an epoch-less
          one is a no-op.
        - Held is present: only a strictly greater epoch replaces it. An equal epoch is a
          no-op, the ordinary at-least-once re-delivery. A lower or absent epoch is
          refused, so a reordered or replayed push never downgrades the filter or the
          acknowledged epoch.

        A ``set`` that returns False keeps the held reference and changes no later
        comparison; it raises nothing and logs nothing. ``None`` counts as epoch-less.

        An equal epoch is never applied, even when its content differs. The server rewrites
        the current epoch in place when its Readiness flips Warming to Active, so whether a
        Probe should accept that flip at an equal epoch is an open question (#534); the
        store keeps its earlier behaviour until it is decided. After a server store
        reset, epochs restart from 1 and the store refuses them until the Probe
        restarts; restarting is the recovery.

        Mirrors the TypeScript reference.
        """
        with self._lock:
            held = self._current
            if held is not None and not _replaces(_epoch_of(held), _epoch_of(filter)):
                return False  # equal, older, or epoch-less: keep the held filter
            self._current = filter
            return True

    def should_refresh(self, new_epoch: Optional[int]) -> bool:
        """Report whether an announced epoch is strictly newer than the held one.

        No epoch held means refresh; no announced epoch means there is nothing to compare
        against, so do not refresh.

        S1 fix: this method inlines the epoch read via ``_epoch_of`` rather than calling
        ``self.epoch()`` (which would re-acquire ``self._lock`` and deadlock, since
        ``threading.Lock`` is non-reentrant).
        """
        with self._lock:
            held = _epoch_of(self._current)
            if held is None:
                return True  # no epoch held -> refresh
            if new_epoch is None:
                return False  # no new epoch to compare
            return new_epoch > held
