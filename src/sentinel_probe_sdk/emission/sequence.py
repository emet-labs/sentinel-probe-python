"""Sequence allocator for one source (#461).

The allocator hands out ``(Sequence Epoch, sequence number)`` slots and tracks
what became of each one, so a completeness heartbeat can declare
``last_emitted`` (the highest number allocated) and ``complete_through`` (the
highest number below which every slot was exported successfully).

``complete_through`` never runs ahead of a successful export: it advances only
over EXPORTED slots, and an IN_FLIGHT, FAILED or FILTERED slot blocks it. A slot
the Event Filter dropped is FILTERED and does not advance ``complete_through``
until #542; its range is kept in ``filtered``.

A declared close (``complete_through == last_emitted``) seals the epoch:
Sentinel refuses an epoch that advances after its close. The next allocation
therefore opens ``max(epoch + 1, clock Unix ms)``. The roll is lazy, so an idle
source keeps its closed epoch until it emits again. One lock guards all state,
so an allocation and a ``declare()`` cannot interleave.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

#: The largest epoch or sequence number: OTLP carries them as ``int_value`` (int64).
SEQUENCE_MAX = (1 << 63) - 1

EPOCH_NOT_GREATER = "epoch-not-greater"
SEQUENCE_OVERFLOW = "sequence-overflow"
INVALID_EPOCH = "invalid-epoch"

_IN_FLIGHT = "in-flight"
_EXPORTED = "exported"
_FAILED = "failed"
_FILTERED = "filtered"


class SequenceError(ValueError):
    """A refused allocator construction or allocation. ``code`` is stable."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Slot:
    """One allocated ``(Sequence Epoch, sequence number)``."""

    epoch: int
    number: int


@dataclass(frozen=True)
class FilteredRange:
    """Contiguous slots the Event Filter dropped under one Filter epoch."""

    first: int
    last: int
    filter_epoch: int


@dataclass(frozen=True)
class EpochDeclaration:
    """What one Sequence Epoch declares."""

    epoch: int
    last_emitted: int
    complete_through: int


@dataclass(frozen=True)
class SequenceDeclaration:
    """The current epoch's declaration and the final one of the epoch before it."""

    epoch: int
    last_emitted: int
    complete_through: int
    filtered: Tuple[FilteredRange, ...]
    previous: Optional[EpochDeclaration]

    def current(self) -> EpochDeclaration:
        return EpochDeclaration(self.epoch, self.last_emitted, self.complete_through)


class SequenceAllocator:
    """Allocates sequence slots for one source and tracks their outcome.

    ``now_unix_ns`` is injected so no unit test reads a wall clock. ``epoch`` is a
    host-chosen first epoch; by default it is the clock's Unix milliseconds.
    ``previous_epoch`` is the last epoch of the previous run, if the host persisted
    it: the new epoch is then strictly greater even when the clock stepped back.
    Without it a backward clock step across a restart cannot be detected, and
    Sentinel refuses the regressed epoch.
    """

    def __init__(
        self,
        *,
        now_unix_ns: Callable[[], int] = time.time_ns,
        epoch: Optional[int] = None,
        previous_epoch: Optional[int] = None,
    ):
        self._now = now_unix_ns
        if previous_epoch is not None:
            _checked(previous_epoch, "previous_epoch")
        if epoch is not None:
            _checked(epoch, "epoch")
            if previous_epoch is not None and epoch <= previous_epoch:
                raise SequenceError(
                    EPOCH_NOT_GREATER,
                    f"epoch {epoch} is not greater than the previous epoch {previous_epoch}",
                )
            first = epoch
        elif previous_epoch is not None:
            first = max(self._clock_ms(), _successor(previous_epoch))
        else:
            first = self._clock_ms()
        self._lock = threading.Lock()
        self._epoch = _checked(first, "epoch")
        self._last = 0
        self._complete_through = 0
        self._sealed = False
        self._states: Dict[int, str] = {}
        self._filtered: Dict[int, int] = {}
        self._previous: Optional[EpochDeclaration] = None

    def allocate(self) -> Slot:
        """Allocate the next slot, first opening a new epoch if the current one is sealed."""
        with self._lock:
            if self._sealed:
                rolled = max(_successor(self._epoch), self._clock_ms())
                self._previous = EpochDeclaration(self._epoch, self._last, self._complete_through)
                self._epoch = _checked(rolled, "epoch")
                self._last = 0
                self._complete_through = 0
                self._states = {}
                self._filtered = {}
                self._sealed = False
            if self._last >= SEQUENCE_MAX:
                raise SequenceError(
                    SEQUENCE_OVERFLOW, f"sequence numbers in epoch {self._epoch} are exhausted"
                )
            self._last += 1
            self._states[self._last] = _IN_FLIGHT
            return Slot(self._epoch, self._last)

    def mark_exported(self, slot: Slot) -> None:
        """The slot's Event reached Sentinel: HTTP 2xx and zero rejected spans."""
        with self._lock:
            if self._pending(slot) in (_IN_FLIGHT, _FAILED):
                self._states[slot.number] = _EXPORTED
                while self._states.get(self._complete_through + 1) == _EXPORTED:
                    self._complete_through += 1
                    del self._states[self._complete_through]

    def mark_failed(self, slot: Slot) -> None:
        """The slot's export failed. It is not retried here."""
        with self._lock:
            if self._pending(slot) == _IN_FLIGHT:
                self._states[slot.number] = _FAILED

    def mark_filtered(self, slot: Slot, filter_epoch: int) -> None:
        """The Event Filter dropped the slot's Event under ``filter_epoch``."""
        with self._lock:
            if self._pending(slot) == _IN_FLIGHT:
                self._states[slot.number] = _FILTERED
                self._filtered[slot.number] = filter_epoch

    def epoch(self) -> int:
        with self._lock:
            return self._epoch

    def highest_allocated(self) -> int:
        with self._lock:
            return self._last

    def declaration(self) -> SequenceDeclaration:
        """Read-only snapshot."""
        with self._lock:
            return self._declaration()

    def declare(self) -> SequenceDeclaration:
        """Snapshot for a completeness signal; seals the epoch when it is a close."""
        with self._lock:
            declared = self._declaration()
            if self._complete_through == self._last:
                self._sealed = True
            return declared

    def _pending(self, slot: Slot) -> Optional[str]:
        if (
            slot.epoch != self._epoch
            or slot.number <= self._complete_through
            or slot.number > self._last
        ):
            return None
        return self._states.get(slot.number)

    def _declaration(self) -> SequenceDeclaration:
        return SequenceDeclaration(
            epoch=self._epoch,
            last_emitted=self._last,
            complete_through=self._complete_through,
            filtered=_ranges(self._filtered),
            previous=self._previous,
        )

    def _clock_ms(self) -> int:
        return max(self._now(), 0) // 1_000_000


def _checked(value: int, name: str) -> int:
    if value < 0:
        raise SequenceError(INVALID_EPOCH, f"{name} must not be negative")
    if value > SEQUENCE_MAX:
        raise SequenceError(SEQUENCE_OVERFLOW, f"{name} {value} is above {SEQUENCE_MAX}")
    return value


def _successor(epoch: int) -> int:
    if epoch >= SEQUENCE_MAX:
        raise SequenceError(SEQUENCE_OVERFLOW, f"epoch {epoch} has no successor")
    return epoch + 1


def _ranges(slots: Dict[int, int]) -> Tuple[FilteredRange, ...]:
    ranges: List[List[int]] = []
    for number in sorted(slots):
        filter_epoch = slots[number]
        if ranges and ranges[-1][1] + 1 == number and ranges[-1][2] == filter_epoch:
            ranges[-1][1] = number
        else:
            ranges.append([number, number, filter_epoch])
    return tuple(FilteredRange(first, last, epoch) for first, last, epoch in ranges)
