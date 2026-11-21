"""Sequence allocator (#461): slots, marks, seal and roll. No wall clock."""

from __future__ import annotations

import threading

import pytest

from sentinel_probe_sdk.emission.sequence import (
    EPOCH_NOT_GREATER,
    SEQUENCE_MAX,
    SEQUENCE_OVERFLOW,
    FilteredRange,
    SequenceAllocator,
    SequenceError,
    Slot,
)

E = 1_794_000_000_000


class Clock:
    def __init__(self, ms: int):
        self.ms = ms

    def __call__(self) -> int:
        return self.ms * 1_000_000


def test_epoch_from_clock_and_override():
    allocator = SequenceAllocator(now_unix_ns=Clock(E))
    assert allocator.allocate() == Slot(E, 1)
    assert allocator.allocate() == Slot(E, 2)
    assert allocator.highest_allocated() == 2
    assert SequenceAllocator(now_unix_ns=Clock(E), epoch=42).allocate() == Slot(42, 1)


def test_restart_contract():
    assert SequenceAllocator(now_unix_ns=Clock(E - 60_000), previous_epoch=E).epoch() == E + 1
    assert SequenceAllocator(now_unix_ns=Clock(E + 60_000), previous_epoch=E).epoch() == E + 60_000
    for epoch in (100, 99):
        with pytest.raises(SequenceError) as error:
            SequenceAllocator(now_unix_ns=Clock(E), epoch=epoch, previous_epoch=100)
        assert error.value.code == EPOCH_NOT_GREATER
    assert SequenceAllocator(now_unix_ns=Clock(E), epoch=101, previous_epoch=100).epoch() == 101


def test_complete_through_is_the_contiguous_exported_prefix():
    allocator = SequenceAllocator(now_unix_ns=Clock(E))
    one, two, three = allocator.allocate(), allocator.allocate(), allocator.allocate()
    allocator.mark_exported(three)
    assert allocator.declaration().complete_through == 0
    allocator.mark_exported(one)
    assert allocator.declaration().complete_through == 1
    allocator.mark_failed(two)
    assert allocator.declaration().complete_through == 1
    allocator.mark_exported(two)
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.complete_through) == (3, 3)


def test_filtered_slots_never_advance():
    allocator = SequenceAllocator(now_unix_ns=Clock(E))
    slots = [allocator.allocate() for _ in range(6)]
    allocator.mark_filtered(slots[3], 4)
    allocator.mark_filtered(slots[1], 4)
    allocator.mark_filtered(slots[2], 4)
    allocator.mark_filtered(slots[4], 5)
    allocator.mark_exported(slots[0])
    allocator.mark_exported(slots[5])
    allocator.mark_exported(slots[1])  # filtered is terminal
    declared = allocator.declaration()
    assert declared.complete_through == 1
    assert declared.filtered == (FilteredRange(2, 4, 4), FilteredRange(5, 5, 5))


def test_unknown_and_terminal_marks_are_ignored():
    allocator = SequenceAllocator(now_unix_ns=Clock(E))
    one = allocator.allocate()
    allocator.mark_exported(Slot(E, 2))
    allocator.mark_exported(Slot(E + 1, 1))
    allocator.mark_filtered(Slot(E, 0), 1)
    assert allocator.declaration().complete_through == 0
    allocator.mark_exported(one)
    allocator.mark_failed(one)
    allocator.mark_filtered(one, 3)
    declared = allocator.declaration()
    assert declared.complete_through == 1 and declared.filtered == ()


def test_declare_seals_and_the_next_allocation_rolls():
    clock = Clock(E)
    allocator = SequenceAllocator(now_unix_ns=clock)
    allocator.mark_exported(allocator.allocate())
    allocator.declaration()  # read-only
    assert allocator.allocate() == Slot(E, 2)
    allocator.mark_exported(Slot(E, 2))
    declared = allocator.declare()
    assert (declared.last_emitted, declared.complete_through, declared.previous) == (2, 2, None)  # noqa: E501
    assert allocator.epoch() == E  # lazy
    assert allocator.allocate() == Slot(E + 1, 1)
    previous = allocator.declaration().previous
    assert (previous.epoch, previous.last_emitted, previous.complete_through) == (E, 2, 2)
    clock.ms = E + 60_000
    allocator.mark_exported(Slot(E + 1, 1))
    allocator.declare()
    assert allocator.allocate() == Slot(E + 60_000, 1)


def test_open_declare_does_not_seal_but_a_fresh_epoch_does():
    allocator = SequenceAllocator(now_unix_ns=Clock(E))
    allocator.allocate()
    allocator.declare()
    assert allocator.allocate() == Slot(E, 2)
    fresh = SequenceAllocator(now_unix_ns=Clock(E))
    declared = fresh.declare()
    assert (declared.last_emitted, declared.complete_through) == (0, 0)
    assert fresh.allocate() == Slot(E + 1, 1)


def test_allocation_past_the_maximum_is_refused():
    allocator = SequenceAllocator(now_unix_ns=Clock(E), epoch=SEQUENCE_MAX)
    allocator.declare()
    with pytest.raises(SequenceError) as error:
        allocator.allocate()
    assert error.value.code == SEQUENCE_OVERFLOW
    with pytest.raises(SequenceError):
        SequenceAllocator(now_unix_ns=Clock(E), epoch=SEQUENCE_MAX + 1)
    with pytest.raises(SequenceError):
        SequenceAllocator(now_unix_ns=Clock(E), epoch=-1)


def test_concurrent_allocate_and_declare():
    """Every slot is unique; none lands in an epoch already declared closed."""
    allocator = SequenceAllocator(now_unix_ns=Clock(E))
    closed = set()
    closed_lock = threading.Lock()
    stop = threading.Event()
    failures = []
    slots = []
    slots_lock = threading.Lock()

    def declarer():
        while not stop.is_set():
            declared = allocator.declare()
            if declared.complete_through == declared.last_emitted:
                with closed_lock:
                    closed.add(declared.epoch)

    def worker():
        for _ in range(300):
            with closed_lock:
                snapshot = set(closed)
            slot = allocator.allocate()
            if slot.epoch in snapshot:
                failures.append(slot)
            allocator.mark_exported(slot)
            with slots_lock:
                slots.append(slot)

    background = threading.Thread(target=declarer)
    background.start()
    workers = [threading.Thread(target=worker) for _ in range(6)]
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    stop.set()
    background.join()
    assert failures == []
    assert len(set(slots)) == len(slots) == 1800
