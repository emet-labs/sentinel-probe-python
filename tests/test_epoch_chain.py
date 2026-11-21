"""SDK obligations C1-C7 of formal/wire-spec.md section 5 on the allocator and heartbeat."""

from __future__ import annotations

import pytest
from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.emission.sequence import (
    SEQUENCE_MAX,
    SequenceAllocator,
    SequenceDeclaration,
    SequenceError,
    Slot,
)
from sentinel_probe_sdk.int128 import to_big_int
from sentinel_probe_sdk.otlp.heartbeat import CompletenessHeartbeat, build_completeness_signal

E = 1_794_000_000_000
MS = 1_000_000


class Clock:
    def __init__(self, ms: int = E):
        self.ms = ms

    def __call__(self) -> int:
        return self.ms * MS


def hook_entry(allocator: SequenceAllocator) -> Slot:
    """One hook entry: the attempt first (C1), then the slot."""
    allocator.note_attempt()
    return allocator.allocate()


# C1 -------------------------------------------------------------------------


def test_note_attempt_counts_before_any_slot_exists():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    assert allocator.declaration().attempted == 0
    allocator.note_attempt()
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.attempted) == (0, 1)


def test_allocate_never_counts_an_attempt():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    allocator.allocate()
    allocator.allocate()
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.attempted) == (2, 0)


def test_attempted_tracks_last_emitted_when_every_entry_allocates():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    for _ in range(5):
        hook_entry(allocator)
    declared = allocator.declaration()
    assert (declared.last_emitted, declared.attempted) == (5, 5)


def test_a_lost_attempt_shows_attempted_above_last_emitted():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    hook_entry(allocator)
    allocator.note_attempt()  # entry two failed before reaching allocate()
    declared = allocator.declaration()
    assert (declared.attempted, declared.last_emitted) == (2, 1)


def test_note_attempt_rolls_a_sealed_epoch_as_allocate_would_then_counts_there():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    slot = hook_entry(allocator)
    allocator.mark_exported(slot)
    allocator.declare()  # closes and seals
    clock.ms = E + 25
    allocator.note_attempt()  # the lost attempt: nothing is ever allocated for it
    assert allocator.epoch() == E + 25
    declared = allocator.declaration()
    assert (declared.epoch, declared.last_emitted, declared.attempted) == (E + 25, 0, 1)
    assert declared.predecessor_epoch == E
    assert declared.previous.epoch == E
    assert (declared.previous.last_emitted, declared.previous.attempted) == (1, 1)
    # The allocation that follows lands in the already-rolled epoch.
    assert allocator.allocate() == Slot(E + 25, 1)


def test_an_unformable_rollover_changes_nothing():
    allocator = SequenceAllocator(now_unix_ns=Clock(), epoch=SEQUENCE_MAX)
    allocator.declare()
    with pytest.raises(SequenceError):
        allocator.note_attempt()
    assert allocator.declaration().attempted == 0


# C2 -------------------------------------------------------------------------


def test_sealed_at_is_absent_while_open_and_set_by_the_first_closing_declaration():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    slot = hook_entry(allocator)
    assert allocator.declare().sealed_at_ns is None
    allocator.mark_exported(slot)
    clock.ms = E + 7
    assert allocator.declare().sealed_at_ns == (E + 7) * MS


def test_a_heartbeat_between_note_attempt_and_allocate_does_not_seal():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    allocator.note_attempt()  # hook entry begun, allocate() pending
    during = allocator.declare()
    assert during.sealed_at_ns is None
    assert (during.last_emitted, during.complete_through, during.attempted) == (0, 0, 1)
    assert allocator.allocate() == Slot(E, 1)
    assert allocator.declare().sealed_at_ns is None


def test_the_epoch_stays_open_with_complete_through_equal_last_while_attempted_is_above_last():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    first = hook_entry(allocator)
    allocator.note_attempt()  # second entry pending
    allocator.mark_exported(first)
    open_row = allocator.declare()
    assert (open_row.last_emitted, open_row.complete_through, open_row.attempted) == (1, 1, 2)
    assert open_row.sealed_at_ns is None
    second = allocator.allocate()
    assert second == Slot(E, 2)
    allocator.mark_exported(second)
    closed = allocator.declare()
    assert closed.sealed_at_ns is not None  # first declaration after the pending allocate
    assert closed.attempted == closed.last_emitted


def test_a_lost_attempt_keeps_the_epoch_open_so_a_sealed_epoch_never_has_attempted_above_last():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    slot = hook_entry(allocator)
    allocator.note_attempt()  # fails before allocate(), forever
    allocator.mark_exported(slot)
    for _ in range(3):
        d = allocator.declare()
        assert d.sealed_at_ns is None and d.attempted > d.last_emitted


def test_an_idle_epoch_with_no_attempts_still_seals():
    clock = Clock()
    assert SequenceAllocator(now_unix_ns=clock).declare().sealed_at_ns == E * MS


def test_sealed_at_takes_the_callers_report_instant():
    allocator = SequenceAllocator(now_unix_ns=Clock())
    assert allocator.declare(123).sealed_at_ns == 123


def test_sealed_at_never_moves_across_idle_redeclarations():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    first = allocator.declare().sealed_at_ns
    clock.ms = E + 5_000
    assert allocator.declare(clock.ms * MS).sealed_at_ns == first
    clock.ms = E + 9_000
    assert allocator.declare().sealed_at_ns == first


# C3 -------------------------------------------------------------------------


def test_a_roll_chains_predecessor_epoch_and_keeps_the_closing_declaration():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    slot = hook_entry(allocator)
    allocator.mark_exported(slot)
    closing = allocator.declare()
    clock.ms = E + 10
    hook_entry(allocator)
    clock.ms = E + 20
    hook_entry(allocator)
    declared = allocator.declaration()
    assert declared.predecessor_epoch == E
    previous = declared.previous
    assert (previous.epoch, previous.last_emitted, previous.complete_through) == (E, 1, 1)
    assert previous.predecessor_epoch is None
    assert previous.sealed_at_ns == closing.sealed_at_ns
    assert previous.attempted == 1


def test_three_epochs_form_a_chain():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    epochs = []
    for _ in range(3):
        clock.ms += 10
        slot = hook_entry(allocator)
        epochs.append(slot.epoch)
        allocator.mark_exported(slot)
        allocator.declare()
    declared = allocator.declaration()
    assert declared.predecessor_epoch == epochs[1]
    assert declared.previous.epoch == epochs[1]
    assert declared.previous.predecessor_epoch == epochs[0]


# C4 -------------------------------------------------------------------------


def test_predecessor_epoch_is_set_only_when_a_previous_epoch_is_persisted():
    persisted = SequenceAllocator(now_unix_ns=Clock(), previous_epoch=E - 1_000)
    assert persisted.declaration().predecessor_epoch == E - 1_000
    assert SequenceAllocator(now_unix_ns=Clock()).declaration().predecessor_epoch is None


def test_attempted_is_not_persisted_across_a_restart():
    first = SequenceAllocator(now_unix_ns=Clock())
    first.note_attempt()
    first.note_attempt()
    second = SequenceAllocator(now_unix_ns=Clock(), previous_epoch=first.epoch())
    assert second.declaration().attempted == 0


# heartbeat --------------------------------------------------------------------


def heartbeat_over(source, clock):
    sent = []

    def send(signal):
        sent.append(signal)
        raise RuntimeError("refused")  # never accepted: every closing row is re-sent

    heartbeat = CompletenessHeartbeat(
        source, send=send, now_unix_ns=clock, interval_ms=0, on_error=lambda _error: None
    )
    return heartbeat, sent


def test_the_heartbeat_emits_the_four_fields_and_resends_the_closing_row_unchanged():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    heartbeat, sent = heartbeat_over(allocator, clock)
    slot = hook_entry(allocator)
    allocator.mark_exported(slot)
    heartbeat.report()
    closing = sent[0]
    assert closing.attempted == 1 and closing.HasField("attempted")
    assert not closing.HasField("predecessor_epoch")
    assert not closing.HasField("superseded")
    sealed_at = to_big_int(closing.sealed_at.nanoseconds)
    assert sealed_at == E * MS

    clock.ms = E + 10
    hook_entry(allocator)
    sent.clear()
    heartbeat.report()
    resend, current = sent
    assert resend.sequence_epoch == E and resend.attempted == 1
    assert resend.superseded is True
    assert to_big_int(resend.sealed_at.nanoseconds) == sealed_at
    assert not resend.HasField("predecessor_epoch")
    assert current.sequence_epoch == E + 10
    assert (current.predecessor_epoch, current.attempted) == (E, 1)
    assert not current.HasField("sealed_at") and not current.HasField("superseded")

    # A second re-send changes nothing but the report instant.
    clock.ms = E + 17
    sent.clear()
    heartbeat.report()
    again = sent[0]
    assert again.superseded is True and again.attempted == 1
    assert to_big_int(again.sealed_at.nanoseconds) == sealed_at
    assert to_big_int(again.producer_reported_at.nanoseconds) == (E + 17) * MS


def test_c7_sealed_at_is_never_after_a_later_row_even_when_the_clock_steps_back():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    heartbeat, sent = heartbeat_over(allocator, clock)
    heartbeat.report()
    clock.ms = E - 500
    heartbeat.report()
    clock.ms = E + 40
    heartbeat.report()
    sealed_at = to_big_int(sent[0].sealed_at.nanoseconds)
    for row in sent:
        assert sealed_at <= to_big_int(row.producer_reported_at.nanoseconds)
        assert to_big_int(row.sealed_at.nanoseconds) == sealed_at


def test_sealed_at_is_read_from_the_rows_own_report_clock():
    clock = Clock()
    allocator = SequenceAllocator(now_unix_ns=clock)
    heartbeat, sent = heartbeat_over(allocator, clock)
    heartbeat.report()
    assert to_big_int(sent[0].sealed_at.nanoseconds) == to_big_int(
        sent[0].producer_reported_at.nanoseconds
    )
    assert sent[0].sealed_at.clock_domain_id == "unix"


def test_a_source_without_the_fields_yields_a_legacy_row():
    class Legacy:
        def declaration(self):
            return SequenceDeclaration(
                epoch=E, last_emitted=1, complete_through=1, filtered=(), previous=None
            )

        def declare(self, sealed_at_ns=None):
            return self.declaration()

    heartbeat, sent = heartbeat_over(Legacy(), Clock())
    heartbeat.report()
    decoded = common_pb2.ProducerCompletenessSignal()
    decoded.ParseFromString(sent[0].SerializeToString())
    for field in ("attempted", "sealed_at", "predecessor_epoch", "superseded"):
        assert not decoded.HasField(field), field


def test_the_builder_leaves_absent_fields_unset_and_sets_present_zeros():
    base = dict(
        sequence_epoch=1,
        last_emitted=0,
        complete_through=0,
        acknowledged_filter_epoch=0,
        activity="active",
        reported_at_ns=5,
        activity_since_ns=5,
    )
    bare = build_completeness_signal(**base)
    assert not bare.HasField("attempted")
    full = build_completeness_signal(
        **base, attempted=0, predecessor_epoch=0, sealed_at_ns=5, superseded=True
    )
    decoded = common_pb2.ProducerCompletenessSignal()
    decoded.ParseFromString(full.SerializeToString())
    assert decoded.HasField("attempted") and decoded.attempted == 0
    assert decoded.HasField("predecessor_epoch") and decoded.predecessor_epoch == 0
    assert decoded.sealed_at.clock_domain_id == "unix"
    assert decoded.superseded is True
