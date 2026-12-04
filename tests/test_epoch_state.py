"""The epoch state file carries a sealed epoch across a restart (EME-490)."""

from __future__ import annotations

import pytest

from sentinel_probe_sdk.emission.sequence import SequenceAllocator
from sentinel_probe_sdk.otlp.epoch_state import save_sealed_epoch, take_sealed_epoch
from sentinel_probe_sdk.otlp.heartbeat import CompletenessHeartbeat


def accept(_signal):
    return None


def refuse(_signal):
    raise RuntimeError("refused")


def run(path, send):
    """One process lifetime: take the state, emit one Event, shut down."""
    previous = take_sealed_epoch(path)
    allocator = SequenceAllocator(previous_epoch=previous)
    heartbeat = CompletenessHeartbeat(allocator, send=send, interval_ms=0)
    allocator.mark_exported(allocator.allocate())
    epoch = allocator.declaration().epoch
    reports = heartbeat.shutdown()
    return epoch, previous, save_sealed_epoch(path, allocator.declaration(), reports)


def test_an_accepted_sealed_epoch_is_carried_into_the_next_run_once(tmp_path):
    path = tmp_path / "epoch"

    first, predecessor, saved = run(path, accept)
    assert predecessor is None and saved

    # Sentinel refuses the next run's close: nothing is left to claim.
    second, predecessor, saved = run(path, refuse)
    assert predecessor == first and second > first and not saved
    assert not path.exists()

    assert run(path, accept)[1] is None


def test_an_epoch_with_an_unexported_slot_is_not_saved(tmp_path):
    path = tmp_path / "epoch"
    allocator = SequenceAllocator()
    heartbeat = CompletenessHeartbeat(allocator, send=accept, interval_ms=0)
    allocator.allocate()
    reports = heartbeat.shutdown()

    assert not save_sealed_epoch(path, allocator.declaration(), reports)
    assert not path.exists()


def test_an_unreadable_file_is_refused_and_removed(tmp_path):
    path = tmp_path / "epoch"
    path.write_text("0\n")

    with pytest.raises(ValueError):
        take_sealed_epoch(path)
    assert take_sealed_epoch(path) is None
