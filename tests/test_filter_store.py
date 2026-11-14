"""test_filter_store — mirrors sdk/go/client/filterstore_test.go.

The S1 deadlock fix is exercised by ``test_should_refresh_*``: those tests would hang if
``should_refresh`` called ``self.epoch()`` within the lock.
"""

import threading

from sentinel.model.v1 import filter_pb2

from sentinel_probe_sdk.client.filter_store import FilterStore


def _make_filter(epoch=None):
    f = filter_pb2.EventFilter()
    if epoch is not None:
        f.epoch = epoch
    return f


def test_get_is_none_before_first_set():
    store = FilterStore()
    assert store.get() is None
    assert store.epoch() is None


def test_set_first_swaps_reference():
    store = FilterStore()
    f = _make_filter(5)
    assert store.set(f) is True
    assert store.get() is f
    assert store.epoch() == 5


def test_set_unchanged_epoch_is_no_op():
    store = FilterStore()
    first = _make_filter(5)
    store.set(first)
    assert store.set(_make_filter(5)) is False
    assert store.get() is first


def test_set_compares_epochs_by_value():
    store = FilterStore()
    store.set(_make_filter(5))
    assert store.set(_make_filter(5)) is False  # same value, different object


def test_set_changed_epoch_swaps():
    store = FilterStore()
    store.set(_make_filter(5))
    next_f = _make_filter(6)
    assert store.set(next_f) is True
    assert store.get() is next_f


def test_epoch_zero_is_present():
    store = FilterStore(_make_filter(0))
    epoch = store.epoch()
    assert epoch is not None
    assert epoch == 0
    assert store.should_refresh(0) is False
    assert store.should_refresh(1) is True
    assert store.set(_make_filter(0)) is False


def test_set_on_filter_without_epoch():
    store = FilterStore()
    assert store.set(_make_filter()) is True  # first set updates
    assert store.epoch() is None
    assert store.set(_make_filter()) is False  # second epochless set is a no-op
    assert store.set(_make_filter(0)) is True  # absent -> 0 is an update


def test_should_refresh_with_no_filter_held():
    store = FilterStore()
    assert store.should_refresh(None) is True
    assert store.should_refresh(1) is True


def test_should_refresh_with_no_announced_epoch():
    store = FilterStore(_make_filter(5))
    assert store.should_refresh(None) is False


def test_should_refresh_compares_epochs():
    store = FilterStore(_make_filter(5))
    assert store.should_refresh(6) is True
    assert store.should_refresh(5) is False


def test_epoch_returns_value_not_reference():
    """Python ints are immutable, so this is trivially true — but test for parity."""
    store = FilterStore(_make_filter(5))
    epoch = store.epoch()
    assert epoch == 5
    assert store.epoch() == 5


def test_snapshot_survives_mid_flow_set():
    store = FilterStore()
    first = _make_filter(5)
    store.set(first)
    snapshot = store.get()
    store.set(_make_filter(6))
    assert snapshot is first
    assert store.get() is not first
    assert snapshot.epoch == 5


def test_concurrent_get_set():
    """Run under pytest; the GIL + threading.Lock makes this safe."""
    store = FilterStore(_make_filter(0))
    errors = []

    def writer(base):
        for i in range(200):
            store.set(_make_filter(base * 200 + i + 1))

    def reader():
        for _ in range(200):
            snapshot = store.get()
            if snapshot is None:
                errors.append("Get returned None after seeding")
                return
            first = snapshot.epoch
            if snapshot.epoch != first:
                errors.append("held filter changed under reader")
                return
            store.epoch()

    threads = []
    for w in range(4):
        threads.append(threading.Thread(target=writer, args=(w,)))
    for _ in range(8):
        threads.append(threading.Thread(target=reader))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []


def test_replaces_table():
    from sentinel_probe_sdk.client.filter_store import _replaces

    assert _replaces(None, None) is False
    assert _replaces(None, 0) is True
    assert _replaces(0, None) is False
    assert _replaces(0, 0) is False
    assert _replaces(7, 7) is False
    assert _replaces(7, 8) is True
    assert _replaces(8, 7) is False
    assert _replaces(2**63, 2**64 - 1) is True
    assert _replaces(2**64 - 1, 2**63) is False


def test_first_set_applies_any_epoch():
    for epoch in (7, 0, None):
        store = FilterStore()
        first = _make_filter(epoch)
        assert store.set(first) is True
        assert store.get() is first


def test_lower_epoch_is_refused_and_held_filter_kept():
    store = FilterStore()
    held = _make_filter(5)
    store.set(held)
    assert store.set(_make_filter(4)) is False
    assert store.set(_make_filter(0)) is False
    assert store.get() is held
    assert store.epoch() == 5


def test_epochless_after_epoch_bearing_is_refused():
    for epoch in (5, 0):
        held = _make_filter(epoch)
        store = FilterStore(held)
        assert store.set(_make_filter()) is False
        assert store.set(None) is False
        assert store.get() is held


def test_higher_epoch_after_zero_replaces():
    store = FilterStore(_make_filter(0))
    one = _make_filter(1)
    assert store.set(one) is True
    assert store.get() is one


def test_unsigned_epoch_order():
    store = FilterStore()
    for epoch in (2**63 - 1, 2**63, 2**64 - 1):
        assert store.set(_make_filter(epoch)) is True
    top = store.get()
    assert store.set(_make_filter(2**63)) is False
    assert store.get() is top


def test_seeded_store_refuses_regression():
    seed = _make_filter(9)
    store = FilterStore(seed)
    assert store.set(_make_filter(8)) is False
    assert store.get() is seed


def test_refusal_does_not_move_later_comparisons():
    store = FilterStore(_make_filter(5))
    assert store.set(_make_filter(2)) is False
    assert store.set(_make_filter(3)) is False
    assert store.should_refresh(4) is False
    six = _make_filter(6)
    assert store.set(six) is True
    assert store.get() is six


def test_should_refresh_only_for_a_newer_epoch():
    store = FilterStore(_make_filter(5))
    assert store.should_refresh(4) is False
    assert store.should_refresh(5) is False
    assert store.should_refresh(6) is True
    assert FilterStore(_make_filter()).should_refresh(1) is True
    high = FilterStore(_make_filter(2**63))
    assert high.should_refresh(2**63 - 1) is False
    assert high.should_refresh(2**64 - 1) is True


def test_concurrent_sets_end_at_the_highest_epoch():
    writers, per_writer = 8, 100
    store = FilterStore()
    errors = []
    done = threading.Event()

    def observer():
        last = -1
        while not done.is_set():
            epoch = store.epoch()
            if epoch is not None:
                if epoch < last:
                    errors.append(f"epoch went from {last} to {epoch}")
                    return
                last = epoch

    def writer(offset):
        for i in range(per_writer, 0, -1):
            store.set(_make_filter((i - 1) * writers + offset + 1))

    watcher = threading.Thread(target=observer)
    watcher.start()
    threads = [threading.Thread(target=writer, args=(w,)) for w in range(writers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    done.set()
    watcher.join()
    assert errors == []
    assert store.epoch() == writers * per_writer
