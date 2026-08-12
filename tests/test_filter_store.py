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


def test_equal_epoch_both_none():
    from sentinel_probe_sdk.client.filter_store import _equal_epoch

    assert _equal_epoch(None, None) is True


def test_equal_epoch_one_none():
    from sentinel_probe_sdk.client.filter_store import _equal_epoch

    assert _equal_epoch(None, 0) is False
    assert _equal_epoch(0, None) is False


def test_equal_epoch_equal():
    from sentinel_probe_sdk.client.filter_store import _equal_epoch

    assert _equal_epoch(0, 0) is True
    assert _equal_epoch(7, 7) is True
    assert _equal_epoch(2**64 - 1, 2**64 - 1) is True


def test_equal_epoch_different():
    from sentinel_probe_sdk.client.filter_store import _equal_epoch

    assert _equal_epoch(7, 8) is False
