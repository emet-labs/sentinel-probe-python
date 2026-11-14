"""Completeness heartbeat (#461): coalescing, stop, shutdown and the schedule.

No test reads a wall clock or arms a real timer: the clock, the send function and
the scheduler's ``wait`` are injected.
"""

from __future__ import annotations

import queue
import threading

import pytest

from sentinel_probe_sdk.emission.sequence import SequenceAllocator
from sentinel_probe_sdk.otlp.heartbeat import (
    DEFAULT_HEARTBEAT_INTERVAL_MS,
    NOT_ACCEPTED,
    CompletenessHeartbeat,
    build_completeness_signal,
)

E = 1_794_000_000_000


def clock(ms: int = E):
    return lambda: ms * 1_000_000


class GatedSend:
    """Records each signal and blocks until the test releases it."""

    def __init__(self):
        self.sent = []
        self.arrived = queue.Queue()
        self.release = queue.Queue()

    def __call__(self, signal):
        self.sent.append(signal)
        self.arrived.put(signal)
        outcome = self.release.get()
        if outcome is not None:
            raise outcome


def waiters(heartbeat: CompletenessHeartbeat) -> bool:
    with heartbeat._coalesce:
        return heartbeat._queued is not None


def wait_until(predicate, event: threading.Event):
    # Yield to the other threads until predicate holds; arms no timer.
    while not predicate():
        event.wait(0)


def test_reports_during_a_send_coalesce_into_one_follow_up():
    gate = GatedSend()
    allocator = SequenceAllocator(now_unix_ns=clock())
    heartbeat = CompletenessHeartbeat(allocator, send=gate, now_unix_ns=clock(), interval_ms=0)
    one = allocator.allocate()
    results = {}
    first = threading.Thread(target=lambda: results.setdefault("first", heartbeat.report()))
    first.start()
    gate.arrived.get()
    allocator.mark_exported(one)
    joined = [
        threading.Thread(target=lambda i=i: results.setdefault(i, heartbeat.report()))
        for i in range(2)
    ]
    for thread in joined:
        thread.start()
    wait_until(lambda: waiters(heartbeat), threading.Event())
    assert len(gate.sent) == 1
    gate.release.put(None)
    first.join()
    gate.arrived.get()
    gate.release.put(None)
    for thread in joined:
        thread.join()
    assert [report.complete_through for report in results["first"]] == [0]
    assert [report.complete_through for report in results[0]] == [1]
    assert [report.complete_through for report in results[1]] == [1]
    assert len(gate.sent) == 2


def test_stop_sends_nothing_and_a_late_tick_is_inert():
    sent = []
    ticks = queue.Queue()
    heartbeat = CompletenessHeartbeat(
        SequenceAllocator(now_unix_ns=clock()),
        send=sent.append,
        now_unix_ns=clock(),
        wait=lambda _seconds: ticks.get(),
    )
    heartbeat.start()
    heartbeat.stop()
    ticks.put(False)  # a tick that arrives after stop
    ticks.put(True)
    heartbeat._thread.join()
    assert heartbeat.report() == []
    assert heartbeat.shutdown() == []
    assert sent == []


def test_shutdown_sends_one_final_report_after_a_running_one():
    gate = GatedSend()
    allocator = SequenceAllocator(now_unix_ns=clock())
    heartbeat = CompletenessHeartbeat(allocator, send=gate, now_unix_ns=clock(), interval_ms=0)
    one = allocator.allocate()
    results = {}
    running = threading.Thread(target=lambda: results.setdefault("running", heartbeat.report()))
    running.start()
    gate.arrived.get()
    allocator.mark_exported(one)
    final = threading.Thread(target=lambda: results.setdefault("final", heartbeat.shutdown()))
    final.start()
    wait_until(lambda: waiters(heartbeat), threading.Event())
    gate.release.put(None)
    gate.arrived.get()
    gate.release.put(None)
    running.join()
    final.join()
    (report,) = results["final"]
    assert (report.last_emitted, report.complete_through) == (1, 1)
    assert heartbeat.report() == []
    assert len(gate.sent) == 2


def test_the_schedule_reports_once_per_tick_and_never_after_stop():
    sent = []
    ticks = queue.Queue()
    reported = queue.Queue()
    intervals = []

    def wait(seconds):
        intervals.append(seconds)
        return ticks.get()

    def send(signal):
        sent.append(signal)
        reported.put(signal)

    allocator = SequenceAllocator(now_unix_ns=clock())
    allocator.allocate()
    heartbeat = CompletenessHeartbeat(allocator, send=send, now_unix_ns=clock(), wait=wait)
    heartbeat.start()
    heartbeat.start()
    ticks.put(False)
    reported.get()
    ticks.put(False)
    reported.get()
    heartbeat.stop()
    ticks.put(True)
    heartbeat._thread.join()
    assert len(sent) == 2
    assert intervals[0] == DEFAULT_HEARTBEAT_INTERVAL_MS / 1000


def test_interval_is_validated_and_zero_schedules_nothing():
    allocator = SequenceAllocator(now_unix_ns=clock())
    for interval in (999, 60_000, -1, 1.5, True):
        with pytest.raises(ValueError):
            CompletenessHeartbeat(allocator, send=lambda _s: None, interval_ms=interval)
    for interval in (1_000, 59_999):
        CompletenessHeartbeat(allocator, send=lambda _s: None, interval_ms=interval)
    manual = CompletenessHeartbeat(allocator, send=lambda _s: None, interval_ms=0)
    manual.start()
    assert manual._thread is None


def test_a_refused_send_is_reported_through_on_error():
    errors = []

    def refuse(_signal):
        raise RuntimeError("409 ReopenedClosedEpoch")

    allocator = SequenceAllocator(now_unix_ns=clock())
    allocator.allocate()
    heartbeat = CompletenessHeartbeat(
        allocator, send=refuse, now_unix_ns=clock(), interval_ms=0, on_error=errors.append
    )
    (report,) = heartbeat.report()
    assert not report.accepted and isinstance(report.error, RuntimeError)
    assert [error.code for error in errors] == [NOT_ACCEPTED]


def test_the_signal_sets_presence_on_zero():
    signal = build_completeness_signal(
        sequence_epoch=1,
        last_emitted=0,
        complete_through=0,
        acknowledged_filter_epoch=0,
        activity="active",
        reported_at_ns=0,
        activity_since_ns=0,
    )
    assert signal.HasField("last_emitted")
    assert signal.HasField("complete_through")
    assert signal.HasField("acknowledged_filter_epoch")
    signal.ClearField("producer_reported_at")
    signal.ClearField("activity_since")
    signal.ClearField("activity")
    assert signal.SerializeToString().hex() == "0801100018002800"


def test_stop_during_previous_epoch_suppresses_current_signal():
    allocator = SequenceAllocator(now_unix_ns=clock())
    one = allocator.allocate()
    allocator.mark_exported(one)
    allocator.declare()
    allocator.allocate()
    sent = []

    def send(signal):
        sent.append(signal.sequence_epoch)
        heartbeat.stop()

    heartbeat = CompletenessHeartbeat(allocator, send=send, now_unix_ns=clock(), interval_ms=0)
    reports = heartbeat.report()
    assert [report.sequence_epoch for report in reports] == [E]
    assert sent == [E]
    assert heartbeat.report() == []
