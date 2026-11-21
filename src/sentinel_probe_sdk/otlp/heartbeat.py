"""Periodic producer completeness for one source (#461).

Each report declares the allocator's epoch, ``last_emitted`` and
``complete_through``. Between reports with no change every field but
``producer_reported_at`` is identical, so Sentinel treats the heartbeat as a
restatement and writes no Verdict revision. ``producer_reported_at`` never goes
backwards and never precedes ``activity_since``, even when the clock steps back.

Before the first accepted signal of a new epoch, the previous epoch's final
declaration is restated once per report unless Sentinel already accepted it
under the current acknowledged Filter epoch. A heartbeat never regresses an
acknowledged Filter epoch within one Sequence Epoch: it sends nothing and
reports ``filter-epoch-regressed``.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Protocol, Tuple

from sentinel_probe_sdk.emission.sequence import EpochDeclaration, SequenceDeclaration
from sentinel_probe_sdk.int128 import from_big_int

UNIX_CLOCK_DOMAIN = "unix"
#: Default interval between reports. Sentinel's active-silence bound is 60 s.
DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000

FILTER_EPOCH_REGRESSED = "filter-epoch-regressed"
NOT_ACCEPTED = "not-accepted"

ACTIVE = "active"
IDLE = "idle"


class DeclarationSource(Protocol):
    """What a heartbeat declares from. A ``SequenceAllocator`` is one."""

    def declaration(self) -> SequenceDeclaration: ...

    def declare(self, sealed_at_ns: Optional[int] = None) -> SequenceDeclaration: ...


class HeartbeatError(Exception):
    """A refused signal or a regressed Filter epoch. ``code`` is stable."""

    def __init__(self, code: str, message: str, cause: Optional[BaseException] = None):
        super().__init__(message)
        self.code = code
        self.cause = cause


@dataclass(frozen=True)
class CompletenessReport:
    """One signal a report sent and whether Sentinel accepted it."""

    sequence_epoch: int
    last_emitted: int
    complete_through: int
    acknowledged_filter_epoch: int
    accepted: bool
    signal: Any
    error: Optional[BaseException] = None


def build_completeness_signal(
    *,
    sequence_epoch: int,
    last_emitted: int,
    complete_through: int,
    acknowledged_filter_epoch: int,
    activity: str,
    reported_at_ns: int,
    activity_since_ns: int,
    predecessor_epoch: Optional[int] = None,
    sealed_at_ns: Optional[int] = None,
    superseded: Optional[bool] = None,
    attempted: Optional[int] = None,
):
    """Build a ``ProducerCompletenessSignal``.

    The epoch-chain fields 8-11 stay unset when ``None``: an unset ``attempted``
    is a legacy row, never zero.

    ``last_emitted``, ``complete_through`` and ``acknowledged_filter_epoch`` are
    present even when zero; both times are in the ``unix`` clock domain with zero
    uncertainty. This function does not read a clock.
    """
    from sentinel.model.v1 import common_pb2

    signal = common_pb2.ProducerCompletenessSignal()
    signal.sequence_epoch = sequence_epoch
    signal.last_emitted = last_emitted
    signal.complete_through = complete_through
    signal.producer_reported_at.CopyFrom(_unix_time(reported_at_ns))
    signal.acknowledged_filter_epoch = acknowledged_filter_epoch
    signal.activity = common_pb2.SourceActivityState.Value(
        "SOURCE_ACTIVITY_STATE_INTENTIONALLY_IDLE"
        if activity == IDLE
        else "SOURCE_ACTIVITY_STATE_ACTIVE"
    )
    signal.activity_since.CopyFrom(_unix_time(activity_since_ns))
    if predecessor_epoch is not None:
        signal.predecessor_epoch = predecessor_epoch
    if sealed_at_ns is not None:
        signal.sealed_at.CopyFrom(_unix_time(sealed_at_ns))
    if superseded is not None:
        signal.superseded = superseded
    if attempted is not None:
        signal.attempted = attempted
    return signal


def _unix_time(nanoseconds: int):
    from sentinel.model.v1 import common_pb2

    occurrence = common_pb2.OccurrenceTime()
    occurrence.clock_domain_id = UNIX_CLOCK_DOMAIN
    occurrence.nanoseconds.CopyFrom(from_big_int(nanoseconds))
    occurrence.uncertainty_nanoseconds = 0
    return occurrence


class _Batch:
    def __init__(self):
        self.start = threading.Event()
        self.done = threading.Event()
        self.reports: List[CompletenessReport] = []


class CompletenessHeartbeat:
    """Sends producer completeness signals for one source.

    Args:
        source: the source's ``SequenceAllocator``.
        send: delivers one signal; returning normally means Sentinel accepted it,
            raising means it did not. ``OtlpClient.export_completeness`` fits.
        filter_epoch: returns the acknowledged Filter epoch, or ``None`` when no
            Filter is held, which sends 0. ``FilterStore.epoch`` fits.
        now_unix_ns: injected clock; defaults to ``time.time_ns``.
        interval_ms: 1 000 – 59 999, or 0 to schedule nothing and report only on
            ``report()``. Defaults to 15 000.
        wait: blocks for the given seconds and returns True when the heartbeat
            should stop; defaults to the stop event's ``wait``. Injected for tests.
        on_error: receives each ``HeartbeatError``.
    """

    def __init__(
        self,
        source: DeclarationSource,
        *,
        send: Callable[[Any], None],
        filter_epoch: Optional[Callable[[], Optional[int]]] = None,
        now_unix_ns: Callable[[], int] = time.time_ns,
        interval_ms: int = DEFAULT_HEARTBEAT_INTERVAL_MS,
        wait: Optional[Callable[[float], bool]] = None,
        on_error: Optional[Callable[[HeartbeatError], None]] = None,
    ):
        if (
            isinstance(interval_ms, bool)
            or not isinstance(interval_ms, int)
            or (interval_ms != 0 and not 1_000 <= interval_ms <= 59_999)
        ):
            raise ValueError(f"heartbeat interval must be 0 or 1000-59999 ms, got {interval_ms!r}")
        self._source = source
        self._send = send
        self._filter_epoch = filter_epoch
        self._now = now_unix_ns
        self._interval_ms = interval_ms
        self._quit = threading.Event()
        self._wait = wait if wait is not None else self._quit.wait
        self._on_error = on_error if on_error is not None else (lambda _error: None)

        self._lock = threading.Lock()
        self._idle = False
        self._activity_since = self._now()
        self._idle_mark: Tuple[int, int] = (-1, -1)
        self._last_reported_at = 0
        self._last_accepted: Optional[Tuple[int, int, int, int]] = None
        self._ack_floor: Dict[int, int] = {}
        self._stopped = False

        self._coalesce = threading.Lock()
        self._running = False
        self._queued: Optional[_Batch] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Report every interval on a daemon thread. Interval 0 schedules nothing."""
        if self._interval_ms == 0 or self._thread is not None or self._quit.is_set():
            return
        self._thread = threading.Thread(
            target=self._loop, name="sentinel-completeness-heartbeat", daemon=True
        )
        self._thread.start()

    def _loop(self) -> None:
        interval = self._interval_ms / 1000
        while not self._wait(interval):
            if self._quit.is_set():
                return
            self.report()

    def report(self) -> List[CompletenessReport]:
        """Declare and send.

        Reports run one at a time; a call made during a report causes exactly one
        more report after it, built when it starts, and every caller that joined
        it receives its reports.
        """
        with self._coalesce:
            if not self._running:
                self._running = True
                batch = _Batch()
                batch.start.set()
                runner = True
            elif self._queued is not None:
                batch = self._queued
                runner = False
            else:
                batch = _Batch()
                self._queued = batch
                runner = True
        if not runner:
            batch.done.wait()
            return batch.reports
        batch.start.wait()
        try:
            batch.reports = self._report_once()
        finally:
            batch.done.set()
            with self._coalesce:
                following = self._queued
                self._queued = None
                if following is None:
                    self._running = False
            if following is not None:
                following.start.set()
        return batch.reports

    def _report_once(self) -> List[CompletenessReport]:
        with self._lock:
            if self._stopped:
                return []
            ack = self._acknowledged()
            now = max(self._now(), self._last_reported_at, self._activity_since)
            self._last_reported_at = now
            # The report instant is the sealing instant (C2, C7): same clock, same step.
            declared = self._source.declare(now)
            if self._idle and self._idle_mark != (declared.epoch, declared.last_emitted):
                self._idle = False
                self._activity_since = now
            plan: List[Tuple[EpochDeclaration, bool]] = []
            previous = declared.previous
            accepted_current = (
                self._last_accepted is not None and self._last_accepted[0] == declared.epoch
            )
            if (
                previous is not None
                and not accepted_current
                and self._last_accepted
                != (previous.epoch, previous.last_emitted, previous.complete_through, ack)
                and ack >= self._ack_floor.get(previous.epoch, 0)
            ):
                plan.append((previous, True))
            regressed = ack < self._ack_floor.get(declared.epoch, 0)
            if not regressed:
                plan.append((declared.current(), False))
            signals = [self._signal(epoch, sup, ack, now) for epoch, sup in plan]
            floor = self._ack_floor.get(declared.epoch, 0)

        if regressed:
            self._on_error(
                HeartbeatError(
                    FILTER_EPOCH_REGRESSED,
                    f"acknowledged Filter epoch {ack} is below {floor} already sent "
                    f"for epoch {declared.epoch}",
                )
            )
        reports: List[CompletenessReport] = []
        for (epoch, _superseded), signal in zip(plan, signals):
            with self._lock:
                if self._stopped:
                    break
            error: Optional[BaseException] = None
            try:
                self._send(signal)
            except Exception as failure:  # any send failure is not accepted
                error = failure
            with self._lock:
                # Raised whatever the outcome: a timed-out send may still have landed.
                self._ack_floor[epoch.epoch] = max(self._ack_floor.get(epoch.epoch, 0), ack)
                if error is None:
                    self._last_accepted = (
                        epoch.epoch,
                        epoch.last_emitted,
                        epoch.complete_through,
                        ack,
                    )
            if error is not None:
                self._on_error(
                    HeartbeatError(
                        NOT_ACCEPTED,
                        f"completeness signal for epoch {epoch.epoch} was not accepted",
                        error,
                    )
                )
            reports.append(
                CompletenessReport(
                    sequence_epoch=epoch.epoch,
                    last_emitted=epoch.last_emitted,
                    complete_through=epoch.complete_through,
                    acknowledged_filter_epoch=ack,
                    accepted=error is None,
                    signal=signal,
                    error=error,
                )
            )
        with self._lock:
            # Only the current epoch and its predecessor can be sent again.
            keep = {declared.epoch} | ({previous.epoch} if previous is not None else set())
            for epoch in list(self._ack_floor):
                if epoch not in keep:
                    del self._ack_floor[epoch]
        return reports

    def _acknowledged(self) -> int:
        if self._filter_epoch is None:
            return 0
        value = self._filter_epoch()
        return 0 if value is None else value

    def _signal(self, declared: EpochDeclaration, superseded: bool, ack: int, now: int):
        return build_completeness_signal(
            sequence_epoch=declared.epoch,
            last_emitted=declared.last_emitted,
            complete_through=declared.complete_through,
            acknowledged_filter_epoch=ack,
            activity=IDLE if self._idle else ACTIVE,
            reported_at_ns=now,
            activity_since_ns=self._activity_since,
            predecessor_epoch=declared.predecessor_epoch,
            sealed_at_ns=declared.sealed_at_ns,
            # Only a re-declaration of an epoch already rolled past; never False.
            superseded=True if superseded else None,
            attempted=declared.attempted,
        )

    def declare_idle(self) -> None:
        """The source is intentionally idle; the next allocation ends it."""
        with self._lock:
            if self._idle:
                return
            self._idle = True
            self._activity_since = max(self._now(), self._last_reported_at)
            declared = self._source.declaration()
            self._idle_mark = (declared.epoch, declared.last_emitted)

    def declare_active(self) -> None:
        """End an intentional idle."""
        with self._lock:
            if not self._idle:
                return
            self._idle = False
            self._activity_since = max(self._now(), self._last_reported_at)

    def stop(self) -> None:
        """Go silent: end the schedule and send nothing more."""
        self._quit.set()
        with self._lock:
            self._stopped = True

    def shutdown(self) -> List[CompletenessReport]:
        """End the schedule, send one final report after any running one, then stop.

        The final signal is a close only if nothing is unresolved.
        """
        self._quit.set()
        reports = self.report()
        with self._lock:
            self._stopped = True
        return reports
