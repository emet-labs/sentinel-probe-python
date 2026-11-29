"""OTLP/HTTP protobuf export to Sentinel.

``POST /v1/traces`` carries ended spans. ``POST /v1/logs`` carries one
``ProducerCompletenessSignal``. Both send ``Content-Type: application/x-protobuf``
and ``x-sentinel-source-handle``, plus ``Authorization: Bearer`` when the client
holds a bearer token. The Decide RPC is not called.
"""

from __future__ import annotations

import collections
import email.utils
import logging
import queue
import random
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Deque, Optional

import httpx
from opentelemetry.sdk.trace import SpanProcessor

from sentinel_probe_sdk.emission.span_to_event import SpanRejected, event_from_ended_span
from sentinel_probe_sdk.filter.apply_filter import apply_filter
from sentinel_probe_sdk.int128 import from_big_int
from sentinel_probe_sdk.otlp.bearer import bearer_headers
from sentinel_probe_sdk.otlp.errors import DuplicateEventId, ExportError
from sentinel_probe_sdk.otlp.partial_success import (
    UndecodableResponse,
    rejected_spans,
    rejection_of,
)
from sentinel_probe_sdk.otlp.wire import encode_completeness_export, encode_trace_export

if TYPE_CHECKING:
    from sentinel_probe_sdk.emission.sequence import SequenceAllocator, Slot

_LOG = logging.getLogger(__name__)
_SEQUENCE_EPOCH = "sentinel.sequence.epoch"
_SEQUENCE_NUMBER = "sentinel.sequence.number"


class OtlpClient:
    """Posts uncompressed OTLP/HTTP protobuf to one Sentinel base URL."""

    def __init__(
        self,
        endpoint: str,
        source_handle: str,
        http_client: Optional[httpx.Client] = None,
        *,
        bearer_token: Optional[str] = None,
    ):
        """``bearer_token`` is the client credential this Probe presents as
        ``Authorization: Bearer`` when Sentinel requires API authentication
        (``SENTINEL_API_TOKENS_FILE``, #457). Omit it for a loopback Sentinel without a
        token file. A blank or non-``b64token`` value raises ``ValueError`` here.
        """
        if not endpoint:
            raise ValueError("OTLP endpoint is required")
        if not source_handle:
            raise ValueError("x-sentinel-source-handle is required")
        self._authorization = bearer_headers(bearer_token)
        self._endpoint = endpoint.rstrip("/")
        self._source_handle = source_handle
        self._client = http_client if http_client is not None else httpx.Client()
        self._owns_client = http_client is None

    @property
    def source_handle(self) -> str:
        return self._source_handle

    def export_span(self, span, *, allow_unattributed_remote_parent: bool = False) -> None:
        """Export one ended span. A refused span is not posted.

        ``allow_unattributed_remote_parent``: see ``ExportOptions``.
        """
        self._post(
            "/v1/traces",
            encode_trace_export(
                [span], allow_unattributed_remote_parent=allow_unattributed_remote_parent
            ),
        )

    def export_span_checked(self, span, *, allow_unattributed_remote_parent: bool = False) -> int:
        """Export one ended span and return Sentinel's ``rejected_spans`` (#461).

        The export succeeded only when this returns 0. A refused span, a non-200
        answer (``ExportError``, which carries the response body), or an undecodable
        answer (``UndecodableResponse``) raises.
        """
        body = encode_trace_export(
            [span], allow_unattributed_remote_parent=allow_unattributed_remote_parent
        )
        return rejected_spans(self._post("/v1/traces", body))

    def export_span_outcome(
        self, span, *, allow_unattributed_remote_parent: bool = False
    ) -> tuple[int, str]:
        """``export_span_checked`` that also returns ``partial_success.error_message``."""
        body = encode_trace_export(
            [span], allow_unattributed_remote_parent=allow_unattributed_remote_parent
        )
        return rejection_of(self._post("/v1/traces", body))

    def export_completeness(self, signal) -> None:
        """Export one producer completeness signal."""
        self._post("/v1/logs", encode_completeness_export(signal, self._source_handle))

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _post(self, path: str, payload: bytes) -> bytes:
        response = self._client.post(
            self._endpoint + path,
            content=payload,
            headers={
                **self._authorization,
                "Content-Type": "application/x-protobuf",
                "x-sentinel-source-handle": self._source_handle,
            },
        )
        if response.status_code != 200:
            raise ExportError(
                response.status_code,
                response.content,
                _retry_after_seconds(response.status_code, response.headers.get("Retry-After")),
            )
        return response.content


#: HTTP statuses the Probe SDK retry policy retries (``sdk/README.md``); every other
#: status is final. A transport error is retried too.
RETRYABLE_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})


def is_retryable(error: BaseException) -> bool:
    """Whether the retry policy retries ``error``: a transport error or a retryable status."""
    if isinstance(error, httpx.TransportError):
        return True
    return isinstance(error, ExportError) and error.status in RETRYABLE_STATUSES


def _retry_after_seconds(status: int, header: Optional[str]) -> Optional[float]:
    """``Retry-After`` (delta-seconds or an HTTP-date) in seconds; honored on 429 and 503 only."""
    if header is None or status not in (429, 503):
        return None
    text = header.strip()
    if text.isascii() and text.isdigit():
        return float(text)
    try:
        at = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if at.tzinfo is None:
        return None
    return max(0.0, at.timestamp() - time.time())


def retry_delay_seconds(
    attempt: int,
    base_seconds: float,
    cap_seconds: float,
    retry_after_seconds: Optional[float] = None,
    jitter: Callable[[], float] = random.random,
) -> float:
    """The wait after failed attempt ``attempt`` (1-based).

    Exponential (``base * 2**(attempt-1)``, at most ``cap``) with jitter (50-100% of the
    step), raised to the server's ``Retry-After`` when that asks for longer, and never
    longer than ``cap``.
    """
    step = min(cap_seconds, base_seconds * 2 ** (attempt - 1))
    delay = step * (0.5 + jitter() / 2)
    return min(cap_seconds, max(delay, retry_after_seconds or 0.0))


@dataclass
class ExportOptions:
    """How the span processor exports. Every field has a safe default.

    Attributes:
        allow_unattributed_remote_parent: Export a span whose parent is REMOTE and carries
            no ``sentinel.parent.event.id`` (its caller is not a Probe: a browser, curl, a
            harness, an uninstrumented service) as a causal ROOT. The caller's span id is
            left off the copy sent to Sentinel (the periphery refuses a parent span id with
            no parent Event id) and no edge is invented, so a Binding that needs the edge
            stays Inconclusive. A LOCAL parent without the id is still refused: the host owns
            that edge. Default ``False``.
        filter_store: A ``FilterStore`` (the ``ProbeClient``'s). While it holds an Event
            Filter, an Event no Specification selects is not exported and its slot is marked
            FILTERED. Only whole-Event drops apply on the span path; attribute projection does
            not (the span is sent untrimmed, which over-approximates and is sound). An empty
            store exports everything. Default ``None``.
        on_error: ``on_error(error)`` is called for every export failure: a refused span, a
            failed post, a rejection, a dropped Event. It runs on the exporter thread (or the
            ending thread when ``synchronous``) and may not raise: an exception it raises is
            swallowed. Failures are also logged, rate limited.
        synchronous: Export inside ``on_end`` on the ending thread instead of a worker.
            Still never raises. For tests and short-lived scripts. Default ``False``.
        queue_size: Capacity of the bounded queue between ``on_end`` and the worker.
            OVERFLOW POLICY: when the queue is full the newly ended Event is dropped, its
            slot is marked FAILED (so ``complete_through`` stays behind it and the Event is
            reported missing, never silently passed) and ``on_error`` is told. The ending
            thread never blocks. Default 4096.
        max_attempts: Attempts per Event (the first included) before its slot is FAILED.
            RETRY POLICY (the same in every Probe SDK, ``sdk/README.md``): a transport error
            (``httpx.TransportError``: connect, timeout, reset) and HTTP 408, 425, 429, 500,
            502, 503 and 504 are retried; every other HTTP status, a refused span and a
            rejection is final because a retry would fail the same way. A slot is marked
            EXPORTED only after a 200 with zero rejected spans, so ``complete_through`` never
            passes a failed or in-flight export. DUPLICATE EVENT ID POLICY: when Sentinel refuses a
            second delivery of an Event id it holds (``evidence_conflict`` /
            ``identity_conflict``), ``on_error`` receives ``DuplicateEventId`` (reason
            ``"duplicate-event-id"``), the slot stays FAILED, ``complete_through`` never
            passes it (missing evidence never looks complete) and nothing is retried; any
            other rejection (``slot_conflict``) also stays FAILED. Default 5.
        backoff_seconds: Base wait. The wait before attempt ``n + 1`` is
            ``backoff_seconds * 2**(n-1)`` with jitter (50-100% of the step), raised to a
            ``Retry-After`` the server sent on a 429 or 503, and never longer than
            ``max_backoff_seconds``. Default 0.1.
        max_backoff_seconds: Cap on every retry wait, ``Retry-After`` included. Default 5.
        failed_retry_interval_seconds: A span whose slot ended FAILED on a transport error is
            kept (up to ``max_retained_failed``, oldest evicted) and re-exported this often by
            the worker; success marks the slot EXPORTED, so ``complete_through`` catches up
            once Sentinel is reachable again. ``0`` turns the retry off. Default 15.
        max_failed_retry_rounds: Rounds before a retained span is given up (its slot stays
            FAILED). Default 8.
        max_retained_failed: Bound on retained FAILED spans. Default 1024.
        flush_timeout_seconds: How long ``shutdown`` waits for the queue to drain. Default 10.
    """

    allow_unattributed_remote_parent: bool = False
    filter_store: Any = None
    on_error: Optional[Callable[[BaseException], None]] = None
    synchronous: bool = False
    queue_size: int = 4096
    max_attempts: int = 5
    backoff_seconds: float = 0.1
    max_backoff_seconds: float = 5.0
    failed_retry_interval_seconds: float = 15.0
    max_failed_retry_rounds: int = 8
    max_retained_failed: int = 1024
    flush_timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        if self.queue_size < 1:
            raise ValueError("queue_size must be at least 1")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.backoff_seconds < 0 or self.max_backoff_seconds < 0:
            raise ValueError("backoff must not be negative")
        if self.failed_retry_interval_seconds < 0:
            raise ValueError("backoff and retry intervals must not be negative")
        if self.max_retained_failed < 0 or self.max_failed_retry_rounds < 0:
            raise ValueError("retention bounds must not be negative")


class RateLimitedLog:
    """Logs the first failure and then at most one line per interval, counting the rest."""

    def __init__(
        self,
        what: str,
        interval_seconds: float = 60.0,
        now: Callable[[], float] = time.monotonic,
        logger: Optional[logging.Logger] = None,
    ):
        self._what = what
        self._interval = interval_seconds
        self._now = now
        self._logger = logger or _LOG
        self._last: Optional[float] = None
        self._skipped = 0
        self._lock = threading.Lock()

    def __call__(self, detail: object) -> bool:
        """Log ``detail`` unless one was logged inside the interval. Reports whether it logged."""
        with self._lock:
            now = self._now()
            if self._last is not None and now - self._last < self._interval:
                self._skipped += 1
                return False
            skipped, self._skipped, self._last = self._skipped, 0, now
        suffix = f" ({skipped} similar suppressed)" if skipped else ""
        self._logger.warning("%s: %s%s", self._what, detail, suffix)
        return True


class _Retained:
    __slots__ = ("span", "slot", "rounds", "due")

    def __init__(self, span: Any, slot: Optional[Slot], due: float):
        self.span, self.slot, self.rounds, self.due = span, slot, 0, due


class _Dropped(Exception):
    """An Event that could not be queued."""


class OtlpSpanProcessor(SpanProcessor):
    """Exports each ended span to Sentinel without ever failing the host.

    ``on_end`` only enqueues. A worker thread posts spans one at a time, in order, from a
    bounded queue (see ``ExportOptions`` for the overflow, retry and flush policy). **Nothing
    raises out of ``on_start``, ``on_end``, ``force_flush`` or ``shutdown``**: a validation,
    encode or transport error marks the span's slot FAILED, goes to ``on_error`` and a rate
    limited log, and the request that ended the span carries on.

    With a ``sequence`` allocator (#461) each span gets ``sentinel.sequence.epoch`` and
    ``sentinel.sequence.number`` when it starts, unless it already carries both, and its slot
    is marked when its export resolves: EXPORTED only on HTTP 200 with zero rejected spans;
    FAILED on a refused span, a rejection, an undecodable answer or a failed post; FILTERED
    when the held Event Filter drops the Event. A FAILED slot blocks ``complete_through``
    until a retry exports it. Pass the sequence attributes at start or not at all: a slot
    stamped at start and then overwritten is never marked and holds its epoch open.

    Order at shutdown: ``force_flush()`` (drains the queue) and then the heartbeat's
    ``shutdown()`` (its final signal), so the signal sees the drained slots. ``shutdown()``
    here drains too and then closes the client.
    """

    def __init__(
        self,
        client: OtlpClient,
        sequence: Optional[SequenceAllocator] = None,
        options: Optional[ExportOptions] = None,
    ):
        self._client = client
        self._sequence = sequence
        self._options = options if options is not None else ExportOptions()
        self._log = RateLimitedLog("sentinel span export")
        self._queue: queue.Queue[Any] = queue.Queue(maxsize=self._options.queue_size)
        self._retained: Deque[_Retained] = collections.deque()
        self._retained_lock = threading.Lock()
        self._stop = threading.Event()
        self._closed = False
        self._thread: Optional[threading.Thread] = None
        if not self._options.synchronous:
            self._thread = threading.Thread(
                target=self._run, name="sentinel-span-export", daemon=True
            )
            self._thread.start()

    # ---- SpanProcessor -------------------------------------------------------------

    def on_start(self, span, parent_context=None) -> None:
        if self._sequence is None:
            return
        try:
            attributes = span.attributes or {}
            if _SEQUENCE_EPOCH in attributes and _SEQUENCE_NUMBER in attributes:
                return
            # C1 limit: a span the sampler drops never reaches on_start (OTel creates a
            # non-recording span), so its attempt is invisible here; keep the sampler always-on.
            # C1: first call of the hook entry, before any slot exists.
            self._sequence.note_attempt()
            slot = self._sequence.allocate()
            span.set_attribute(_SEQUENCE_EPOCH, slot.epoch)
            span.set_attribute(_SEQUENCE_NUMBER, slot.number)
        except Exception as error:  # noqa: BLE001 - the host's span must still start
            self._report(error)

    def on_end(self, span) -> None:
        try:
            slot = _slot_of(span)
            if self._options.synchronous:
                self._export_with_retries(span, slot, retain=True)
                return
            if self._closed:
                raise _Dropped("the span processor is shut down; Event not exported")
            try:
                self._queue.put_nowait((span, slot))
            except queue.Full:
                raise _Dropped(
                    f"export queue is full ({self._options.queue_size}); Event not exported"
                ) from None
        except Exception as error:  # noqa: BLE001 - never into host code
            self._mark(_slot_of_quietly(span), exported=False)
            self._report(error)

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        """Wait for queued exports to resolve. ``True`` when the queue drained in time."""
        if self._options.synchronous:
            return True
        deadline = time.monotonic() + timeout_millis / 1000
        while self._queue.unfinished_tasks and time.monotonic() < deadline:
            time.sleep(0.01)
        return not self._queue.unfinished_tasks

    def shutdown(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if self._thread is not None:
                self.force_flush(int(self._options.flush_timeout_seconds * 1000))
                self._stop.set()
                self._thread.join(timeout=2)
                self._fail_undrained()
            self._final_retry_pass()
        except Exception as error:  # noqa: BLE001 - shutdown never raises into the host
            self._report(error)
        finally:
            try:
                self._client.close()
            except Exception as error:  # noqa: BLE001
                self._report(error)

    # ---- worker --------------------------------------------------------------------

    def _run(self) -> None:
        while True:
            try:
                span, slot = self._queue.get(timeout=0.2)
            except queue.Empty:
                if self._stop.is_set():
                    return
                self._retry_due()
                continue
            try:
                if self._stop.is_set():  # the drain timed out: fail it rather than race shutdown
                    self._mark(slot, exported=False)
                    self._report(_Dropped("shut down before the Event was exported"))
                    continue
                self._export_with_retries(span, slot, retain=True)
            except Exception as error:  # noqa: BLE001 - the worker must not die
                self._mark(slot, exported=False)
                self._report(error)
            finally:
                self._queue.task_done()

    def _export_with_retries(self, span, slot: Optional[Slot], *, retain: bool) -> None:
        """Run attempts for one span; resolves its slot and reports a failure. Never raises."""
        options = self._options
        error: Optional[BaseException] = None
        for attempt in range(1, options.max_attempts + 1):
            try:
                self._attempt(span, slot)
                return
            except _Final as final:
                self._mark(slot, exported=False)
                self._report(final.error)
                return
            except _Filtered:
                return
            except Exception as failure:  # noqa: BLE001 - classified below
                error = failure
                if not is_retryable(failure):
                    self._mark(slot, exported=False)
                    self._report(failure)
                    return
                if attempt < options.max_attempts and self._sleep(
                    retry_delay_seconds(
                        attempt,
                        options.backoff_seconds,
                        options.max_backoff_seconds,
                        getattr(failure, "retry_after_seconds", None),
                    )
                ):
                    continue
                break
        self._mark(slot, exported=False)
        failed = RuntimeError(f"export of {_name(span)!r} failed: {error}")
        failed.__cause__ = error
        self._report(failed)
        if retain and slot is not None:
            self._retain(span, slot)

    def _attempt(self, span, slot: Optional[Slot]) -> None:
        """One export attempt. Raises ``_Final`` for a failure a retry cannot fix, ``_Filtered``
        when the Event Filter dropped the Event, any other exception for a retryable one."""
        allow = self._options.allow_unattributed_remote_parent
        try:
            event = event_from_ended_span(span, allow_unattributed_remote_parent=allow)
        except Exception as refused:  # noqa: BLE001
            raise _Final(refused) from refused
        dropped = self._filter_drop_epoch(event)
        if dropped is not None:
            if slot is not None and self._sequence is not None:
                self._sequence.mark_filtered(slot, dropped)
            raise _Filtered()
        try:
            rejected, message = self._client.export_span_outcome(
                span, allow_unattributed_remote_parent=allow
            )
        except UndecodableResponse as undecodable:
            raise _Final(
                RuntimeError(f"Sentinel's answer to a trace export does not decode: {undecodable}")
            ) from undecodable
        except ExportError as refused_export:
            if is_retryable(refused_export):
                raise  # a retryable status: the caller's retry policy decides
            raise _Final(refused_export) from refused_export
        except SpanRejected as refused_span:
            raise _Final(refused_span) from refused_span
        if rejected and DuplicateEventId.refused_by(message):
            # Deterministic refusal: not retried, and the slot stays FAILED (_Final marks it).
            raise _Final(DuplicateEventId(message))
        if rejected:
            raise _Final(RuntimeError(f"Sentinel rejected {rejected} span(s) of a trace export"))
        self._mark(slot, exported=True)

    def _filter_drop_epoch(self, event) -> Optional[int]:
        store = self._options.filter_store
        if store is None:
            return None
        held = store.get()
        if held is None:
            return None
        if apply_filter(event, held) is not None:
            return None
        return held.epoch if held.HasField("epoch") else 0

    # ---- FAILED-slot retry ---------------------------------------------------------

    def _retain(self, span, slot: Slot) -> None:
        options = self._options
        if options.failed_retry_interval_seconds <= 0 or options.max_retained_failed == 0:
            return
        entry = _Retained(span, slot, time.monotonic() + options.failed_retry_interval_seconds)
        with self._retained_lock:
            self._retained.append(entry)
            while len(self._retained) > options.max_retained_failed:
                self._retained.popleft()  # evicted: its slot stays FAILED

    def _retry_due(self) -> None:
        now = time.monotonic()
        with self._retained_lock:
            due = [entry for entry in self._retained if entry.due <= now]
            for entry in due:
                self._retained.remove(entry)
        for entry in due:
            if self._stop.is_set():
                self._give_back(entry)
                continue
            self._retry_one(entry)

    def _final_retry_pass(self) -> None:
        """At shutdown: one last attempt per retained span, so a recovered Sentinel hears it."""
        with self._retained_lock:
            entries = list(self._retained)
            self._retained.clear()
        for entry in entries:
            self._retry_one(entry, final=True)

    def _give_back(self, entry: _Retained) -> None:
        with self._retained_lock:
            self._retained.append(entry)

    def _retry_one(self, entry: _Retained, *, final: bool = False) -> None:
        entry.rounds += 1
        try:
            self._attempt(entry.span, entry.slot)
            return
        except _Filtered:
            return
        except _Final as refused:
            self._report(refused.error)
            return
        except Exception as failure:  # noqa: BLE001
            if not is_retryable(failure):
                self._report(failure)
                return
            self._log(f"retry of {_name(entry.span)!r} failed: {failure}")
        if final or entry.rounds >= self._options.max_failed_retry_rounds:
            return
        entry.due = time.monotonic() + self._options.failed_retry_interval_seconds
        self._give_back(entry)

    def _fail_undrained(self) -> None:
        """Spans still queued after the drain timeout are FAILED, not forgotten."""
        while True:
            try:
                _, slot = self._queue.get_nowait()
            except queue.Empty:
                return
            self._mark(slot, exported=False)
            self._report(_Dropped("shut down before the Event was exported"))
            self._queue.task_done()

    # ---- helpers -------------------------------------------------------------------

    def _sleep(self, seconds: float) -> bool:
        """Wait ``seconds``; ``False`` when shutdown began first (stop retrying)."""
        return not self._stop.wait(seconds) if seconds > 0 else not self._stop.is_set()

    def _mark(self, slot: Optional[Slot], *, exported: bool) -> None:
        if slot is None or self._sequence is None:
            return
        try:
            if exported:
                self._sequence.mark_exported(slot)
            else:
                self._sequence.mark_failed(slot)
        except Exception as error:  # noqa: BLE001
            self._report(error)

    def _report(self, error: BaseException) -> None:
        try:
            self._log(error)
        except Exception:  # noqa: BLE001, S110
            pass
        callback = self._options.on_error
        if callback is None:
            return
        try:
            callback(error)
        except Exception:  # noqa: BLE001, S110 - a host callback never breaks export
            pass


class _Final(Exception):
    """A failure a retry cannot fix."""

    def __init__(self, error: BaseException):
        super().__init__(str(error))
        self.error = error


class _Filtered(Exception):
    """The Event Filter dropped the Event."""


def _name(span) -> str:
    return str(getattr(span, "name", "span"))


def _slot_of_quietly(span) -> Optional[Slot]:
    try:
        return _slot_of(span)
    except Exception:  # noqa: BLE001
        return None


def producer_completeness_signal(
    *,
    sequence_epoch: int,
    reported_at_ns: int,
    filter_epoch: int,
    last_emitted: Optional[int] = None,
    complete_through: Optional[int] = None,
):
    """Build an active ``ProducerCompletenessSignal`` on the unix clock.

    ``reported_at_ns`` is the occurrence the caller supplies. This function does
    not read a clock. It sets ``activity_since`` to the report instant, so two
    reports are never a restatement; a periodic heartbeat uses
    ``sentinel_probe_sdk.otlp.heartbeat.build_completeness_signal``.
    """
    from sentinel.model.v1 import common_pb2

    signal = common_pb2.ProducerCompletenessSignal()
    signal.sequence_epoch = sequence_epoch
    if last_emitted is not None:
        signal.last_emitted = last_emitted
    if complete_through is not None:
        signal.complete_through = complete_through
    occurrence = _occurrence(reported_at_ns)
    signal.producer_reported_at.CopyFrom(occurrence)
    signal.acknowledged_filter_epoch = filter_epoch
    signal.activity = common_pb2.SourceActivityState.Value("SOURCE_ACTIVITY_STATE_ACTIVE")
    signal.activity_since.CopyFrom(occurrence)
    return signal


def _occurrence(nanoseconds: int):
    from sentinel.model.v1 import common_pb2

    occurrence = common_pb2.OccurrenceTime()
    occurrence.clock_domain_id = "unix"
    occurrence.nanoseconds.CopyFrom(from_big_int(nanoseconds))
    occurrence.uncertainty_nanoseconds = 0
    return occurrence


def _slot_of(span) -> Optional[Slot]:
    from sentinel_probe_sdk.emission.sequence import Slot

    attributes = span.attributes or {}
    epoch = attributes.get(_SEQUENCE_EPOCH)
    number = attributes.get(_SEQUENCE_NUMBER)
    if (
        isinstance(epoch, int)
        and isinstance(number, int)
        and not isinstance(epoch, bool)
        and not isinstance(number, bool)
        and epoch >= 0
        and number >= 0
    ):
        return Slot(epoch, number)
    return None
