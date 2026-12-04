"""Loopback OTLP log receiver.

Binds ``127.0.0.1`` by default and serves ``POST /v1/logs``. A containerised Probe passes
``host="0.0.0.0"`` (and a fixed ``port``) so Sentinel can reach it across the container
network; that exposes an unauthenticated listener, so bind the narrowest interface the
network needs. Identity and gzip are accepted.
Verdict, EventFilter, and DecideResponse are decoded. An unspecified decision
action is an error. The gate waits here instead of dialing Decide.
"""

from __future__ import annotations

import gzip
import ipaddress
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, List, Optional, Set

from sentinel_probe_sdk.enforcement.budget import remaining_budget_ns, wait_slice_ns
from sentinel_probe_sdk.otlp.errors import (
    DecisionTimeout,
    LogReceiverClosed,
    RejectedLog,
    UnspecifiedDecisionAction,
    UnsupportedEncoding,
)
from sentinel_probe_sdk.otlp.wire import DECIDE_TYPE, FILTER_TYPE, VERDICT_TYPE, decode_return_logs

_MISSING = object()
_WAIT_CEILING_NS = 50_000_000
# A remaining budget under 1 ms counts as elapsed (#536): TypeScript and Elixir timers
# cannot wait less, and waiting past the budget is worse than failing early.
_MIN_WAIT_NS = 1_000_000


class LogReceiver:
    """The Probe's return path for OTLP logs."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        now_ns: Optional[Callable[[], int]] = None,
    ):
        """Bind ``host:port`` (default loopback, any free port). ``port`` 0 picks one.

        ``now_ns`` is the monotonic clock a decision wait reads, defaulting to
        ``time.monotonic_ns``. A test passes its own so no wait reads a wall clock.
        """
        if not host:
            raise ValueError("the log receiver host must not be empty")
        if not 0 <= port <= 65535:
            raise ValueError("the log receiver port must be 0..65535")
        self._now_ns = now_ns if now_ns is not None else _monotonic_ns
        self._lock = threading.Lock()
        self._verdicts = []
        self._filters = []
        self._listeners: List[Callable] = []
        self._ready = {}
        self._waiters: Dict[str, Set[threading.Event]] = {}
        self._closed = False
        server_class = _Server6 if _is_ipv6(host) else _Server4
        self._httpd = server_class((host, port), _Handler)
        self._httpd.receiver = self
        bound_host, bound_port = self._httpd.server_address[:2]
        self._address = (str(bound_host), int(bound_port))
        # A wildcard bind is not a place to dial: the URL names this machine's loopback.
        if _is_wildcard(bound_host):
            url_host = "[::1]" if _is_ipv6(host) else "127.0.0.1"
        else:
            url_host = f"[{bound_host}]" if _is_ipv6(str(bound_host)) else str(bound_host)
        self._url = f"http://{url_host}:{bound_port}/v1/logs"
        self._thread: Optional[threading.Thread] = None

    @property
    def url(self) -> str:
        """A URL that reaches this receiver from the same machine."""
        return self._url

    @property
    def address(self) -> tuple:
        """The ``(host, port)`` actually bound. A wildcard bind reports ``0.0.0.0`` or ``::``."""
        return self._address

    def start(self) -> LogReceiver:
        if self._thread is not None:
            return self
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="sentinel-otlp-logs",
            daemon=True,
        )
        self._thread.start()
        return self

    def close(self) -> None:
        """Fail every pending decision wait, then stop serving.

        A wait that is pending raises ``LogReceiverClosed``, and so does a later ask
        unless an answer for its id was already stored. Closing twice is harmless.
        """
        with self._lock:
            self._closed = True
            waiters = [event for events in self._waiters.values() for event in events]
        for event in waiters:
            event.set()
        # shutdown waits until serve_forever is in its loop. Calling it before
        # start deadlocks, so only the running thread is asked to stop.
        if self._thread is not None:
            self._httpd.shutdown()
            self._thread.join(timeout=2)
            self._thread = None
        self._httpd.server_close()

    def add_filter_listener(self, listener: Callable) -> None:
        """Call ``listener`` with each accepted EventFilter."""
        with self._lock:
            self._listeners.append(listener)

    def verdicts(self) -> list:
        with self._lock:
            return list(self._verdicts)

    def filters(self) -> list:
        with self._lock:
            return list(self._filters)

    def accept(self, body: bytes, content_encoding: Optional[str] = None) -> None:
        """Decode one export. A rejected record stores nothing from that export."""
        raw = _inflate(body, content_encoding)
        try:
            decoded = decode_return_logs(raw)
        except UnspecifiedDecisionAction as exc:
            if exc.request_id:
                self._fail(exc.request_id, exc)
            raise
        listeners = []
        accepted_filters = []
        with self._lock:
            for item in decoded:
                if item.payload_type == VERDICT_TYPE:
                    self._verdicts.append(item.message)
                elif item.payload_type == FILTER_TYPE:
                    self._filters.append(item.message)
                    accepted_filters.append(item.message)
                elif item.payload_type == DECIDE_TYPE:
                    self._ready[item.message.request_id] = item.message
                    for waiter in self._waiters.get(item.message.request_id, ()):
                        waiter.set()
            listeners = list(self._listeners)
        for event_filter in accepted_filters:
            for listener in listeners:
                listener(event_filter)

    def wait_for_decision(self, request_id: str, budget_ns: Optional[int], now_ns=None):
        """Block until the matching DecideResponse arrives or the budget is exhausted.

        ``now_ns`` defaults to the receiver's clock (``time.monotonic_ns`` unless the
        constructor was given one). A stored answer (the latest for the id) wins before any
        clock read and is kept for later asks; a stored decode refusal fails the same way.
        A closed receiver raises ``LogReceiverClosed``. An absent budget, or one under 1 ms,
        has elapsed: it does not wait and reads no clock. The budget arithmetic is
        ``remaining_budget_ns``: an exhausted budget raises ``DecisionTimeout`` and does
        not return a permit. Any number of asks may wait on one id; one answer releases
        them all, and an expiry releases only its own.
        """
        if now_ns is None:
            now_ns = self._now_ns
        waitable = budget_ns is not None and budget_ns >= _MIN_WAIT_NS
        event = threading.Event()
        with self._lock:
            pending = self._ready.get(request_id, _MISSING)
            closed = self._closed
            registered = pending is _MISSING and not closed and waitable
            if registered:
                self._waiters.setdefault(request_id, set()).add(event)
        if pending is not _MISSING:
            return _unwrap(pending)
        if closed:
            raise LogReceiverClosed(request_id)
        if not registered:
            raise DecisionTimeout(request_id)
        try:
            anchor = now_ns()
            while True:
                if event.is_set():
                    with self._lock:
                        pending = self._ready.get(request_id, _MISSING)
                        closed = self._closed
                    if pending is not _MISSING:
                        return _unwrap(pending)
                    if closed:
                        raise LogReceiverClosed(request_id)
                if remaining_budget_ns(anchor, budget_ns, now_ns()) == 0:
                    raise DecisionTimeout(request_id)
                slice_ns = wait_slice_ns(anchor, budget_ns, now_ns(), _WAIT_CEILING_NS)
                if slice_ns == 0:
                    raise DecisionTimeout(request_id)
                event.wait(timeout=slice_ns / 1_000_000_000)
        finally:
            with self._lock:
                events = self._waiters.get(request_id)
                if events is not None:
                    events.discard(event)
                    if not events:
                        del self._waiters[request_id]

    def _fail(self, request_id: str, error: Exception) -> None:
        with self._lock:
            self._ready[request_id] = error
            waiters = list(self._waiters.get(request_id, ()))
        for waiter in waiters:
            waiter.set()


class _Server4(ThreadingHTTPServer):
    daemon_threads = True


class _Server6(ThreadingHTTPServer):
    daemon_threads = True
    address_family = socket.AF_INET6


def _is_ipv6(host: str) -> bool:
    try:
        return isinstance(ipaddress.ip_address(host), ipaddress.IPv6Address)
    except ValueError:
        return False


def _is_wildcard(host) -> bool:
    try:
        return ipaddress.ip_address(str(host)).is_unspecified
    except ValueError:
        return False


def _unwrap(pending):
    if isinstance(pending, Exception):
        raise pending
    return pending


def _monotonic_ns() -> int:
    import time

    return time.monotonic_ns()


def _inflate(body: bytes, content_encoding: Optional[str]) -> bytes:
    if content_encoding is None or content_encoding.strip() == "":
        return body
    encoding = content_encoding.strip().lower()
    if encoding == "identity":
        return body
    if encoding != "gzip":
        raise UnsupportedEncoding(encoding)
    try:
        inflated = gzip.decompress(body)
    except OSError as exc:
        raise RejectedLog("gzip inflate failed") from exc
    if len(inflated) > 8 * 1024 * 1024:
        raise RejectedLog("gzip inflate exceeded the uncompressed limit")
    return inflated


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 — stdlib handler name
        path = self.path.split("?", 1)[0]
        if path != "/v1/logs":
            self._send(404, b"not found")
            return
        media = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if media != "application/x-protobuf":
            self._send(415, b"application/x-protobuf required")
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send(400, b"bad content length")
            return
        body = self.rfile.read(length) if length > 0 else b""
        try:
            self.server.receiver.accept(body, self.headers.get("Content-Encoding"))
        except UnsupportedEncoding:
            self._send(415, b"identity or gzip required")
        except (RejectedLog, UnspecifiedDecisionAction) as exc:
            payload = str(exc).encode()
            self._send(400, payload)
        else:
            self._send(200, b"")

    def _send(self, status: int, payload: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/x-protobuf")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt, *args) -> None:  # noqa: A003 — stdlib hook
        return
