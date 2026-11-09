"""Loopback OTLP log receiver.

Binds ``127.0.0.1`` and serves ``POST /v1/logs``. Identity and gzip are accepted.
Verdict, EventFilter, and DecideResponse are decoded. An unspecified decision
action is an error. The gate waits here instead of dialing Decide.
"""

from __future__ import annotations

import gzip
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, List, Optional

from sentinel_probe_sdk.enforcement.budget import remaining_budget_ns, wait_slice_ns
from sentinel_probe_sdk.otlp.errors import (
    DecisionTimeout,
    RejectedLog,
    UnspecifiedDecisionAction,
    UnsupportedEncoding,
)
from sentinel_probe_sdk.otlp.wire import DECIDE_TYPE, FILTER_TYPE, VERDICT_TYPE, decode_return_logs

_MISSING = object()
_WAIT_CEILING_NS = 50_000_000


class LogReceiver:
    """The Probe's return path for OTLP logs."""

    def __init__(self):
        self._lock = threading.Lock()
        self._verdicts = []
        self._filters = []
        self._listeners: List[Callable] = []
        self._ready = {}
        self._waiters = {}
        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._httpd.receiver = self
        host, port = self._httpd.server_address
        if host != "127.0.0.1":
            self._httpd.server_close()
            raise RuntimeError("the log receiver only binds 127.0.0.1")
        self._url = f"http://{host}:{port}/v1/logs"
        self._thread: Optional[threading.Thread] = None

    @property
    def url(self) -> str:
        return self._url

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
                    waiter = self._waiters.get(item.message.request_id)
                    if waiter is not None:
                        waiter.set()
            listeners = list(self._listeners)
        for event_filter in accepted_filters:
            for listener in listeners:
                listener(event_filter)

    def wait_for_decision(self, request_id: str, budget_ns: Optional[int], now_ns=None):
        """Block until the matching DecideResponse arrives or the budget is exhausted.

        ``now_ns`` defaults to ``time.monotonic_ns``. Tests pass their own clock.
        The budget arithmetic is ``remaining_budget_ns``: a exhausted budget raises
        ``DecisionTimeout`` and does not return a permit.
        """
        if now_ns is None:
            now_ns = _monotonic_ns
        event = threading.Event()
        with self._lock:
            self._waiters[request_id] = event
            pending = self._ready.pop(request_id, _MISSING)
        if pending is not _MISSING:
            return _unwrap(pending)
        if budget_ns is None:
            raise DecisionTimeout(request_id)
        anchor = now_ns()
        while True:
            if event.is_set():
                with self._lock:
                    pending = self._ready.pop(request_id, _MISSING)
                if pending is not _MISSING:
                    return _unwrap(pending)
            if remaining_budget_ns(anchor, budget_ns, now_ns()) == 0:
                raise DecisionTimeout(request_id)
            slice_ns = wait_slice_ns(anchor, budget_ns, now_ns(), _WAIT_CEILING_NS)
            if slice_ns == 0:
                raise DecisionTimeout(request_id)
            event.wait(timeout=slice_ns / 1_000_000_000)

    def _fail(self, request_id: str, error: Exception) -> None:
        with self._lock:
            self._ready[request_id] = error
            waiter = self._waiters.get(request_id)
        if waiter is not None:
            waiter.set()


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
