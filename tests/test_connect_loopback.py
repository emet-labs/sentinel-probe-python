"""test_connect_loopback — mirrors sdk/go/enforcement/connect_loopback_test.go.

Exercises the real httpx transport over a local httptest-equivalent server, not the
in-process mock decider. This tests proto wire encoding, HTTP transport, and Connect error
mapping end to end.
"""

from __future__ import annotations

import http.server
import socketserver
import threading
from typing import Optional

from sentinel.model.v1 import filter_pb2
from sentinel.probe.v1 import decision_pb2

from sentinel_probe_sdk.client.transport import (
    SentinelClient,
    TransportOptions,
    decide_func,
)
from sentinel_probe_sdk.enforcement.gate import Deps, GateOutcomeKind, Options, gate

TEST_KIND = "transfer.initiated"
TEST_EPOCH = 5

_ACTION_DENY = decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")
_ACTION_PERMIT = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
_FAIL_OPEN = filter_pb2.FailMode.Value("FAIL_MODE_OPEN")
_FAIL_CLOSED = filter_pb2.FailMode.Value("FAIL_MODE_CLOSED")
_DELIVERY_ASK = filter_pb2.DeliveryMode.Value("DELIVERY_MODE_ASK_AND_BLOCK")


class _LoopbackHandler(http.server.BaseHTTPRequestHandler):
    """Scripted Connect handler over HTTP/1.1 with binary protobuf framing."""

    # Set by the test via class attributes on the server.
    action = _ACTION_PERMIT
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    requests: list = []  # shared across handler instances

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)

        # Record the request
        request = decision_pb2.DecideRequest()
        request.ParseFromString(body)
        type(self).requests.append(request)

        if self.error_code is not None:
            import json

            error_body = json.dumps({"code": self.error_code, "message": self.error_message or ""})
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(error_body.encode("utf-8"))
            return

        response = decision_pb2.DecideResponse(
            request_id=request.request_id,
            action=type(self).action,
        )
        wire = response.SerializeToString()
        self.send_response(200)
        self.send_header("Content-Type", "application/proto")
        self.send_header("Connect-Protocol-Version", "1")
        self.end_headers()
        self.wfile.write(wire)

    def log_message(self, format, *args):
        pass  # suppress stderr noise


class _LoopbackServer:
    """A threaded HTTP server that serves the loopback handler."""

    def __init__(self, action=_ACTION_PERMIT, error_code=None, error_message=None):
        _LoopbackHandler.action = action
        _LoopbackHandler.error_code = error_code
        _LoopbackHandler.error_message = error_message
        _LoopbackHandler.requests = []
        self._server = socketserver.TCPServer(("127.0.0.1", 0), _LoopbackHandler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}"

    def close(self):
        self._server.shutdown()
        self._server.server_close()

    @property
    def requests(self):
        return _LoopbackHandler.requests


def _make_event(kind):
    from sentinel.model.v1 import event_pb2

    e = event_pb2.ProducerEvent()
    e.id = "evt-1"
    e.kind = kind
    e.schema_version = "sentinel.model.v1"
    return e


def _ask_and_block_spec():
    s = filter_pb2.SpecificationFilter(specification_id="spec-1", specification_version="1.0.0")
    s.event_match.event_kinds.append(TEST_KIND)
    s.event_match.delivery_mode = _DELIVERY_ASK
    s.fail_mode = _FAIL_OPEN
    s.evaluation_mode = filter_pb2.EvaluationMode.Value("EVALUATION_MODE_ENFORCE")
    s.readiness = filter_pb2.Readiness.Value("READINESS_ACTIVE")
    s.latency_budget_nanoseconds = 10000
    return s


def _closed_ask_and_block_spec():
    s = _ask_and_block_spec()
    s.fail_mode = _FAIL_CLOSED
    return s


def _make_filter(epoch, *specs):
    f = filter_pb2.EventFilter()
    if epoch is not None:
        f.epoch = epoch
    f.specifications.extend(specs)
    return f


def _always_open(spec):
    return _FAIL_OPEN


def _always_closed(spec):
    return _FAIL_CLOSED


TEST_OPTIONS = Options(
    source_handle="gateway.tool-calls",
    request_id="req-1",
    idempotency_key="idem-1",
)


def test_connect_loopback_deny():
    server = _LoopbackServer(action=_ACTION_DENY)
    try:
        decider = SentinelClient(TransportOptions(base_url=server.url))
        outcome = gate(
            _make_event(TEST_KIND),
            _make_filter(TEST_EPOCH, _ask_and_block_spec()),
            10000,
            Deps(
                decide=decide_func(decider),
                now_monotonic_ns=lambda: 0,
                accepted_fail_mode_for=_always_open,
            ),
            TEST_OPTIONS,
        )
        assert outcome.kind == GateOutcomeKind.DENY
        received = server.requests[0]
        assert received.request_id == "req-1"
        assert received.idempotency_key == "idem-1"
        assert received.producer_event.kind == TEST_KIND
        assert received.HasField("filter_epoch")
        assert received.filter_epoch == TEST_EPOCH
        assert received.HasField("remaining_transport_budget_nanoseconds")
        assert received.remaining_transport_budget_nanoseconds == 10000
    finally:
        server.close()


def test_connect_loopback_permit():
    server = _LoopbackServer(action=_ACTION_PERMIT)
    try:
        decider = SentinelClient(TransportOptions(base_url=server.url))
        outcome = gate(
            _make_event(TEST_KIND),
            _make_filter(TEST_EPOCH, _ask_and_block_spec()),
            10000,
            Deps(
                decide=decide_func(decider),
                now_monotonic_ns=lambda: 0,
                accepted_fail_mode_for=_always_open,
            ),
            TEST_OPTIONS,
        )
        assert outcome.kind == GateOutcomeKind.PERMIT
    finally:
        server.close()


def test_connect_loopback_server_error_fails_closed():
    server = _LoopbackServer(error_code="unavailable", error_message="sentinel unavailable")
    try:
        decider = SentinelClient(TransportOptions(base_url=server.url))
        outcome = gate(
            _make_event(TEST_KIND),
            _make_filter(TEST_EPOCH, _closed_ask_and_block_spec()),
            10000,
            Deps(
                decide=decide_func(decider),
                now_monotonic_ns=lambda: 0,
                accepted_fail_mode_for=_always_closed,
            ),
            TEST_OPTIONS,
        )
        assert outcome.kind == GateOutcomeKind.FAIL_CLOSED_DENY
        assert outcome.reason.startswith("connect-unavailable")
    finally:
        server.close()


def test_connect_loopback_unreachable_endpoint_fails_open():
    server = _LoopbackServer()
    url = server.url
    server.close()  # nothing is listening anymore

    decider = SentinelClient(TransportOptions(base_url=url))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        Deps(
            decide=decide_func(decider),
            now_monotonic_ns=lambda: 0,
            accepted_fail_mode_for=_always_open,
        ),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason != ""
