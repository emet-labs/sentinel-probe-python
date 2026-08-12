"""test_transport — Connect framing golden fixtures.

Tests the httpx transport's encoding/decoding without a live server, using golden byte
fixtures for proto wire encoding. Verifies that the transport sends ``Content-Type:
application/proto`` and ``Connect-Protocol-Version: 1``, and that Connect error envelopes
(always JSON) are parsed correctly.
"""

import json

import httpx
import pytest
from sentinel.model.v1 import event_pb2
from sentinel.probe.v1 import decision_pb2

from sentinel_probe_sdk.client.transport import ConnectError, SentinelClient, TransportOptions


def _make_request():
    req = decision_pb2.DecideRequest()
    req.request_id = "req-1"
    req.idempotency_key = "idem-1"
    req.source_handle = "checkout"
    req.filter_epoch = 5
    pe = event_pb2.ProducerEvent()
    pe.id = "event-1"
    pe.kind = "order.charged"
    req.producer_event.CopyFrom(pe)
    return req


def test_transport_sends_application_proto_and_connect_version():
    """The transport must POST with Content-Type: application/proto and
    Connect-Protocol-Version: 1, and the body must be raw protobuf bytes."""
    captured = {}

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        captured["content_type"] = request.headers.get("content-type")
        captured["connect_version"] = request.headers.get("connect-protocol-version")
        captured["url"] = str(request.url)
        captured["body"] = request.content
        resp = decision_pb2.DecideResponse(request_id="req-1")
        resp.action = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
        return httpx.Response(200, content=resp.SerializeToString())

    transport = SentinelClient(
        TransportOptions(
            base_url="http://sentinel.local:7070",
            http_client=httpx.Client(transport=httpx.MockTransport(_mock_handler)),
        )
    )

    req = _make_request()
    expected_wire = req.SerializeToString()

    transport.decide(req)

    assert captured["content_type"] == "application/proto"
    assert captured["connect_version"] == "1"
    assert (
        captured["url"]
        == "http://sentinel.local:7070/sentinel.probe.v1.SentinelDecisionService/Decide"
    )
    assert captured["body"] == expected_wire


def test_transport_decodes_proto_response():
    """The transport must decode a binary protobuf response into a DecideResponse."""

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        resp = decision_pb2.DecideResponse(request_id="req-1")
        resp.action = decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")
        return httpx.Response(200, content=resp.SerializeToString())

    transport = SentinelClient(
        TransportOptions(
            base_url="http://sentinel.local:7070",
            http_client=httpx.Client(transport=httpx.MockTransport(_mock_handler)),
        )
    )

    response = transport.decide(_make_request())
    assert response.request_id == "req-1"
    assert response.action == decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")


def test_transport_parses_connect_error_envelope():
    """A non-2xx response must be parsed as a Connect error envelope (always JSON)."""

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        body = json.dumps({"code": "unavailable", "message": "sentinel down"})
        return httpx.Response(
            503, content=body.encode("utf-8"), headers={"content-type": "application/json"}
        )

    transport = SentinelClient(
        TransportOptions(
            base_url="http://sentinel.local:7070",
            http_client=httpx.Client(transport=httpx.MockTransport(_mock_handler)),
        )
    )

    with pytest.raises(ConnectError) as exc_info:
        transport.decide(_make_request())
    assert exc_info.value.code == "unavailable"
    assert "sentinel down" in exc_info.value.message


def test_transport_handles_non_json_error_body():
    """A non-2xx response with a non-JSON body must still raise a ConnectError."""

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, content=b"internal server error")

    transport = SentinelClient(
        TransportOptions(
            base_url="http://sentinel.local:7070",
            http_client=httpx.Client(transport=httpx.MockTransport(_mock_handler)),
        )
    )

    with pytest.raises(ConnectError):
        transport.decide(_make_request())


def test_decide_func_adapter_returns_tuple():
    """``decide_func`` must adapt the client to the (response, error) tuple shape the
    enforcement gate expects."""

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        resp = decision_pb2.DecideResponse(request_id="req-1")
        resp.action = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
        return httpx.Response(200, content=resp.SerializeToString())

    client = SentinelClient(
        TransportOptions(
            base_url="http://sentinel.local:7070",
            http_client=httpx.Client(transport=httpx.MockTransport(_mock_handler)),
        )
    )

    from sentinel_probe_sdk.client.transport import decide_func

    fn = decide_func(client)
    response, error = fn(_make_request())
    assert error is None
    assert response is not None
    assert response.action == decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")


def test_decide_func_adapter_surfaces_errors():
    """``decide_func`` must return (None, error) on transport failure."""

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        body = json.dumps({"code": "permission_denied", "message": "no access"})
        return httpx.Response(403, content=body.encode("utf-8"))

    client = SentinelClient(
        TransportOptions(
            base_url="http://sentinel.local:7070",
            http_client=httpx.Client(transport=httpx.MockTransport(_mock_handler)),
        )
    )

    from sentinel_probe_sdk.client.transport import decide_func

    fn = decide_func(client)
    response, error = fn(_make_request())
    assert response is None
    assert error is not None
    assert isinstance(error, ConnectError)
    assert error.code == "permission_denied"
