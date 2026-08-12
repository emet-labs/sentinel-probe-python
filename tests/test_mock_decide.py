"""test_mock_decide — mirrors sdk/go/enforcement/mockdecide_test.go (implicitly tested
through the gate and connect_loopback tests, but this file pins the mock's own contract).
"""

from helpers import MockDecider, make_response
from sentinel.probe.v1 import decision_pb2

_ACTION_PERMIT = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
_ACTION_DENY = decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")


def test_canned_response():
    resp = make_response(_ACTION_PERMIT)
    mock = MockDecider(response=resp)
    from sentinel.probe.v1 import decision_pb2

    req = decision_pb2.DecideRequest(request_id="r1")
    r, err = mock.decide(req)
    assert err is None
    assert r.action == _ACTION_PERMIT


def test_forced_error():
    mock = MockDecider(error=Exception("boom"))
    req = decision_pb2.DecideRequest(request_id="r1")
    r, err = mock.decide(req)
    assert r is None
    assert err is not None


def test_sequence_repeats_last():
    seq = [make_response(_ACTION_PERMIT), make_response(_ACTION_DENY)]
    mock = MockDecider(sequence=seq)
    req = decision_pb2.DecideRequest(request_id="r1")
    r1, _ = mock.decide(req)
    r2, _ = mock.decide(req)
    r3, _ = mock.decide(req)
    assert r1.action == _ACTION_PERMIT
    assert r2.action == _ACTION_DENY
    assert r3.action == _ACTION_DENY  # repeats last


def test_call_count_and_last_request():
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    assert mock.call_count() == 0
    assert mock.last_request() is None
    req = decision_pb2.DecideRequest(request_id="r42")
    mock.decide(req)
    assert mock.call_count() == 1
    assert mock.last_request().request_id == "r42"


def test_default_response_is_permit():
    mock = MockDecider()
    req = decision_pb2.DecideRequest(request_id="r1")
    r, err = mock.decide(req)
    assert err is None
    assert r.action == _ACTION_PERMIT
    assert r.request_id == "r1"
