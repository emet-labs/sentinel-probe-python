"""Log receiver and the gate's DecideResponse wait."""

from __future__ import annotations

import gzip

import httpx
import pytest
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.common.v1 import common_pb2 as otel_common
from opentelemetry.proto.logs.v1 import logs_pb2
from sentinel.model.v1 import filter_pb2
from sentinel.probe.v1 import decision_pb2
from test_gate import (
    TEST_KIND,
    TEST_OPTIONS,
    _ask_and_block_spec,
    _make_event,
    _make_filter,
)

from sentinel_probe_sdk.client.probe_client import Config, ProbeClient
from sentinel_probe_sdk.enforcement.gate import Deps, GateOutcomeKind, Options, gate
from sentinel_probe_sdk.otlp.errors import (
    DecideNotDialed,
    DecisionTimeout,
    UnspecifiedDecisionAction,
)
from sentinel_probe_sdk.otlp.receiver import LogReceiver

_PERMIT = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
_UNSPECIFIED = decision_pb2.DecisionAction.Value("DECISION_ACTION_UNSPECIFIED")


class _Dial:
    def __init__(self):
        self.calls = 0

    def decide(self, request):
        self.calls += 1
        raise AssertionError("Decide was dialed")


def _log(payload_type, body, request_id=None):
    attributes = [
        otel_common.KeyValue(
            key="sentinel.payload.type",
            value=otel_common.AnyValue(string_value=payload_type),
        )
    ]
    if request_id is not None:
        attributes.append(
            otel_common.KeyValue(
                key="sentinel.request_id",
                value=otel_common.AnyValue(string_value=request_id),
            )
        )
    record = logs_pb2.LogRecord(
        body=otel_common.AnyValue(bytes_value=body),
        attributes=attributes,
    )
    request = logs_service_pb2.ExportLogsServiceRequest(
        resource_logs=[logs_pb2.ResourceLogs(scope_logs=[logs_pb2.ScopeLogs(log_records=[record])])]
    )
    return request.SerializeToString()


def _decision(request_id, action):
    message = decision_pb2.DecideResponse(request_id=request_id, action=action)
    return _log("sentinel.probe.v1.DecideResponse", message.SerializeToString(), request_id)


def test_live_decide_does_not_dial():
    dial = _Dial()
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), dial)
    response, err = client.decide_func()(decision_pb2.DecideRequest(request_id="req-1"))
    assert response is None
    assert isinstance(err, DecideNotDialed)
    assert dial.calls == 0


def test_gate_reads_a_decide_response_from_the_receiver():
    receiver = LogReceiver()
    dial = _Dial()
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), dial, log_receiver=receiver)
    receiver.accept(_decision("req-1", _PERMIT))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(5, _ask_and_block_spec()),
        10000,
        Deps(
            decide=client.decide_func(),
            now_monotonic_ns=lambda: 0,
            accepted_fail_mode_for=lambda spec: filter_pb2.FailMode.Value("FAIL_MODE_OPEN"),
        ),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT
    assert dial.calls == 0
    receiver.close()


def test_unspecified_decision_action_is_an_error():
    receiver = LogReceiver()
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), _Dial(), log_receiver=receiver)
    with pytest.raises(UnspecifiedDecisionAction):
        receiver.accept(_decision("req-1", _UNSPECIFIED))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(5, _ask_and_block_spec()),
        10000,
        Deps(
            decide=client.decide_func(),
            now_monotonic_ns=lambda: 0,
            accepted_fail_mode_for=lambda spec: filter_pb2.FailMode.Value("FAIL_MODE_OPEN"),
        ),
        Options(source_handle="gateway.tool-calls", request_id="req-1", idempotency_key="idem-1"),
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "unspecified-action"
    receiver.close()


def test_wait_uses_the_budget_and_does_not_permit():
    receiver = LogReceiver()
    calls = {"n": 0}

    def now():
        calls["n"] += 1
        return 0 if calls["n"] == 1 else 100

    with pytest.raises(DecisionTimeout):
        receiver.wait_for_decision("req-1", 50, now)
    receiver.close()


def test_event_filter_updates_the_client():
    receiver = LogReceiver()
    client = ProbeClient(Config(source_handle="sagashop-order"), _Dial(), log_receiver=receiver)
    event_filter = filter_pb2.EventFilter()
    event_filter.epoch = 9
    receiver.accept(_log("sentinel.model.v1.EventFilter", event_filter.SerializeToString()))
    assert client.acknowledged_epoch() == 9
    receiver.close()


def test_http_receiver_accepts_gzip_and_rejects_a_string_body():
    receiver = LogReceiver().start()
    try:
        assert receiver.url.startswith("http://127.0.0.1:")
        assert receiver.url.endswith("/v1/logs")
        payload = _decision("req-9", _PERMIT)
        gzipped = gzip.compress(payload)
        response = httpx.post(
            receiver.url,
            content=gzipped,
            headers={
                "Content-Type": "application/x-protobuf",
                "Content-Encoding": "gzip",
            },
        )
        assert response.status_code == 200
        assert receiver.wait_for_decision("req-9", 1_000_000).action == _PERMIT

        string_body = logs_pb2.LogRecord(
            body=otel_common.AnyValue(string_value="nope"),
            attributes=[
                otel_common.KeyValue(
                    key="sentinel.payload.type",
                    value=otel_common.AnyValue(string_value="sentinel.model.v1.Verdict"),
                )
            ],
        )
        export = logs_service_pb2.ExportLogsServiceRequest(
            resource_logs=[
                logs_pb2.ResourceLogs(scope_logs=[logs_pb2.ScopeLogs(log_records=[string_body])])
            ]
        )
        rejected = httpx.post(
            receiver.url,
            content=export.SerializeToString(),
            headers={"Content-Type": "application/x-protobuf"},
        )
        assert rejected.status_code == 400
        wrong_type = httpx.post(
            receiver.url,
            content=b"{}",
            headers={"Content-Type": "application/json"},
        )
        assert wrong_type.status_code == 415
    finally:
        receiver.close()
