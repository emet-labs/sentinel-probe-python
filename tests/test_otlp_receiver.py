"""Log receiver and the gate's DecideResponse wait."""

from __future__ import annotations

import gzip
import threading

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
    LogReceiverClosed,
    UnspecifiedDecisionAction,
)
from sentinel_probe_sdk.otlp.receiver import LogReceiver

_PERMIT = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
_DENY = decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")
_UNSPECIFIED = decision_pb2.DecisionAction.Value("DECISION_ACTION_UNSPECIFIED")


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
    client = ProbeClient(Config(source_handle="gateway.tool-calls"))
    response, err = client.decide_func()(decision_pb2.DecideRequest(request_id="req-1"))
    assert response is None
    assert isinstance(err, DecideNotDialed)


def test_gate_reads_a_decide_response_from_the_receiver():
    receiver = LogReceiver()
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), log_receiver=receiver)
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
    receiver.close()


def test_unspecified_decision_action_is_an_error():
    receiver = LogReceiver()
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), log_receiver=receiver)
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
        return 0 if calls["n"] == 1 else 100_000_000

    with pytest.raises(DecisionTimeout):
        receiver.wait_for_decision("req-1", 50_000_000, now)
    assert calls["n"] == 2
    receiver.close()


def test_event_filter_updates_the_client():
    receiver = LogReceiver()
    client = ProbeClient(Config(source_handle="sagashop-order"), log_receiver=receiver)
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


class _ScriptedClock:
    """An injected monotonic clock. ``on_read`` runs before each read returns, so a test
    can deliver a log in the middle of a wait without sleeping or reading a wall clock."""

    def __init__(self, readings, on_read=None):
        self.readings = list(readings)
        self.on_read = on_read
        self.reads = 0

    def __call__(self):
        self.reads += 1
        if self.on_read is not None:
            self.on_read(self.reads)
        return self.readings.pop(0)


def test_decide_func_returns_an_answer_that_arrives_after_the_ask():
    holder = {}

    def deliver(read):
        # The second read is the first budget check after the wait was registered.
        if read == 2:
            holder["receiver"].accept(_decision("req-late", _PERMIT))

    clock = _ScriptedClock([0, 1_000_000, 1_000_000], on_read=deliver)
    receiver = LogReceiver(now_ns=clock)
    holder["receiver"] = receiver
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), log_receiver=receiver)
    request = decision_pb2.DecideRequest(
        request_id="req-late", remaining_transport_budget_nanoseconds=40_000_000
    )
    response, err = client.decide_func()(request)
    assert err is None
    assert response.action == _PERMIT
    assert clock.readings == []
    receiver.close()


def test_decide_func_fails_when_the_budget_expires():
    # Still waiting at budget - 1 (a 1 ns slice), expired at the budget.
    clock = _ScriptedClock([0, 39_999_999, 39_999_999, 40_000_000])
    receiver = LogReceiver(now_ns=clock)
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), log_receiver=receiver)
    request = decision_pb2.DecideRequest(
        request_id="req-expired", remaining_transport_budget_nanoseconds=40_000_000
    )
    response, err = client.decide_func()(request)
    assert response is None
    assert isinstance(err, DecisionTimeout)
    assert clock.readings == []
    receiver.close()


def test_zero_and_absent_budgets_do_not_wait_or_read_the_clock():
    clock = _ScriptedClock([])
    receiver = LogReceiver(now_ns=clock)
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), log_receiver=receiver)
    for request in (
        decision_pb2.DecideRequest(request_id="req-none"),
        decision_pb2.DecideRequest(request_id="req-zero", remaining_transport_budget_nanoseconds=0),
    ):
        response, err = client.decide_func()(request)
        assert response is None
        assert isinstance(err, DecisionTimeout)
    assert clock.reads == 0
    receiver.close()


def test_a_pushed_filter_with_an_older_epoch_does_not_downgrade_the_client():
    receiver = LogReceiver()
    client = ProbeClient(Config(source_handle="sagashop-order"), log_receiver=receiver)
    for epoch in (9, 3):
        event_filter = filter_pb2.EventFilter()
        event_filter.epoch = epoch
        receiver.accept(_log("sentinel.model.v1.EventFilter", event_filter.SerializeToString()))
    assert client.acknowledged_epoch() == 9
    receiver.close()


def test_a_sub_millisecond_budget_has_elapsed_and_reads_no_clock():
    clock = _ScriptedClock([])
    receiver = LogReceiver(now_ns=clock)
    with pytest.raises(DecisionTimeout):
        receiver.wait_for_decision("req-sub-ms", 999_999)
    assert clock.reads == 0
    receiver.accept(_decision("req-sub-ms", _DENY))
    assert receiver.wait_for_decision("req-sub-ms", 999_999).action == _DENY
    assert clock.reads == 0
    receiver.close()


def test_a_stored_answer_is_kept_for_a_later_ask():
    clock = _ScriptedClock([])
    receiver = LogReceiver(now_ns=clock)
    receiver.accept(_decision("req-kept", _DENY))
    assert receiver.wait_for_decision("req-kept", None).action == _DENY
    assert receiver.wait_for_decision("req-kept", None).action == _DENY
    assert clock.reads == 0
    receiver.close()


def test_the_latest_answer_for_an_id_wins():
    receiver = LogReceiver(now_ns=_ScriptedClock([]))
    receiver.accept(_decision("req-latest", _DENY))
    receiver.accept(_decision("req-latest", _PERMIT))
    assert receiver.wait_for_decision("req-latest", None).action == _PERMIT
    receiver.close()


class _Waiter:
    """One ask on its own thread. Its clock reads 0 until ``expire`` is set, and its first
    read (the anchor, taken after the wait is registered) sets ``registered``."""

    def __init__(self, receiver, request_id, budget_ns=40_000_000):
        self.registered = threading.Event()
        self.expire = threading.Event()
        self.outcome = None
        self._budget_ns = budget_ns

        def clock():
            self.registered.set()
            return budget_ns if self.expire.is_set() else 0

        def run():
            try:
                self.outcome = receiver.wait_for_decision(request_id, budget_ns, clock)
            except Exception as exc:  # noqa: BLE001 — the outcome under test
                self.outcome = exc

        self.thread = threading.Thread(target=run, daemon=True)

    def start(self):
        self.thread.start()
        assert self.registered.wait(timeout=10), "the wait never registered"
        return self

    def join(self):
        self.thread.join(timeout=10)
        assert not self.thread.is_alive(), "the wait was never released"
        return self.outcome


def test_two_waits_for_one_id_both_resolve_from_one_answer():
    receiver = LogReceiver()
    first = _Waiter(receiver, "req-shared").start()
    second = _Waiter(receiver, "req-shared").start()
    receiver.accept(_decision("req-shared", _DENY))
    assert first.join().action == _DENY
    assert second.join().action == _DENY
    receiver.close()


def test_expiry_of_one_wait_leaves_the_other_waiting():
    receiver = LogReceiver()
    survivor = _Waiter(receiver, "req-split").start()
    expired = _ScriptedClock([0, 40_000_000])
    with pytest.raises(DecisionTimeout):
        receiver.wait_for_decision("req-split", 40_000_000, expired)
    assert survivor.thread.is_alive()
    receiver.accept(_decision("req-split", _PERMIT))
    assert survivor.join().action == _PERMIT
    receiver.close()


def test_a_refusal_fails_every_wait_for_the_id_until_a_valid_answer():
    receiver = LogReceiver()
    first = _Waiter(receiver, "req-refused").start()
    second = _Waiter(receiver, "req-refused").start()
    with pytest.raises(UnspecifiedDecisionAction):
        receiver.accept(_decision("req-refused", _UNSPECIFIED))
    assert isinstance(first.join(), UnspecifiedDecisionAction)
    assert isinstance(second.join(), UnspecifiedDecisionAction)
    with pytest.raises(UnspecifiedDecisionAction):
        receiver.wait_for_decision("req-refused", None)
    receiver.accept(_decision("req-refused", _PERMIT))
    assert receiver.wait_for_decision("req-refused", None).action == _PERMIT
    receiver.close()


def test_close_fails_a_pending_wait_and_a_later_ask():
    receiver = LogReceiver()
    pending = _Waiter(receiver, "req-closed").start()
    receiver.close()
    assert isinstance(pending.join(), LogReceiverClosed)
    clock = _ScriptedClock([])
    with pytest.raises(LogReceiverClosed):
        receiver.wait_for_decision("req-after-close", 40_000_000, clock)
    assert clock.reads == 0


def test_a_stored_answer_still_wins_after_close():
    receiver = LogReceiver()
    receiver.accept(_decision("req-stored", _DENY))
    receiver.close()
    assert receiver.wait_for_decision("req-stored", None).action == _DENY


def test_close_from_inside_a_wait_fails_it():
    holder = {}
    clock = _ScriptedClock([0], on_read=lambda read: holder["receiver"].close())
    receiver = LogReceiver(now_ns=clock)
    holder["receiver"] = receiver
    with pytest.raises(LogReceiverClosed):
        receiver.wait_for_decision("req-close-mid-wait", 40_000_000)
    assert clock.reads == 1
