"""The decision_wait suite (manifest-v1.json, 1.6.0) through the production receiver.

The receiver has no timer: a wait reads its injected ``now_ns`` clock. The first read is the
arm (the anchor). ``deliver`` calls ``accept()`` with the answer golden on that read.
``expire`` scripts the reads that follow as ``anchor + armed - 1`` (twice: the budget check
and the wait slice), then ``anchor + armed``, so the wait expires exactly at the armed
budget and not before. When the delivered answer is for the request, the expire reads are
never consumed. ``close`` calls ``close()`` on that first read, so only the arm is read.
An adapter case with ``asks`` asks that many times; only the first may read the clock.
``expected.delivery`` is how ``accept()`` took every delivery: it returns when "accepted" and
raises ``UnspecifiedDecisionAction`` when "refused"; null means no step delivers.
No test reads a wall clock.
"""

import json
from pathlib import Path

from conformance_report import write_report
from sentinel.model.v1 import event_pb2, filter_pb2
from sentinel.probe.v1 import decision_pb2

from sentinel_probe_sdk.client.probe_client import Config, ProbeClient
from sentinel_probe_sdk.enforcement.gate import Deps, Options, gate
from sentinel_probe_sdk.otlp import UnspecifiedDecisionAction
from sentinel_probe_sdk.otlp.receiver import LogReceiver
from sentinel_probe_sdk.otlp.wire import decode_return_logs

ROOT = Path(__file__).resolve().parents[3] / "testdata" / "probe-sdk-conformance"
ANCHOR_NS = 1_000_000_000
OUTCOMES = {
    "permit": "PERMIT",
    "deny": "DENY",
    "fail-open-permit": "FAIL_OPEN_PERMIT",
    "fail-closed-deny": "FAIL_CLOSED_DENY",
}
ACTIONS = {
    decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT"): "permit",
    decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY"): "deny",
}


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        assert key not in result, f"duplicate JSON key {key}"
        result[key] = value
    return result


def _load(relative):
    return json.loads((ROOT / relative).read_text(encoding="utf-8"), object_pairs_hook=_pairs)


def _suite():
    manifest = _load("manifest-v1.json")
    assert manifest["format_version"] == "1.6.0"
    paths = [entry["path"] for entry in manifest["suites"] if entry["kind"] == "decision_wait"]
    assert len(paths) == 1
    suite = _load(paths[0])
    assert suite["format_version"] == "1.6.0"
    assert suite["kind"] == "decision_wait"
    assert suite["cases"]
    return suite


class _WaitClock:
    """The scripted receiver clock described in the module docstring."""

    def __init__(self, vector, answers_request, deliver, close):
        self._vector = vector
        self._answers_request = answers_request
        self._deliver = deliver
        self._close = close
        armed = vector["expected"]["armed_wait_ns"]
        self._reads = []
        if armed is not None:
            armed = int(armed)
            self._reads.append(ANCHOR_NS)
            if "expire" in vector["on_wait"]:
                self._reads += [ANCHOR_NS + armed - 1, ANCHOR_NS + armed - 1, ANCHOR_NS + armed]
        self.consumed = 0
        # The adapter turns any exception, this one included, into an error outcome, so an
        # over-read is recorded here and fails assert_consumed rather than passing as "error".
        self.exhausted = False

    def __call__(self):
        if self.consumed >= len(self._reads):
            self.exhausted = True
            raise AssertionError(f"{self._vector['id']}: wait clock exhausted")
        value = self._reads[self.consumed]
        if self.consumed == 0 and self._vector["on_wait"][:1] == ["deliver"]:
            self._deliver()
        if self.consumed == 0 and self._vector["on_wait"] == ["close"]:
            self._close()
        self.consumed += 1
        return value

    def assert_consumed(self):
        """Never armed reads nothing; an answered arm reads once; otherwise every read."""
        vector = self._vector
        assert not self.exhausted, f"{vector['id']}: wait clock read past its script"
        if vector["expected"]["armed_wait_ns"] is None:
            want = 0
        elif vector["on_wait"][0] == "deliver" and self._answers_request:
            want = 1
        else:
            want = len(self._reads)
        assert self.consumed == want, (
            f"{vector['id']}: wait clock read {self.consumed}, want {want}"
        )


def _answer_request_id(answer):
    try:
        (item,) = decode_return_logs(answer)
    except UnspecifiedDecisionAction as refusal:
        return refusal.request_id
    return item.message.request_id


class _Deliveries:
    """Records how ``accept()`` took each delivery: "accepted" or "refused"."""

    def __init__(self, answer):
        self._answer = answer
        self.receiver = None
        self.taken = []

    def __call__(self):
        try:
            self.receiver.accept(self._answer)
        except UnspecifiedDecisionAction:
            self.taken.append("refused")
        else:
            self.taken.append("accepted")

    def assert_delivery(self, vector):
        want = vector["expected"]["delivery"]
        if want is None:
            assert self.taken == [], vector["id"]
        else:
            assert self.taken, vector["id"]
            assert all(taken == want for taken in self.taken), (vector["id"], self.taken)


def _harness(vector):
    answer = (ROOT / vector["answer"]).read_bytes()
    deliveries = _Deliveries(answer)
    clock = _WaitClock(
        vector,
        _answer_request_id(answer) == vector["request_id"],
        deliveries,
        lambda: deliveries.receiver.close(),
    )
    receiver = LogReceiver(now_ns=clock)
    deliveries.receiver = receiver
    for step in vector["before_ask"]:
        assert step == "deliver"
        deliveries()
    probe = ProbeClient(Config(source_handle="fixture-source"), log_receiver=receiver)
    return receiver, clock, probe.decide_func(), deliveries


def _filter(fixture_filter):
    event_filter = filter_pb2.EventFilter(epoch=int(fixture_filter["epoch"]))
    accepted = {}
    for fixture_spec in fixture_filter["specifications"]:
        spec = event_filter.specifications.add(
            specification_id=fixture_spec["id"],
            evaluation_mode=filter_pb2.EvaluationMode.Value("EVALUATION_MODE_ENFORCE"),
            readiness=filter_pb2.Readiness.Value("READINESS_ACTIVE"),
            latency_budget_nanoseconds=int(fixture_spec["latency_budget_ns"]),
            fail_mode=filter_pb2.FailMode.Value(
                "FAIL_MODE_CLOSED" if fixture_spec["fail_mode"] == "closed" else "FAIL_MODE_OPEN"
            ),
        )
        spec.event_match.event_kinds.extend(fixture_spec["event_kinds"])
        spec.event_match.delivery_mode = filter_pb2.DeliveryMode.Value(
            "DELIVERY_MODE_ASK_AND_BLOCK"
            if fixture_spec["delivery_mode"] == "ask_and_block"
            else "DELIVERY_MODE_SHIP_ASYNC"
        )
        accepted[fixture_spec["id"]] = filter_pb2.FailMode.Value(
            "FAIL_MODE_CLOSED"
            if fixture_spec["accepted_fail_mode"] == "closed"
            else "FAIL_MODE_OPEN"
        )
    return event_filter, accepted


def test_decision_wait_gate_cases_run_the_receiver_backed_adapter():
    suite = _suite()
    cases = [vector for vector in suite["cases"] if vector["via"] == "gate"]
    assert cases
    executed = []
    for vector in cases:
        receiver, clock, decide, deliveries = _harness(vector)
        try:
            event_filter, accepted = _filter(vector["filter"])
            reads = [int(value) for value in vector["clock_reads_ns"]]
            used = []
            requests = []

            def now(script=reads, consumed=used, case_id=vector["id"]):
                assert len(consumed) < len(script), f"{case_id}: exhausted gate clock"
                value = script[len(consumed)]
                consumed.append(value)
                return value

            def counted(request, calls=requests, inner=decide):
                calls.append(request)
                return inner(request)

            deadline = vector["local_deadline_ns"]
            result = gate(
                event_pb2.ProducerEvent(id="fixture-event", kind=vector["event"]["kind"]),
                event_filter,
                None if deadline is None else int(deadline),
                Deps(
                    decide=counted,
                    now_monotonic_ns=now,
                    accepted_fail_mode_for=lambda spec, modes=accepted: modes[
                        spec.specification_id
                    ],
                ),
                Options(
                    source_handle="fixture-source",
                    request_id=vector["request_id"],
                    idempotency_key="fixture-idempotency",
                ),
            )
            expected = vector["expected"]
            assert result.kind.name == OUTCOMES[expected["kind"]], vector["id"]
            assert len(requests) == expected["decide_calls"], vector["id"]
            assert len(used) == len(reads), vector["id"]
            assert requests[0].remaining_transport_budget_nanoseconds == int(
                expected["remaining_transport_budget_ns"]
            ), vector["id"]
            clock.assert_consumed()
            deliveries.assert_delivery(vector)
        finally:
            receiver.close()
        executed.append(vector["id"])
    write_report("decision_wait", "gate", suite["format_version"], executed)


def test_decision_wait_adapter_cases_run_against_the_receiver():
    suite = _suite()
    cases = [vector for vector in suite["cases"] if vector["via"] == "adapter"]
    assert cases
    executed = []
    for vector in cases:
        receiver, clock, decide, deliveries = _harness(vector)
        try:
            request = decision_pb2.DecideRequest(request_id=vector["request_id"])
            budget = vector["remaining_transport_budget_ns"]
            if budget is not None:
                request.remaining_transport_budget_nanoseconds = int(budget)
            for _ in range(int(vector.get("asks", "1"))):
                response, error = decide(request)
                result = (
                    "error" if error is not None else ACTIONS.get(response.action, "unexpected")
                )
                assert result == vector["expected"]["result"], vector["id"]
            clock.assert_consumed()
            deliveries.assert_delivery(vector)
        finally:
            receiver.close()
        executed.append(vector["id"])
    write_report("decision_wait", "adapter", suite["format_version"], executed)
