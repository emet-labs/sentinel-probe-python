"""Language-neutral Probe SDK conformance vectors."""

import json
import re
from pathlib import Path

import pytest
from conformance_report import write_report
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from sentinel.model.v1 import common_pb2, event_pb2, filter_pb2, verdict_pb2
from sentinel.probe.v1 import decision_pb2

from sentinel_probe_sdk._internal.specmatch import selects
from sentinel_probe_sdk.emission.span_to_event import SpanRejected, event_from_ended_span
from sentinel_probe_sdk.enforcement.gate import Deps, Options, gate
from sentinel_probe_sdk.int128 import from_big_int, to_big_int
from sentinel_probe_sdk.otlp import UnspecifiedDecisionAction
from sentinel_probe_sdk.otlp.wire import decode_return_logs

ROOT = Path(__file__).resolve().parents[1] / "testdata" / "probe-sdk-conformance"
DECIMAL = re.compile(r"^(0|-?[1-9][0-9]*)$")


class Rejected(ValueError):
    def __init__(self, category):
        super().__init__(category)
        self.category = category


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Rejected("duplicate-key")
        result[key] = value
    return result


def _exact_keys(value, required):
    missing = required - value.keys()
    if missing:
        raise Rejected("missing-field")
    if value.keys() - required:
        raise Rejected("unknown-field")


def load(relative):
    value = json.loads((ROOT / relative).read_text(encoding="utf-8"), object_pairs_hook=_pairs)
    _exact_keys(value, {"format_version", "kind", "cases"})
    version = value["format_version"]
    if version == "1.0.0":
        if value["kind"] not in {"spec_match", "int128", "enforcement_gate"}:
            raise Rejected("unknown-token")
    elif version == "1.1.0":
        if value["kind"] != "otlp_signal":
            raise Rejected("unknown-token")
    elif version == "1.2.0":
        if value["kind"] not in {"decision_wait", "filter_store"}:
            raise Rejected("unknown-token")
    elif version == "1.3.0":
        if value["kind"] != "sequence_completeness":
            raise Rejected("unknown-token")
    elif version == "1.5.0":
        if value["kind"] != "decision_wait":
            raise Rejected("unknown-token")
    elif version == "1.6.0":
        if value["kind"] not in {"decision_wait", "otlp_signal"}:
            raise Rejected("unknown-token")
    else:
        raise Rejected("version")
    ids = [case.get("id") for case in value["cases"]]
    if len(ids) != len(set(ids)):
        raise Rejected("duplicate-id")
    if value["kind"] == "int128":
        for case in value["cases"]:
            _exact_keys(case, {"id", "value", "high", "low"})
            if any(not DECIMAL.fullmatch(case[field]) for field in ("value", "high", "low")):
                raise Rejected("integer-lexeme")
            number, high, low = (int(case[field]) for field in ("value", "high", "low"))
            if not -(1 << 127) <= number < (1 << 127):
                raise Rejected("integer-range")
            if not -(1 << 63) <= high < (1 << 63) or not 0 <= low < (1 << 64):
                raise Rejected("integer-range")
    return value


def test_manifest_dispatches_every_known_suite():
    manifest = json.loads((ROOT / "manifest-v1.json").read_text(encoding="utf-8"))
    assert manifest["format_version"] == "1.6.0"
    assert [entry["kind"] for entry in manifest["suites"]] == [
        "spec_match",
        "int128",
        "enforcement_gate",
        "otlp_signal",
        "sequence_completeness",
        "decision_wait",
        "filter_store",
    ]
    for entry in manifest["suites"]:
        assert load(entry["path"])["kind"] == entry["kind"]


def test_shared_malformed_corpus_is_rejected_by_category():
    manifest = json.loads((ROOT / "manifest-v1.json").read_text(encoding="utf-8"))
    for entry in manifest["malformed"]:
        with pytest.raises(Rejected) as error:
            load(entry["path"])
        assert error.value.category == entry["rejection_category"], entry["path"]


def test_spec_match_vectors():
    suite = load("spec-match-v1.json")
    executed = []
    for vector in suite["cases"]:
        spec = filter_pb2.SpecificationFilter()
        match = vector["specification_filter"]["event_match"]
        if match is not None:
            spec.event_match.event_kinds.extend(match["event_kinds"])
            spec.event_match.projected_attribute_keys.extend(match["projected_attribute_keys"])
            spec.event_match.delivery_mode = filter_pb2.DeliveryMode.Value(
                "DELIVERY_MODE_ASK_AND_BLOCK"
                if match["delivery_mode"] == "ask_and_block"
                else "DELIVERY_MODE_SHIP_ASYNC"
            )
        event = event_pb2.ProducerEvent(kind=vector["producer_event"]["kind"])
        assert selects(spec, event) is vector["expected"], vector["id"]
        executed.append(vector["id"])
    write_report("spec_match", "vectors", suite["format_version"], executed)


def test_int128_vectors_assert_words_and_independent_decode():
    suite = load("int128-v1.json")
    executed = []
    for vector in suite["cases"]:
        value = int(vector["value"])
        encoded = from_big_int(value)
        assert encoded.high == int(vector["high"]), vector["id"]
        assert encoded.low == int(vector["low"]), vector["id"]
        words = common_pb2.Int128(high=int(vector["high"]), low=int(vector["low"]))
        assert to_big_int(words) == value, vector["id"]
        executed.append(vector["id"])
    write_report("int128", "vectors", suite["format_version"], executed)


def test_enforcement_gate_vectors_execute_production_gate():
    suite = load("enforcement-gate-v1.json")
    executed = []
    actions = {
        "permit": "DECISION_ACTION_PERMIT",
        "deny": "DECISION_ACTION_DENY",
        "defer": "DECISION_ACTION_DEFER",
        "unspecified": "DECISION_ACTION_UNSPECIFIED",
    }
    outcome_names = {
        "no-filter": "NO_FILTER",
        "permit": "PERMIT",
        "deny": "DENY",
        "defer": "DEFER",
        "fail-open-permit": "FAIL_OPEN_PERMIT",
        "fail-closed-deny": "FAIL_CLOSED_DENY",
    }
    for vector in suite["cases"]:
        event = event_pb2.ProducerEvent(id="fixture-event", kind=vector["event"]["kind"])
        fixture_filter = vector["filter"]
        event_filter = None
        accepted = {}
        if fixture_filter is not None:
            event_filter = filter_pb2.EventFilter(epoch=int(fixture_filter["epoch"]))
            for fixture_spec in fixture_filter["specifications"]:
                spec = event_filter.specifications.add(
                    specification_id=fixture_spec["id"],
                    evaluation_mode=filter_pb2.EvaluationMode.Value("EVALUATION_MODE_ENFORCE"),
                    readiness=filter_pb2.Readiness.Value("READINESS_ACTIVE"),
                    latency_budget_nanoseconds=int(fixture_spec["latency_budget_ns"]),
                    fail_mode=filter_pb2.FailMode.Value(
                        "FAIL_MODE_CLOSED"
                        if fixture_spec["fail_mode"] == "closed"
                        else "FAIL_MODE_OPEN"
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
        reads = iter(int(value) for value in vector["clock_reads_ns"])
        used_reads = []
        requests = []

        case_id = vector["id"]
        decider_result = vector["decider"]["result"]

        def now(script=reads, consumed=used_reads, current_id=case_id):
            try:
                value = next(script)
            except StopIteration as exc:
                raise AssertionError(f"{current_id}: exhausted clock script") from exc
            consumed.append(value)
            return value

        def decide(request, calls=requests, result=decider_result):
            calls.append(request)
            if result == "transport_error":
                return None, RuntimeError("fixture-transport-error")
            action = decision_pb2.DecisionAction.Value(actions[result])
            return decision_pb2.DecideResponse(action=action), None

        result = gate(
            event,
            event_filter,
            None if vector["local_deadline_ns"] is None else int(vector["local_deadline_ns"]),
            Deps(
                decide=decide,
                now_monotonic_ns=now,
                accepted_fail_mode_for=lambda spec, modes=accepted: modes[spec.specification_id],
            ),
            Options(
                source_handle="fixture-source",
                request_id="fixture-request",
                idempotency_key="fixture-idempotency",
            ),
        )
        assert result.kind.name == outcome_names[vector["expected"]["kind"]], vector["id"]
        assert len(requests) == vector["expected"]["decide_calls"], vector["id"]
        assert len(used_reads) == len(vector["clock_reads_ns"]), vector["id"]
        with pytest.raises(StopIteration):
            next(reads)
        if requests:
            request = requests[0]
            assert request.request_id == "fixture-request"
            assert request.idempotency_key == "fixture-idempotency"
            assert request.source_handle == "fixture-source"
            assert request.producer_event == event
            expected_budget = vector["expected"].get("remaining_transport_budget_ns")
            if expected_budget is None:
                assert not request.HasField("remaining_transport_budget_nanoseconds")
            else:
                assert request.remaining_transport_budget_nanoseconds == int(expected_budget)
        executed.append(vector["id"])
    write_report("enforcement_gate", "vectors", suite["format_version"], executed)


_ACTIVITIES = {
    "active": "SOURCE_ACTIVITY_STATE_ACTIVE",
    "idle": "SOURCE_ACTIVITY_STATE_INTENTIONALLY_IDLE",
}
_OUTCOMES = {
    "satisfy": "VERDICT_OUTCOME_SATISFY",
    "violate": "VERDICT_OUTCOME_VIOLATE",
    "inconclusive": "VERDICT_OUTCOME_INCONCLUSIVE",
}
_ACTIONS = {
    "permit": "DECISION_ACTION_PERMIT",
    "deny": "DECISION_ACTION_DENY",
    "defer": "DECISION_ACTION_DEFER",
}


class _Context:
    def __init__(self, span_id, trace_id):
        self.span_id = span_id
        self.trace_id = trace_id

    @property
    def is_valid(self):
        return any(self.span_id) and any(self.trace_id)


class _EndedSpan:
    def __init__(self, proto):
        self.name = proto.name
        self.start_time = proto.start_time_unix_nano
        self.end_time = proto.end_time_unix_nano
        self.attributes = [(item.key, _python_value(item.value)) for item in proto.attributes]
        self.parent = (
            _Context(proto.parent_span_id, b"\x11" * 16) if any(proto.parent_span_id) else None
        )
        self.links = []
        self.events = []
        self.dropped_attributes_count = proto.dropped_attributes_count
        self.dropped_links_count = proto.dropped_links_count
        self.dropped_events_count = proto.dropped_events_count


def _python_value(value):
    which = value.WhichOneof("value")
    if which == "string_value":
        return value.string_value
    if which == "int_value":
        return value.int_value
    if which == "bool_value":
        return value.bool_value
    if which == "double_value":
        return value.double_value
    raise AssertionError(which)


def _otlp_bytes(relative):
    path = (ROOT / relative).resolve()
    if (ROOT.parent / "otlp").resolve() not in path.parents:
        raise AssertionError(relative)
    return path.read_bytes()


def _trace_events(body):
    request = trace_service_pb2.ExportTraceServiceRequest()
    request.ParseFromString(body)
    spans = [
        span
        for resource in request.resource_spans
        for scope in resource.scope_spans
        for span in scope.spans
    ]
    return [event_from_ended_span(_EndedSpan(span)) for span in spans]


def _one_log(body):
    request = logs_service_pb2.ExportLogsServiceRequest()
    request.ParseFromString(body)
    records = [
        record
        for resource in request.resource_logs
        for scope in resource.scope_logs
        for record in scope.log_records
    ]
    assert len(records) == 1
    return records[0]


def _string_attr(record, key):
    for attribute in record.attributes:
        if attribute.key == key and attribute.value.WhichOneof("value") == "string_value":
            return attribute.value.string_value
    return None


def test_otlp_signal_vectors_decode_events_and_messages():
    suite = json.loads((ROOT / "otlp-signal-v1.json").read_text(encoding="utf-8"))
    assert suite["format_version"] == "1.6.0"
    assert suite["kind"] == "otlp_signal"
    ids = [case["id"] for case in suite["cases"]]
    assert len(ids) == len(set(ids))
    executed = []
    for case in suite["cases"]:
        body = _otlp_bytes(case["path"])
        if case["signal"] == "trace" and case.get("reject") is True:
            with pytest.raises(SpanRejected):
                _trace_events(body)
            executed.append(case["id"])
            continue
        if case["signal"] == "trace":
            events = _trace_events(body)
            assert len(events) == len(case["events"]), case["id"]
            for event, want in zip(events, case["events"]):
                assert event.id == want["id"], case["id"]
                assert event.kind == want["kind"], case["id"]
                assert event.sequence.epoch == int(want["sequence_epoch"]), case["id"]
                assert event.sequence.sequence == int(want["sequence_number"]), case["id"]
                assert list(event.causal_predecessor_ids) == want["predecessors"], case["id"]
            executed.append(case["id"])
            continue
        if case["signal"] == "completeness":
            record = _one_log(body)
            want = case["completeness"]
            assert (
                _string_attr(record, "sentinel.payload.type")
                == "sentinel.model.v1.ProducerCompletenessSignal"
            )
            assert _string_attr(record, "sentinel.source_handle") == want["source_handle"]
            signal = common_pb2.ProducerCompletenessSignal()
            signal.ParseFromString(record.body.bytes_value)
            assert signal.sequence_epoch == int(want["sequence_epoch"])
            assert signal.last_emitted == int(want["last_emitted"])
            assert signal.complete_through == int(want["complete_through"])
            assert signal.acknowledged_filter_epoch == int(want["acknowledged_filter_epoch"])
            assert signal.producer_reported_at.clock_domain_id == want["clock_domain_id"]
            assert to_big_int(signal.producer_reported_at.nanoseconds) == int(want["occurrence_ns"])
            assert signal.producer_reported_at.uncertainty_nanoseconds == int(
                want["uncertainty_nanoseconds"]
            )
            assert (
                common_pb2.SourceActivityState.Name(signal.activity)
                == _ACTIVITIES[want["activity"]]
            )
            # A key the case omits must be absent from the wire (the legacy encoding).
            for key, field in (
                ("predecessor_epoch", "predecessor_epoch"),
                ("attempted", "attempted"),
                ("superseded", "superseded"),
                ("sealed_at_ns", "sealed_at"),
            ):
                assert signal.HasField(field) == (key in want), (case["id"], key)
            if "predecessor_epoch" in want:
                assert signal.predecessor_epoch == int(want["predecessor_epoch"])
            if "attempted" in want:
                assert signal.attempted == int(want["attempted"])
            if "superseded" in want:
                assert signal.superseded is want["superseded"]
            if "sealed_at_ns" in want:
                assert to_big_int(signal.sealed_at.nanoseconds) == int(want["sealed_at_ns"])
            executed.append(case["id"])
            continue
        if case.get("reject") is True:
            # An unspecified DecideResponse action rejects the whole export (#489).
            assert case["signal"] == "decide_response", case["id"]
            with pytest.raises(UnspecifiedDecisionAction):
                decode_return_logs(body)
            executed.append(case["id"])
            continue
        decoded = decode_return_logs(body)
        assert len(decoded) == 1, case["id"]
        message = decoded[0].message
        if case["signal"] == "verdict":
            want = case["verdict"]
            assert decoded[0].payload_type == "sentinel.model.v1.Verdict"
            assert message.id == want["id"]
            assert verdict_pb2.VerdictOutcome.Name(message.outcome) == _OUTCOMES[want["outcome"]]
            executed.append(case["id"])
            continue
        if case["signal"] == "event_filter":
            want = case["event_filter"]
            assert decoded[0].payload_type == "sentinel.model.v1.EventFilter"
            assert message.epoch == int(want["epoch"])
            assert [spec.specification_id for spec in message.specifications] == want[
                "specification_ids"
            ]
            executed.append(case["id"])
            continue
        want = case["decide_response"]
        assert decoded[0].payload_type == "sentinel.probe.v1.DecideResponse"
        assert message.request_id == want["request_id"]
        assert decision_pb2.DecisionAction.Name(message.action) == _ACTIONS[want["action"]]
        assert [
            (spec.specification_id, decision_pb2.DecisionAction.Name(spec.action))
            for spec in message.specifications
        ] == [(spec["id"], _ACTIONS[spec["action"]]) for spec in want["specifications"]]
        executed.append(case["id"])
    write_report("otlp_signal", "vectors", suite["format_version"], executed)
