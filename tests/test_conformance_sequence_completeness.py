"""The shared sequence_completeness conformance suite (#461).

Every scenario runs through the real allocator and heartbeat, and every
partial-success case through the real decoder. The suite is found through
manifest-v1.json.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from conformance_report import write_report
from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.emission.sequence import SequenceAllocator, SequenceError, Slot
from sentinel_probe_sdk.int128 import to_big_int
from sentinel_probe_sdk.otlp.heartbeat import FILTER_EPOCH_REGRESSED, CompletenessHeartbeat
from sentinel_probe_sdk.otlp.partial_success import UndecodableResponse, rejected_spans

ROOT = Path(__file__).resolve().parents[1] / "testdata" / "probe-sdk-conformance"

SCENARIO_KEYS = {"id", "start", "steps"}
ACTIVE = common_pb2.SourceActivityState.Value("SOURCE_ACTIVITY_STATE_ACTIVE")
IDLE = common_pb2.SourceActivityState.Value("SOURCE_ACTIVITY_STATE_INTENTIONALLY_IDLE")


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
    paths = [
        entry["path"] for entry in manifest["suites"] if entry["kind"] == "sequence_completeness"
    ]
    assert len(paths) == 1
    suite = _load(paths[0])
    assert suite["format_version"] == "1.3.0"
    assert suite["kind"] == "sequence_completeness"
    ids = [case["id"] for case in suite["cases"]]
    assert len(ids) == len(set(ids))
    return suite


SUITE = _suite()
SCENARIOS = [case for case in SUITE["cases"] if set(case) == SCENARIO_KEYS]
PARTIAL = [case for case in SUITE["cases"] if "response_hex" in case]


def test_every_case_is_executed():
    assert SCENARIOS and PARTIAL
    assert len(SCENARIOS) + len(PARTIAL) == len(SUITE["cases"])


@pytest.mark.parametrize("case", PARTIAL, ids=[case["id"] for case in PARTIAL])
def test_partial_success(case):
    body = bytes.fromhex(case["response_hex"])
    if case.get("undecodable"):
        with pytest.raises(UndecodableResponse):
            rejected_spans(body)
    else:
        assert rejected_spans(body) == int(case["rejected_spans"])
    write_report("sequence_completeness", case["id"], SUITE["format_version"], [case["id"]])


def _optional(value):
    return None if value is None else int(value)


def _restates(signal, earlier) -> bool:
    if earlier is None:
        return False
    normalized = common_pb2.ProducerCompletenessSignal()
    normalized.CopyFrom(signal)
    normalized.producer_reported_at.nanoseconds.CopyFrom(earlier.producer_reported_at.nanoseconds)
    return normalized.SerializeToString(deterministic=True) == earlier.SerializeToString(
        deterministic=True
    )


def _expect_signal(label, sent, expected):
    decoded = common_pb2.ProducerCompletenessSignal()
    decoded.ParseFromString(sent.SerializeToString())
    # Presence must survive the wire, including zero.
    for field in ("last_emitted", "complete_through", "acknowledged_filter_epoch"):
        assert decoded.HasField(field), f"{label}: {field} absent"
    assert decoded.sequence_epoch == int(expected["sequence_epoch"]), label
    assert decoded.last_emitted == int(expected["last_emitted"]), label
    assert decoded.complete_through == int(expected["complete_through"]), label
    assert decoded.acknowledged_filter_epoch == int(expected["acknowledged_filter_epoch"]), label
    assert decoded.activity == (IDLE if expected["activity"] == "idle" else ACTIVE), label
    for time, nanos in (
        (decoded.producer_reported_at, expected["reported_at_ns"]),
        (decoded.activity_since, expected["activity_since_ns"]),
    ):
        assert time.clock_domain_id == "unix", label
        assert time.uncertainty_nanoseconds == 0, label
        assert to_big_int(time.nanoseconds) == int(nanos), label
    # Epoch-chain fields 8-11: asserted only when a vector lists them.
    if "attempted" in expected:
        assert decoded.HasField("attempted"), label
        assert decoded.attempted == int(expected["attempted"]), label
    if "predecessor_epoch" in expected:
        if expected["predecessor_epoch"] is None:
            assert not decoded.HasField("predecessor_epoch"), label
        else:
            assert decoded.predecessor_epoch == int(expected["predecessor_epoch"]), label
    if "sealed_at_ns" in expected:
        if expected["sealed_at_ns"] is None:
            assert not decoded.HasField("sealed_at"), label
        else:
            assert decoded.sealed_at.clock_domain_id == "unix", label
            assert decoded.sealed_at.uncertainty_nanoseconds == 0, label
            assert to_big_int(decoded.sealed_at.nanoseconds) == int(expected["sealed_at_ns"]), label
    if "superseded" in expected:
        # `false` means absent: the SDK never sends an explicit false.
        assert decoded.HasField("superseded") == expected["superseded"], label


@pytest.mark.parametrize("case", SCENARIOS, ids=[case["id"] for case in SCENARIOS])
def test_scenario(case):
    clock = {"ms": int(case["start"]["clock_unix_ms"])}
    filter_epoch = {"value": None}
    outcomes = []
    sent = []
    errors = []

    def now():
        return clock["ms"] * 1_000_000

    def send(signal):
        sent.append(signal)
        assert outcomes, f"{case['id']}: an unexpected signal was sent"
        if outcomes.pop(0) != "accepted":
            raise RuntimeError("409 refused")

    def pair(epoch, previous):
        allocator = SequenceAllocator(now_unix_ns=now, epoch=epoch, previous_epoch=previous)
        heartbeat = CompletenessHeartbeat(
            allocator,
            send=send,
            filter_epoch=lambda: filter_epoch["value"],
            now_unix_ns=now,
            interval_ms=0,
            on_error=errors.append,
        )
        return allocator, heartbeat

    allocator, heartbeat = pair(
        _optional(case["start"]["epoch"]), _optional(case["start"]["previous_epoch"])
    )
    previous = None

    for index, step in enumerate(case["steps"]):
        label = f"{case['id']} step {index} ({step['op']})"
        op = step["op"]
        if op == "allocate_pending":
            # The allocate half of a hook entry an earlier `attempt` step already counted.
            expected = Slot(int(step["expect"]["epoch"]), int(step["expect"]["number"]))
            assert allocator.allocate() == expected, label
        elif op == "allocate":
            if "expect_error" in step:
                with pytest.raises(SequenceError) as error:
                    allocator.note_attempt()
                    allocator.allocate()
                assert error.value.code == step["expect_error"], label
            else:
                expected = Slot(int(step["expect"]["epoch"]), int(step["expect"]["number"]))
                allocator.note_attempt()  # one hook entry: the attempt first (C1), then the slot
                assert allocator.allocate() == expected, label
        elif op in ("export_ok", "export_fail", "filter_drop"):
            slot = Slot(int(step["epoch"]), int(step["number"]))
            if op == "export_ok":
                allocator.mark_exported(slot)
            elif op == "export_fail":
                allocator.mark_failed(slot)
            else:
                allocator.mark_filtered(slot, int(step["filter_epoch"]))
        elif op == "set_filter_epoch":
            filter_epoch["value"] = _optional(step["epoch"])
        elif op == "clock":
            clock["ms"] = int(step["unix_ms"])
        elif op == "attempt":
            allocator.note_attempt()  # a hook entry that fails before allocation
        elif op == "idle":
            heartbeat.declare_idle()
        elif op == "active":
            heartbeat.declare_active()
        elif op in ("tick", "shutdown"):
            outcomes[:] = list(step["send"])
            sent.clear()
            errors.clear()
            reports = heartbeat.report() if op == "tick" else heartbeat.shutdown()
            assert len(sent) == len(step["expect"]), label
            assert [report.signal for report in reports] == sent, label
            assert [report.accepted for report in reports] == [
                outcome == "accepted" for outcome in step["send"]
            ], label
            for position, expected in enumerate(step["expect"]):
                signal = sent[position]
                _expect_signal(f"{label} signal {position}", signal, expected)
                assert _restates(signal, previous) == expected["restates_previous"], label
                previous = signal
            assert [
                {
                    "first": str(item.first),
                    "last": str(item.last),
                    "filter_epoch": str(item.filter_epoch),
                }
                for item in allocator.declaration().filtered
            ] == step["filtered"], label
            codes = [error.code for error in errors]
            if "expect_error" in step:
                assert step["expect_error"] in codes, label
            else:
                assert FILTER_EPOCH_REGRESSED not in codes, label
        elif op == "restart":
            clock["ms"] = int(step["clock_unix_ms"])
            inherited = step["previous_epoch"]
            previous_epoch = allocator.epoch() if inherited == "inherit" else _optional(inherited)
            if "expect_error" in step:
                with pytest.raises(SequenceError) as error:
                    pair(_optional(step["epoch"]), previous_epoch)
                assert error.value.code == step["expect_error"], label
            else:
                allocator, heartbeat = pair(_optional(step["epoch"]), previous_epoch)
        else:
            pytest.fail(f"{label}: unknown op")
    write_report("sequence_completeness", case["id"], SUITE["format_version"], [case["id"]])
