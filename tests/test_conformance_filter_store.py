"""The filter_store suite (manifest-v1.json, 1.6.0) through the production FilterStore.

Epochs are decimal strings parsed with ``int``, so the full unsigned 64-bit range is exact.
"""

import json
from pathlib import Path

from conformance_report import write_report
from sentinel.model.v1 import filter_pb2

from sentinel_probe_sdk.client.filter_store import FilterStore

ROOT = Path(__file__).resolve().parents[1] / "testdata" / "probe-sdk-conformance"


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        assert key not in result, f"duplicate JSON key {key}"
        result[key] = value
    return result


def _load(relative):
    return json.loads((ROOT / relative).read_text(encoding="utf-8"), object_pairs_hook=_pairs)


def _epoch(value):
    return None if value is None else int(value)


def _build(fixture):
    event_filter = filter_pb2.EventFilter()
    if fixture["epoch"] is not None:
        event_filter.epoch = int(fixture["epoch"])
    event_filter.specifications.add(specification_id=fixture["label"])
    return event_filter


def test_filter_store_vectors_replay_the_production_store():
    manifest = _load("manifest-v1.json")
    assert manifest["format_version"] == "1.6.0"
    paths = [entry["path"] for entry in manifest["suites"] if entry["kind"] == "filter_store"]
    assert len(paths) == 1
    suite = _load(paths[0])
    assert suite["format_version"] == "1.2.0"
    assert suite["kind"] == "filter_store"
    assert suite["cases"]
    executed = []
    for vector in suite["cases"]:
        applied = None if vector["initial"] is None else _build(vector["initial"])
        store = FilterStore(applied)
        # The held object is asserted until an equal-epoch set, which pins only content.
        track_identity = True
        for index, step in enumerate(vector["steps"]):
            at = f"{vector['id']} step {index}"
            if step["op"] == "should_refresh":
                assert store.should_refresh(_epoch(step["epoch"])) is step["expected"], at
                continue
            assert step["op"] == "set", at
            offered = _build(step["filter"])
            replaced = store.set(offered)
            expected = step["expected"]
            if "applied" in expected:
                assert replaced is expected["applied"], at
                if replaced:
                    applied = offered
            else:
                track_identity = False
            held = store.get()
            if track_identity:
                assert held is applied, at
            assert [spec.specification_id for spec in held.specifications] == [
                expected["held"]["label"]
            ], at
            want_epoch = _epoch(expected["held"]["epoch"])
            assert held.HasField("epoch") is (want_epoch is not None), at
            assert store.epoch() == want_epoch, at
        executed.append(vector["id"])
    write_report("filter_store", "vectors", suite["format_version"], executed)
