"""Language-neutral Probe SDK conformance vectors."""

import json
import re
from pathlib import Path

import pytest
from sentinel.model.v1 import common_pb2, event_pb2, filter_pb2

from sentinel_probe_sdk._internal.specmatch import selects
from sentinel_probe_sdk.int128 import from_big_int, to_big_int

ROOT = Path(__file__).resolve().parents[3] / "testdata" / "probe-sdk-conformance"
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
    if value["format_version"] != "1.0.0":
        raise Rejected("version")
    if value["kind"] not in {"spec_match", "int128", "enforcement_gate"}:
        raise Rejected("unknown-token")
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
    assert [entry["kind"] for entry in manifest["suites"]] == [
        "spec_match",
        "int128",
        "enforcement_gate",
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


def test_int128_vectors_assert_words_and_independent_decode():
    suite = load("int128-v1.json")
    for vector in suite["cases"]:
        value = int(vector["value"])
        encoded = from_big_int(value)
        assert encoded.high == int(vector["high"]), vector["id"]
        assert encoded.low == int(vector["low"]), vector["id"]
        words = common_pb2.Int128(high=int(vector["high"]), low=int(vector["low"]))
        assert to_big_int(words) == value, vector["id"]
