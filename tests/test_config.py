"""test_config — mirrors sdk/go/config/sourcetier_test.go."""

import pytest
from sentinel.model.v1 import common_pb2

from sentinel_probe_sdk.config.source_tier import (
    SourceEntry,
    TierAnchor,
    load_source_tier_config,
    parse_source_tier_config,
    tier_for_handle,
)

_TIER_ANCHOR = common_pb2.SourceTier.Value("SOURCE_TIER_ANCHOR")
_TIER_CONTRIBUTING = common_pb2.SourceTier.Value("SOURCE_TIER_CONTRIBUTING")
_TIER_UNSPECIFIED = common_pb2.SourceTier.Value("SOURCE_TIER_UNSPECIFIED")


def _must_load(document):
    return load_source_tier_config(document.encode("utf-8"))


def test_valid_config_parses():
    loaded = _must_load(
        '{"gateway.tool-calls": {"tier": "ANCHOR"}, "agent.runtime": {"tier": "CONTRIBUTING"}}'
    )
    assert len(loaded) == 2


def test_tier_for_handle_resolves_both_tiers():
    loaded = _must_load(
        '{"gateway.tool-calls": {"tier": "ANCHOR"}, "agent.runtime": {"tier": "CONTRIBUTING"}}'
    )
    assert tier_for_handle(loaded, "gateway.tool-calls") == _TIER_ANCHOR
    assert tier_for_handle(loaded, "agent.runtime") == _TIER_CONTRIBUTING


def test_undeclared_handle_is_an_error():
    loaded = _must_load('{"gateway.tool-calls": {"tier": "ANCHOR"}}')
    with pytest.raises(ValueError, match=r"no entry for source_handle 'unknown.handle'"):
        tier_for_handle(loaded, "unknown.handle")


def test_empty_config_never_defaults():
    loaded = _must_load("{}")
    assert len(loaded) == 0
    with pytest.raises(ValueError):
        tier_for_handle(loaded, "any.handle")


def test_invalid_tier_value_is_rejected():
    for document in [
        '{"bad.source": {"tier": "PRIMARY"}}',
        '{"bad.source": {"tier": "anchor"}}',  # case-sensitive
        '{"bad.source": {"tier": ""}}',
        '{"bad.source": {"tier": "SOURCE_TIER_ANCHOR"}}',  # proto spelling, not config
    ]:
        with pytest.raises(ValueError):
            load_source_tier_config(document.encode("utf-8"))


def test_non_string_tier_is_rejected():
    for document in [
        '{"bad.source": {"tier": 123}}',
        '{"bad.source": {"tier": null}}',
        '{"bad.source": {"tier": ["ANCHOR"]}}',
    ]:
        with pytest.raises(ValueError):
            load_source_tier_config(document.encode("utf-8"))


def test_missing_tier_is_rejected():
    with pytest.raises(ValueError):
        load_source_tier_config(b'{"bad.source": {"note": "x"}}')


def test_non_object_config_is_rejected():
    for document in [b'"not-an-object"', b"[]", b"42", b"null", b"not json at all"]:
        with pytest.raises(ValueError):
            load_source_tier_config(document)


def test_non_object_entry_is_rejected():
    with pytest.raises(ValueError):
        load_source_tier_config(b'{"bad.source": "ANCHOR"}')


def test_extra_keys_are_preserved():
    loaded = _must_load(
        '{"gateway.tool-calls": {"tier": "ANCHOR", "extra": "metadata", "owner": {"team": "platform"}}}'
    )
    entry = loaded["gateway.tool-calls"]
    assert entry.tier == TierAnchor
    assert entry.extra["extra"] == "metadata"
    assert isinstance(entry.extra["owner"], dict)
    assert entry.extra["owner"]["team"] == "platform"
    assert "tier" not in entry.extra


def test_dotted_handles_are_valid_keys():
    loaded = _must_load(
        '{"gateway.tool-calls": {"tier": "ANCHOR"}, "agent.runtime.v2": {"tier": "CONTRIBUTING"}}'
    )
    assert tier_for_handle(loaded, "gateway.tool-calls") == _TIER_ANCHOR
    assert tier_for_handle(loaded, "agent.runtime.v2") == _TIER_CONTRIBUTING


def test_parse_source_tier_config_is_parser_agnostic():
    loaded = parse_source_tier_config(
        {
            "gateway.tool-calls": {"tier": "ANCHOR", "weight": 3},
        }
    )
    assert tier_for_handle(loaded, "gateway.tool-calls") == _TIER_ANCHOR
    assert loaded["gateway.tool-calls"].extra["weight"] == 3


def test_tier_for_handle_rejects_hand_built_unknown_tier():
    hand_built = {"x": SourceEntry(tier="PRIMARY")}
    with pytest.raises(ValueError, match="unknown tier"):
        tier_for_handle(hand_built, "x")
