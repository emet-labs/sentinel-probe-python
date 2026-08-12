"""config — read a Probe's source tier from deployment configuration (ADR-0022).

Go analog of sdk/go/config/sourcetier.go.

Tier is NEVER hard-coded. There is deliberately no list of anchor handles anywhere in this
SDK: the deployment declares tiers, the Probe reads them at init and looks up its own
``source_handle``. An undeclared handle is an error, never a silent default — defaulting
would quietly demote or promote a source's evidentiary weight.

S2 fix (adversarial review): ``tier_for_handle`` raises ``ValueError`` for unknown tier
strings, mirroring Go's ``default:`` case.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict

from sentinel.model.v1 import common_pb2

# Tier values accepted in configuration. These are the deployment-facing spellings, not the
# proto constant names; ``tier_for_handle`` maps them to ``SourceTier``.
TierAnchor = "ANCHOR"
TierContributing = "CONTRIBUTING"

_TIER_ANCHOR = common_pb2.SourceTier.Value("SOURCE_TIER_ANCHOR")
_TIER_CONTRIBUTING = common_pb2.SourceTier.Value("SOURCE_TIER_CONTRIBUTING")
_TIER_UNSPECIFIED = common_pb2.SourceTier.Value("SOURCE_TIER_UNSPECIFIED")


@dataclass
class SourceEntry:
    """One source's declared configuration.

    Attributes:
        tier: ``"ANCHOR"`` or ``"CONTRIBUTING"``. Any other value is rejected at parse time.
        extra: Every other key in the entry, preserved rather than rejected. Mirrors the
            reference's zod ``.passthrough()``: a deployment may carry its own annotations
            alongside the tier, and the SDK is not the right place to police them.
    """

    tier: str
    extra: Dict[str, Any] = field(default_factory=dict)


SourceTierConfig = Dict[str, SourceEntry]
"""Maps ``source_handle`` to its declared entry."""


def load_source_tier_config(raw: bytes) -> SourceTierConfig:
    """Parse JSON configuration bytes."""
    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"source-tier: invalid JSON: {e}") from e
    if not isinstance(decoded, dict):
        raise ValueError(f"source-tier: config must be an object, got {type(decoded).__name__}")
    return parse_source_tier_config(decoded)


def parse_source_tier_config(raw: Dict[str, Any]) -> SourceTierConfig:
    """Validate configuration that has already been decoded, so a host can use whatever
    parser it likes — the reference's ``loadSourceTierConfig`` takes ``unknown`` for the
    same reason. YAML decoding in particular stays out of the SDK: the host decodes and
    calls this.
    """
    config: SourceTierConfig = {}
    for handle, value in raw.items():
        if not isinstance(value, dict):
            raise ValueError(
                f"source-tier: entry for {handle!r} must be an object, got {type(value).__name__}"
            )
        if "tier" not in value:
            raise ValueError(f"source-tier: entry for {handle!r} has no tier")
        tier = value["tier"]
        if not isinstance(tier, str):
            raise ValueError(
                f"source-tier: tier for {handle!r} must be a string, got {type(tier).__name__}"
            )
        if tier != TierAnchor and tier != TierContributing:
            raise ValueError(
                f"source-tier: unknown tier {tier!r} for {handle!r}, want {TierAnchor!r} or {TierContributing!r}"
            )
        extra = {k: v for k, v in value.items() if k != "tier"}
        config[handle] = SourceEntry(tier=tier, extra=extra)
    return config


def tier_for_handle(config: SourceTierConfig, source_handle: str) -> int:
    """Resolve the proto ``SourceTier`` for a ``source_handle``.

    An undeclared handle is an error. It is never ``SOURCE_TIER_UNSPECIFIED`` and never a
    default: a source whose tier nobody declared has no business claiming one.

    S2 fix: raises ``ValueError`` for unknown tier strings, mirroring Go's ``default:``
    case. A caller can still build a ``SourceTierConfig`` by hand with an unknown tier;
    this catches that branch too.
    """
    entry = config.get(source_handle)
    if entry is None:
        raise ValueError(f"source-tier: no entry for source_handle {source_handle!r}")
    if entry.tier == TierAnchor:
        return _TIER_ANCHOR
    if entry.tier == TierContributing:
        return _TIER_CONTRIBUTING
    raise ValueError(
        f"source-tier: unknown tier {entry.tier!r} for source_handle {source_handle!r}"
    )
