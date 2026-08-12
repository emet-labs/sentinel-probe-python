"""filter — attribute-level Event Filter projection (ADR-0006).

Go analog of sdk/go/filter/apply.go.

This is RELEVANCE PROJECTION, not sampling: it never drops a relevant event, never drops
an attribute any selecting Specification could need, and never invents data. Where the
answer is uncertain it over-approximates upward — keeping more than strictly necessary is
sound; keeping less is not.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sentinel_probe_sdk._internal.specmatch import selects

if TYPE_CHECKING:
    pass


def apply_filter(event, filter):
    """Project ``event`` against ``filter``.

    Returns a possibly attribute-trimmed ProducerEvent when at least one
    SpecificationFilter's EventMatch selects the event, and ``None`` when none does,
    meaning the event is irrelevant to every Specification and can be dropped entirely.

    The algorithm mirrors the Go reference step for step:

    1. collect the SpecificationFilters whose EventMatch selects the event;
    2. none selecting means drop, sound because no Specification depends on the event;
    3. if ANY selecting spec has an empty projected_attribute_keys, keep every attribute
       (over-approximate upward: that spec might need any of them);
    4. otherwise keep the union of the selecting specs' projected keys;
    5. rebuild the event with every other field unchanged. causal_predecessor_ids is NEVER
       trimmed — it is the causal skeleton, not an attribute.

    Aliasing contract: the returned event always carries a FRESHLY ALLOCATED attribute
    list. The AttributeEntry elements themselves are still shared with the input (shallow
    copy), so a caller must not mutate an entry in place.

    A ``None`` filter behaves as a filter with no specifications, i.e. drop.
    """
    if event is None:
        return None

    # 1. Collect the SpecificationFilters whose EventMatch selects the event.
    selecting = []
    if filter is not None:
        for spec in filter.specifications:
            if selects(spec, event):
                selecting.append(spec)

    # 2. No spec selects: drop entirely.
    if len(selecting) == 0:
        return None

    # 3. Any selecting spec with an empty projection set means keep everything.
    project_all = False
    for spec in selecting:
        match = spec.event_match
        if match is not None and len(list(match.projected_attribute_keys)) == 0:
            project_all = True
            break
        if match is None:
            # A spec with no EventMatch has an empty projection set -> keep everything.
            project_all = True
            break

    # 4. Otherwise keep the union of projected keys.
    if project_all:
        trimmed = list(event.attributes)
    else:
        projected: set[str] = set()
        for spec in selecting:
            match = spec.event_match
            if match is None:
                continue
            for key in match.projected_attribute_keys:
                projected.add(key)
        trimmed = [entry for entry in event.attributes if entry.key in projected]

    # 5. Rebuild with every other field unchanged.
    from sentinel.model.v1 import event_pb2

    result = event_pb2.ProducerEvent()
    result.id = event.id
    if event.HasField("sequence"):
        result.sequence.CopyFrom(event.sequence)
    result.schema_version = event.schema_version
    if event.HasField("acknowledged_filter_epoch"):
        result.acknowledged_filter_epoch = event.acknowledged_filter_epoch
    result.kind = event.kind
    if event.HasField("occurrence_time"):
        result.occurrence_time.CopyFrom(event.occurrence_time)
    result.attributes.extend(trimmed)
    result.claimed_capabilities.extend(event.claimed_capabilities)
    result.claimed_sensitivity = event.claimed_sensitivity
    result.causal_predecessor_ids.extend(event.causal_predecessor_ids)  # never trimmed
    return result
