"""specmatch — the single definition of "does this SpecificationFilter select this
ProducerEvent", shared by the filter and enforcement packages.

Go analog of sdk/go/internal/specmatch/specmatch.go. Lives under ``_internal``
deliberately: it is not re-exported from the public barrel, mirroring the Go
``internal/`` package's visibility.

``Selects`` reports whether ``spec``'s ``EventMatch`` selects ``event``: its
``event_kinds`` is empty, or it includes ``event.kind``. A spec with no ``EventMatch``
at all selects everything, defensively — the same over-approximate-upward choice
ADR-0006 requires of the projection itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    pass


def selects(spec, event) -> bool:
    """Report whether ``spec``'s EventMatch selects ``event``.

    ``spec`` may be ``None`` (nil-safe: a nil spec selects defensively, matching the Go
    reference). An empty ``event_kinds`` list matches every kind.
    """
    if spec is None:
        return True
    match = spec.event_match
    if match is None:
        return True
    kinds = list(match.event_kinds)
    if len(kinds) == 0:
        return True
    return event.kind in kinds
