"""Keeps the sealed Sequence Epoch of one run for the next one (EME-490).

A clean restart then declares it as its predecessor and needs no
``rearm-activation``. Use one file per source and process, on storage that
outlives the process, and delete it if Sentinel's store is reset.
"""

from __future__ import annotations

import os
import re
from typing import Optional, Sequence, Union

from sentinel_probe_sdk.emission.sequence import SequenceDeclaration
from sentinel_probe_sdk.otlp.heartbeat import CompletenessReport

__all__ = ["save_sealed_epoch", "take_sealed_epoch"]

Path = Union[str, "os.PathLike[str]"]

_SAVED_EPOCH = re.compile(r"[1-9][0-9]{0,18}")


def take_sealed_epoch(path: Path) -> Optional[int]:
    """Read and remove the file at ``path``.

    Pass the result as the allocator's ``previous_epoch``. ``None`` when there is
    no file. Raises ``OSError`` or ``ValueError`` when the file cannot be taken or
    read; the run then claims no predecessor.
    """
    try:
        with open(path, "rb") as file:
            content = file.read()
    except FileNotFoundError:
        return None
    # Removed before use: a claim that cannot be consumed is not made.
    os.remove(path)
    text = content.decode("ascii", errors="replace").strip()
    if _SAVED_EPOCH.fullmatch(text) is None:
        raise ValueError(f"unreadable epoch state file: {os.fspath(path)}")
    return int(text)


def save_sealed_epoch(
    path: Path,
    declared: SequenceDeclaration,
    reports: Sequence[CompletenessReport],
) -> bool:
    """Write the current epoch to ``path`` if its close was accepted.

    The epoch must be sealed with ``attempted == last_emitted == complete_through``,
    and ``reports``, the result of the heartbeat's ``shutdown()``, must show that
    Sentinel accepted that close. Call it after the span exporter has shut down,
    with the allocator's ``declaration()`` from after that. Returns whether it
    wrote the file. Raises ``OSError`` when the write fails.
    """
    sealed = (
        declared.sealed_at_ns is not None
        and declared.complete_through == declared.last_emitted
        and declared.attempted <= declared.last_emitted
    )
    closed = any(
        report.sequence_epoch == declared.epoch and report.complete_through == declared.last_emitted
        for report in reports
    )
    if not (sealed and closed and all(report.accepted for report in reports)):
        return False
    temporary = f"{os.fspath(path)}.tmp"
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="ascii") as file:
        file.write(f"{declared.epoch}\n")
    os.replace(temporary, path)
    return True
