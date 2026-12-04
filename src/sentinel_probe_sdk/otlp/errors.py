"""Errors for the Probe OTLP wire.

The Decide RPC is not this wire. An unspecified decision action is an error, not a
permit, and a wait that exhausts the transport budget is a timeout.
"""

from __future__ import annotations

from typing import Optional


class DecideNotDialed(Exception):
    """The live Probe path did not call ``SentinelDecisionService.Decide``."""


class UnspecifiedDecisionAction(Exception):
    """A ``DecideResponse`` action, or one of its Specification actions, is unspecified."""

    def __init__(self, message: str, request_id: str = ""):
        super().__init__(message)
        self.request_id = request_id


class DecisionTimeout(Exception):
    """The log receiver did not produce a DecideResponse inside the remaining budget."""


class LogReceiverClosed(Exception):
    """The log receiver was closed before a DecideResponse answered the wait.

    ``close()`` fails every pending wait, and an ask made after it fails at once unless an
    answer was already stored. The gate applies its fail mode; a closed receiver is never
    a permit.
    """


class RejectedLog(Exception):
    """One OTLP log record is not a Verdict, EventFilter, or DecideResponse."""


class UnsupportedEncoding(Exception):
    """The log receiver was offered an encoding other than identity or gzip."""


class ExportError(Exception):
    """Sentinel refused an OTLP/HTTP protobuf export."""

    #: The most response-body characters an error message carries.
    BODY_PREVIEW_CHARS = 512

    def __init__(self, status: int, body: bytes, retry_after_seconds: Optional[float] = None):
        self.status = status
        self.body = body
        #: The server's ``Retry-After`` on a 429 or 503, in seconds; ``None`` otherwise.
        self.retry_after_seconds = retry_after_seconds
        preview = bytes(body or b"").decode("utf-8", errors="replace").strip()
        if len(preview) > self.BODY_PREVIEW_CHARS:
            preview = preview[: self.BODY_PREVIEW_CHARS] + "..."
        detail = f": {preview}" if preview else ""
        super().__init__(f"OTLP export failed: HTTP {status}{detail}")


class DuplicateEventId(Exception):
    """Sentinel refused a second delivery of an Event id it already holds.

    Sentinel named ``evidence_conflict`` or ``identity_conflict``. The refusal is
    deterministic, so it is not retried, and the span's Sequence slot stays FAILED:
    that slot number never reached Sentinel as an Event, so ``complete_through`` must
    not pass it. Missing evidence never looks complete. The Event under that id stays
    what Sentinel accepted first. This is the error ``ExportOptions.on_error`` receives.
    """

    #: The stable reason code of this failure.
    reason = "duplicate-event-id"

    def __init__(self, message: str):
        self.sentinel_message = message
        super().__init__(
            f"Sentinel already holds an Event under this id and refused the redelivery "
            f"({message}); the slot stays FAILED"
        )

    @staticmethod
    def refused_by(message: str) -> bool:
        """Whether a ``partial_success.error_message`` names a duplicate Event id refusal."""
        return "evidence_conflict" in message or "identity_conflict" in message
