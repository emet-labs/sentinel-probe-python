"""Errors for the Probe OTLP wire.

The Decide RPC is not this wire. An unspecified decision action is an error, not a
permit, and a wait that exhausts the transport budget is a timeout.
"""

from __future__ import annotations


class DecideNotDialed(Exception):
    """The live Probe path did not call ``SentinelDecisionService.Decide``."""


class UnspecifiedDecisionAction(Exception):
    """A ``DecideResponse`` action, or one of its Specification actions, is unspecified."""

    def __init__(self, message: str, request_id: str = ""):
        super().__init__(message)
        self.request_id = request_id


class DecisionTimeout(Exception):
    """The log receiver did not produce a DecideResponse inside the remaining budget."""


class RejectedLog(Exception):
    """One OTLP log record is not a Verdict, EventFilter, or DecideResponse."""


class UnsupportedEncoding(Exception):
    """The log receiver was offered an encoding other than identity or gzip."""


class ExportError(Exception):
    """Sentinel refused an OTLP/HTTP protobuf export."""

    #: The most response-body characters an error message carries.
    BODY_PREVIEW_CHARS = 512

    def __init__(self, status: int, body: bytes):
        self.status = status
        self.body = body
        preview = bytes(body or b"").decode("utf-8", errors="replace").strip()
        if len(preview) > self.BODY_PREVIEW_CHARS:
            preview = preview[: self.BODY_PREVIEW_CHARS] + "..."
        detail = f": {preview}" if preview else ""
        super().__init__(f"OTLP export failed: HTTP {status}{detail}")
