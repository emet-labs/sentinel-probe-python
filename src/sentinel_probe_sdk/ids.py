"""ids — generate the per-call identifiers a Probe stamps into decision requests.

Go analog of sdk/go/ids/ids.go, which uses node:crypto's randomUUID. Python's stdlib
``uuid`` module provides the same.
"""

from __future__ import annotations

import uuid


def generate_request_id() -> str:
    """Return a fresh request ID (UUID v4)."""
    return str(uuid.uuid4())


def generate_idempotency_key() -> str:
    """Return a fresh idempotency key (UUID v4).

    A distinct function from ``generate_request_id`` even though the implementation is
    identical: the two identify different things. A retry of the same logical decision
    reuses the idempotency key while taking a new request ID, so collapsing them would make
    retries indistinguishable from fresh asks at the receiver.
    """
    return str(uuid.uuid4())
