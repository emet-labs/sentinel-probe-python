"""Shared test helpers — mock decider and proto message builders.

Not collected by pytest (filename does not start with ``test_``), but importable from test
files since pytest adds the tests directory to ``sys.path``.
"""

from __future__ import annotations

import threading
from typing import List, Optional

from sentinel.probe.v1 import decision_pb2


class MockDecider:
    """In-process Decide stub, mirroring the Go SDK's ``mockDecider``.

    Supports a canned response, a scripted sequence whose last element repeats, or a
    forced error, while recording every request and the call count.

    Deliberately not an HTTP server: the gate calls the dependency function directly. The
    live dependency waits on the OTLP log receiver (``test_otlp_receiver``).
    """

    def __init__(
        self,
        response: Optional[decision_pb2.DecideResponse] = None,
        sequence: Optional[List[decision_pb2.DecideResponse]] = None,
        error: Optional[Exception] = None,
    ):
        self._response = response
        self._sequence = sequence or []
        self._error = error
        self._lock = threading.Lock()
        self._requests: List[decision_pb2.DecideRequest] = []
        self._next_index = 0

    def decide(self, request):
        with self._lock:
            self._requests.append(request)
            if self._error is not None:
                return None, self._error
            if len(self._sequence) > 0:
                resp = self._sequence[self._next_index]
                if self._next_index < len(self._sequence) - 1:
                    self._next_index += 1
                return resp, None
            if self._response is not None:
                return self._response, None
            return (
                decision_pb2.DecideResponse(
                    request_id=request.request_id,
                    action=decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT"),
                ),
                None,
            )

    def call_count(self) -> int:
        with self._lock:
            return len(self._requests)

    def last_request(self) -> Optional[decision_pb2.DecideRequest]:
        with self._lock:
            if len(self._requests) == 0:
                return None
            return self._requests[-1]


def make_response(action, *decisions):
    """Build a canned DecideResponse, optionally with per-spec decisions."""
    resp = decision_pb2.DecideResponse(request_id="mock", action=action)
    resp.specifications.extend(decisions)
    return resp


def make_decision(specification_id, action, unresolved_reason=None):
    """Build a SpecificationDecision."""
    d = decision_pb2.SpecificationDecision(
        specification_id=specification_id,
        specification_version="1.0.0",
        action=action,
    )
    if unresolved_reason is not None:
        d.unresolved_reason = unresolved_reason
    return d
