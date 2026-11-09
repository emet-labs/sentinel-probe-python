"""Gate — enforce one ASK_AND_BLOCK event and return the action the Probe must take.

Go analog of sdk/go/enforcement/gate.go.

Control flow mirrors the Go reference step for step:

1. no filter, or a filter with no epoch, returns ``OutcomeNoFilter`` without asking;
2. the enforcing set is the specs that select the event AND declare ASK_AND_BLOCK
   delivery; an empty set means the event is ship-async and the gate is a no-op permit;
3. the aggregate fail mode is CLOSED iff some enforcing spec declares CLOSED and the
   deployment has accepted CLOSED for it — fail-closed wins over any number of open specs;
4. if a deadline was set and the budget is already exhausted, apply the fail mode WITHOUT
   asking;
5. build the DecideRequest from the event the caller passed, which the caller has already
   projected through ``apply_filter`` — ``gate`` never projects;
6. ask; any error applies the aggregate fail mode;
7. PERMIT permits, DENY denies, DEFER defers while budget remains or no deadline was set
   and otherwise applies the fail mode, and UNSPECIFIED applies the fail mode — never a
   blind permit.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Optional

from sentinel.model.v1 import filter_pb2 as _filter_pb2
from sentinel.probe.v1 import decision_pb2 as _decision_pb2

from sentinel_probe_sdk._internal.specmatch import selects
from sentinel_probe_sdk.enforcement.budget import monotonic_delta_ns, remaining_budget_ns

# Fail mode constants (proto enum values, compared by int).
_FAIL_MODE_UNSPECIFIED = _filter_pb2.FailMode.Value("FAIL_MODE_UNSPECIFIED")
_FAIL_MODE_OPEN = _filter_pb2.FailMode.Value("FAIL_MODE_OPEN")
_FAIL_MODE_CLOSED = _filter_pb2.FailMode.Value("FAIL_MODE_CLOSED")
_DELIVERY_MODE_ASK_AND_BLOCK = _filter_pb2.DeliveryMode.Value("DELIVERY_MODE_ASK_AND_BLOCK")
_EVALUATION_MODE_ENFORCE = _filter_pb2.EvaluationMode.Value("EVALUATION_MODE_ENFORCE")
_READINESS_ACTIVE = _filter_pb2.Readiness.Value("READINESS_ACTIVE")
_ACTION_UNSPECIFIED = _decision_pb2.DecisionAction.Value("DECISION_ACTION_UNSPECIFIED")
_ACTION_PERMIT = _decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
_ACTION_DENY = _decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")
_ACTION_DEFER = _decision_pb2.DecisionAction.Value("DECISION_ACTION_DEFER")


class GateOutcomeKind(Enum):
    """Enumerate the actions a Probe can be told to take.

    Analog of the Go SDK's ``OutcomeKind``.
    """

    UNSPECIFIED = 0
    """The zero value, never returned. A GateOutcome accidentally constructed by a caller
    does not read as a permit."""

    PERMIT = 1
    """Proceed. Either the decision endpoint permitted, or no enforcing Specification
    selected the event."""

    DENY = 2
    """Block: the decision endpoint denied."""

    DEFER = 3
    """The decision is unresolved and budget remains, so the host may wait or retry."""

    FAIL_OPEN_PERMIT = 4
    """The ask could not be resolved and the aggregate fail mode is OPEN, so the Probe
    proceeds."""

    FAIL_CLOSED_DENY = 5
    """The ask could not be resolved and some enforcing spec is contracted fail-closed, so
    the Probe blocks."""

    NO_FILTER = 6
    """No filter or no filter epoch is held, so there is nothing to enforce and no ask is
    made. A discriminant of its own rather than a fail-open, so an auditor can tell "we had
    no policy" from "we had policy and could not reach Sentinel"."""

    def __str__(self) -> str:
        return {
            GateOutcomeKind.PERMIT: "permit",
            GateOutcomeKind.DENY: "deny",
            GateOutcomeKind.DEFER: "defer",
            GateOutcomeKind.FAIL_OPEN_PERMIT: "fail-open-permit",
            GateOutcomeKind.FAIL_CLOSED_DENY: "fail-closed-deny",
            GateOutcomeKind.NO_FILTER: "no-filter",
            GateOutcomeKind.UNSPECIFIED: "unspecified",
        }.get(self, f"GateOutcomeKind({self.value})")

    @property
    def permitted(self) -> bool:
        """Report whether the Probe may proceed.

        Both ``PERMIT`` and ``FAIL_OPEN_PERMIT`` allow the action; ``DENY``,
        ``FAIL_CLOSED_DENY``, and ``DEFER`` do not. ``NO_FILTER`` permits, matching the
        reference's conservative default of not blocking on absent policy.
        """
        return self in (
            GateOutcomeKind.PERMIT,
            GateOutcomeKind.FAIL_OPEN_PERMIT,
            GateOutcomeKind.NO_FILTER,
        )


@dataclass
class GateOutcome:
    """What the Probe must do, plus the evidence for why.

    ``reason`` is populated on every outcome (divergence D15). ``specifications`` carries
    the per-Specification decisions from the response (divergence D11), empty when no ask
    was made.
    """

    kind: GateOutcomeKind = GateOutcomeKind.UNSPECIFIED
    reason: str = ""
    filter_epoch: Optional[int] = None
    specifications: list = field(default_factory=list)


@dataclass
class Deps:
    """The effects the gate needs, all injected so the gate itself stays pure and
    testable without a network or a clock.

    Attributes:
        decide: Performs the ask. In production this wraps ``SentinelClient.decide``; in
            tests it is a stub. Signature: ``(request) -> (response, error)``.
        now_monotonic_ns: Reads the host's monotonic clock. Required whenever
            ``deadline_ns`` is set.
        accepted_fail_mode_for: Reports the fail mode the deployment has actually
            contracted for a spec. A spec declaring CLOSED without an accepted contract
            downgrades to OPEN: an operator must have agreed to be blocked. REQUIRED
            whenever an enforcing Specification selects the event. ``gate`` raises
            ``ValueError`` when it is ``None``, exactly as a missing ``decide`` would.
    """

    decide: Optional[Callable] = None
    now_monotonic_ns: Optional[Callable[[], int]] = None
    accepted_fail_mode_for: Optional[Callable] = None


@dataclass
class Options:
    """Per-call identifiers stamped into the DecideRequest."""

    source_handle: str = ""
    request_id: str = ""
    idempotency_key: str = ""


def gate(
    event,
    filter,
    deadline_ns: Optional[int],
    deps: Deps,
    options: Options,
) -> GateOutcome:
    """Enforce one ASK_AND_BLOCK event and return the action the Probe must take.

    ``filter`` is the caller's snapshot from ``FilterStore.get()``. ``gate`` holds no
    mutable state and is safe to call from many threads.
    """
    # 1. No-filter guard. Presence is `not HasField("epoch")`: epoch 0 is a legitimate
    #    epoch, so `filter.epoch == 0` would misclassify it as "no policy held".
    if filter is None or not filter.HasField("epoch"):
        return GateOutcome(kind=GateOutcomeKind.NO_FILTER, reason="no-filter")
    filter_epoch = filter.epoch

    # 2. Enforcing set: selects the event AND asks-and-blocks.
    enforcing = []
    for spec in filter.specifications:
        if selects(spec, event) and _is_enforceable(spec):
            enforcing.append(spec)
    if len(enforcing) == 0:
        return GateOutcome(
            kind=GateOutcomeKind.PERMIT,
            reason="no-ask-and-block-spec",
            filter_epoch=filter_epoch,
        )

    # 3. Aggregate fail mode: fail-closed wins.
    aggregate_fail_mode = _compute_aggregate_fail_mode(enforcing, deps)

    budgets = [
        spec.latency_budget_nanoseconds if spec.HasField("latency_budget_nanoseconds") else 0
        for spec in enforcing
    ]
    if any(budget == 0 for budget in budgets):
        return _apply_fail_mode(aggregate_fail_mode, "budget-exhausted", filter_epoch, [])
    if deps.now_monotonic_ns is None:
        return _apply_fail_mode(aggregate_fail_mode, "clock-unavailable", filter_epoch, [])
    anchor = deps.now_monotonic_ns()
    effective = min(budgets)
    if deadline_ns is not None:
        caller = monotonic_delta_ns(anchor, deadline_ns)
        effective = min(effective, caller if caller is not None else 0)

    # 4. Budget. Exhausted before the call means apply the fail mode without asking, so a
    #    Probe that is already out of time does not spend more of it.
    remaining_budget = remaining_budget_ns(anchor, effective, deps.now_monotonic_ns())
    if remaining_budget == 0:
        return _apply_fail_mode(aggregate_fail_mode, "budget-exhausted", filter_epoch, [])

    # 5. Build the request from the already-projected event.
    from sentinel.probe.v1 import decision_pb2

    request = decision_pb2.DecideRequest()
    request.request_id = options.request_id
    request.idempotency_key = options.idempotency_key
    request.source_handle = options.source_handle
    request.filter_epoch = filter_epoch
    request.producer_event.CopyFrom(event)
    if remaining_budget is not None:
        request.remaining_transport_budget_nanoseconds = remaining_budget

    # 6. Ask. Any error routes into the fail mode without asking — never a permit, never a
    #    panic.
    response, err = deps.decide(request)
    if err is not None:
        return _apply_fail_mode(aggregate_fail_mode, _describe_error(err), filter_epoch, [])

    # 7. Honour the answer.
    return _handle_response(response, aggregate_fail_mode, filter_epoch, anchor, effective, deps)


def _handle_response(
    response,
    aggregate_fail_mode: int,
    filter_epoch: Optional[int],
    anchor_ns: int,
    effective_budget: int,
    deps: Deps,
) -> GateOutcome:
    decisions = list(response.specifications)
    action = response.action

    if action == _ACTION_PERMIT:
        return GateOutcome(
            kind=GateOutcomeKind.PERMIT,
            reason="permit",
            filter_epoch=filter_epoch,
            specifications=decisions,
        )
    if action == _ACTION_DENY:
        return GateOutcome(
            kind=GateOutcomeKind.DENY,
            reason="deny",
            filter_epoch=filter_epoch,
            specifications=decisions,
        )
    if action == _ACTION_DEFER:
        if remaining_budget_ns(anchor_ns, effective_budget, deps.now_monotonic_ns()) > 0:
            return GateOutcome(
                kind=GateOutcomeKind.DEFER,
                reason="defer",
                filter_epoch=filter_epoch,
                specifications=decisions,
            )
        return _apply_fail_mode(
            aggregate_fail_mode, "defer-budget-exhausted", filter_epoch, decisions
        )

    # UNSPECIFIED or any future action this Probe does not understand is unresolved,
    # not permitted.
    return _apply_fail_mode(aggregate_fail_mode, "unspecified-action", filter_epoch, decisions)


def _apply_fail_mode(
    fail_mode: int,
    reason: str,
    filter_epoch: Optional[int],
    decisions: list,
) -> GateOutcome:
    kind = GateOutcomeKind.FAIL_OPEN_PERMIT
    if fail_mode == _FAIL_MODE_CLOSED:
        kind = GateOutcomeKind.FAIL_CLOSED_DENY
    return GateOutcome(
        kind=kind,
        reason=reason,
        filter_epoch=filter_epoch,
        specifications=decisions,
    )


def _compute_aggregate_fail_mode(enforcing: list, deps: Deps) -> int:
    """Return CLOSED iff some enforcing spec both DECLARES CLOSED and has CLOSED accepted
    by the deployment. Declaration alone downgrades to OPEN. UNSPECIFIED is OPEN.

    Raises ``ValueError`` on a ``None`` ``deps.accepted_fail_mode_for``: a missing contract
    source is a wiring bug, and defaulting it to OPEN would silently disable fail-closed for
    every Specification — the exact failure this package exists to prevent.
    """
    if deps.accepted_fail_mode_for is None:
        raise ValueError(
            "enforcement: Deps.AcceptedFailModeFor is required when an enforcing "
            "Specification selects the event; a nil contract source cannot be defaulted to "
            "fail-open without silently disabling fail-closed enforcement"
        )
    for spec in enforcing:
        if spec.fail_mode != _FAIL_MODE_CLOSED:
            continue
        if deps.accepted_fail_mode_for(spec) == _FAIL_MODE_CLOSED:
            return _FAIL_MODE_CLOSED
    return _FAIL_MODE_OPEN


def _is_enforceable(spec) -> bool:
    match = spec.event_match
    if match is None:
        return False
    return (
        match.delivery_mode == _DELIVERY_MODE_ASK_AND_BLOCK
        and spec.evaluation_mode == _EVALUATION_MODE_ENFORCE
        and spec.readiness == _READINESS_ACTIVE
    )


def _describe_error(err) -> str:
    """Render a transport failure for the audit record.

    An unspecified decision action is an error and takes the fail mode, as does a
    budget timeout. A Connect error is distinguished from a generic transport error.
    Every error class still routes into the fail mode.
    """
    from sentinel_probe_sdk.client.transport import ConnectError
    from sentinel_probe_sdk.otlp.errors import UnspecifiedDecisionAction

    if isinstance(err, UnspecifiedDecisionAction):
        return "unspecified-action"
    if isinstance(err, ConnectError):
        return f"connect-{err.code}: {err.message}"
    # Python has no built-in context.DeadlineExceeded / context.Canceled; classify by
    # exception type name for parity with the Go reference.
    name = type(err).__name__
    if "Timeout" in name or "timeout" in str(err).lower():
        return f"context-deadline-exceeded: {err}"
    if "Cancelled" in name or "canceled" in str(err).lower():
        return f"context-canceled: {err}"
    return f"transport-error: {err}"
