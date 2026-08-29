"""test_gate — mirrors sdk/go/enforcement/gate_test.go."""

import pytest
from helpers import MockDecider, make_decision, make_response
from sentinel.model.v1 import event_pb2, filter_pb2
from sentinel.probe.v1 import decision_pb2

from sentinel_probe_sdk.enforcement.budget import remaining_transport_budget_ns
from sentinel_probe_sdk.enforcement.gate import (
    Deps,
    GateOutcomeKind,
    Options,
    gate,
)

TEST_KIND = "transfer.initiated"
TEST_EPOCH = 5

TEST_OPTIONS = Options(
    source_handle="gateway.tool-calls",
    request_id="req-1",
    idempotency_key="idem-1",
)

_ACTION_PERMIT = decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT")
_ACTION_DENY = decision_pb2.DecisionAction.Value("DECISION_ACTION_DENY")
_ACTION_DEFER = decision_pb2.DecisionAction.Value("DECISION_ACTION_DEFER")
_ACTION_UNSPECIFIED = decision_pb2.DecisionAction.Value("DECISION_ACTION_UNSPECIFIED")

_FAIL_OPEN = filter_pb2.FailMode.Value("FAIL_MODE_OPEN")
_FAIL_CLOSED = filter_pb2.FailMode.Value("FAIL_MODE_CLOSED")
_FAIL_UNSPECIFIED = filter_pb2.FailMode.Value("FAIL_MODE_UNSPECIFIED")
_DELIVERY_ASK = filter_pb2.DeliveryMode.Value("DELIVERY_MODE_ASK_AND_BLOCK")
_DELIVERY_SHIP = filter_pb2.DeliveryMode.Value("DELIVERY_MODE_SHIP_ASYNC")


def _make_event(kind):
    e = event_pb2.ProducerEvent()
    e.id = "evt-1"
    e.kind = kind
    e.schema_version = "sentinel.model.v1"
    return e


def _make_spec(spec_id, kinds, fail_mode, delivery_mode):
    s = filter_pb2.SpecificationFilter(
        specification_id=spec_id,
        specification_version="1.0.0",
    )
    s.event_match.event_kinds.extend(kinds)
    s.event_match.delivery_mode = delivery_mode
    s.fail_mode = fail_mode
    s.evaluation_mode = filter_pb2.EvaluationMode.Value("EVALUATION_MODE_ENFORCE")
    s.readiness = filter_pb2.Readiness.Value("READINESS_ACTIVE")
    s.latency_budget_nanoseconds = 10000
    return s


def _ask_and_block_spec():
    return _make_spec("spec-1", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)


def _closed_ask_and_block_spec():
    return _make_spec("spec-1", [TEST_KIND], _FAIL_CLOSED, _DELIVERY_ASK)


def _ship_async_spec():
    return _make_spec("spec-1", [TEST_KIND], _FAIL_OPEN, _DELIVERY_SHIP)


def _make_filter(epoch, *specs):
    f = filter_pb2.EventFilter()
    if epoch is not None:
        f.epoch = epoch
    f.specifications.extend(specs)
    return f


def _make_deps(mock, now_ns, accepted=None):
    if accepted is None:

        def _default_accepted(spec):
            return _FAIL_OPEN

        accepted = _default_accepted
    return Deps(
        decide=mock.decide,
        now_monotonic_ns=lambda: now_ns,
        accepted_fail_mode_for=accepted,
    )


def _always_closed(spec):
    return _FAIL_CLOSED


def _always_open(spec):
    return _FAIL_OPEN


def test_permit():
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT
    assert outcome.filter_epoch == TEST_EPOCH
    assert outcome.kind.permitted is True


def test_deny():
    mock = MockDecider(response=make_response(_ACTION_DENY))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.DENY
    assert not outcome.kind.permitted


def test_defer_with_budget_remaining():
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.DEFER
    assert not outcome.kind.permitted


def test_defer_budget_exhausted_fails_open():
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    deps = _make_deps(mock, 0, None)
    calls = [0]

    def _now():
        calls[0] += 1
        if calls[0] <= 2:
            return 0  # at entry: budget remains, so the ask happens
        return 10000  # after the response: budget is gone

    deps.now_monotonic_ns = _now
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        deps,
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "defer-budget-exhausted"
    assert mock.call_count() == 1


def test_defer_budget_exhausted_fails_closed_when_contracted():
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    deps = _make_deps(mock, 0, _always_closed)
    calls = [0]

    def _now():
        calls[0] += 1
        if calls[0] <= 2:
            return 0
        return 10000

    deps.now_monotonic_ns = _now
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _closed_ask_and_block_spec()),
        10000,
        deps,
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_CLOSED_DENY


def test_transport_error_fails_open_by_default():
    mock = MockDecider(error=Exception("connection refused"))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "transport-error: connection refused"


def test_transport_error_fails_closed_when_contracted():
    mock = MockDecider(error=Exception("connection refused"))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _closed_ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, _always_closed),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_CLOSED_DENY


def test_fail_closed_requires_an_accepted_contract():
    mock = MockDecider(error=Exception("connection refused"))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _closed_ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )  # declared CLOSED, contract not accepted
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT


def test_nil_accepted_fail_mode_for_panics():
    mock = MockDecider(error=Exception("connection refused"))
    deps = Deps(decide=mock.decide, now_monotonic_ns=lambda: 0)
    with pytest.raises(ValueError, match="Deps.AcceptedFailModeFor is required"):
        gate(
            _make_event(TEST_KIND),
            _make_filter(TEST_EPOCH, _closed_ask_and_block_spec()),
            10000,
            deps,
            TEST_OPTIONS,
        )


def test_without_enforcing_specs_needs_no_contract_source():
    mock = MockDecider()
    deps = Deps(decide=mock.decide, now_monotonic_ns=lambda: 0)
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ship_async_spec()),
        10000,
        deps,
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT

    outcome2 = gate(_make_event(TEST_KIND), None, 10000, Deps(), TEST_OPTIONS)
    assert outcome2.kind == GateOutcomeKind.NO_FILTER


def test_aggregate_fail_closed_wins():
    mock = MockDecider(error=Exception("connection refused"))
    open_spec = _make_spec("open-spec", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)
    closed_spec = _make_spec("closed-spec", [TEST_KIND], _FAIL_CLOSED, _DELIVERY_ASK)

    def accepted(spec):
        if spec.specification_id == "closed-spec":
            return _FAIL_CLOSED
        return _FAIL_OPEN

    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, open_spec, closed_spec),
        10000,
        _make_deps(mock, 0, accepted),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_CLOSED_DENY


def test_unspecified_fail_mode_is_open():
    mock = MockDecider(error=Exception("connection refused"))
    spec = _make_spec("spec-1", [TEST_KIND], _FAIL_UNSPECIFIED, _DELIVERY_ASK)
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, spec),
        10000,
        _make_deps(mock, 0, _always_closed),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT


def test_ship_async_specs_are_permitted_without_asking():
    mock = MockDecider()
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ship_async_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT
    assert mock.call_count() == 0
    assert outcome.filter_epoch == TEST_EPOCH


def test_non_selecting_spec_is_not_enforcing():
    mock = MockDecider()
    other = _make_spec("spec-1", ["approval.granted"], _FAIL_CLOSED, _DELIVERY_ASK)
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, other),
        10000,
        _make_deps(mock, 0, _always_closed),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT
    assert mock.call_count() == 0


def test_budget_exhausted_skips_decide():
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 10000, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "budget-exhausted"
    assert mock.call_count() == 0


def test_budget_already_past_deadline_skips_decide():
    mock = MockDecider()
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 99999, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert mock.call_count() == 0


def test_unspecified_action_is_not_a_blind_permit():
    mock = MockDecider(response=make_response(_ACTION_UNSPECIFIED))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "unspecified-action"


def test_unspecified_action_fails_closed_when_contracted():
    mock = MockDecider(response=make_response(_ACTION_UNSPECIFIED))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _closed_ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, _always_closed),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_CLOSED_DENY


def test_unknown_action_is_not_a_blind_permit():
    mock = MockDecider(
        response=make_response(decision_pb2.DecisionAction.Value("DECISION_ACTION_PERMIT"))
    )
    # Simulate an unknown action by creating a response with an int action
    resp = decision_pb2.DecideResponse(request_id="mock", action=99)
    mock = MockDecider(response=resp)
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT


def test_budget_comes_from_the_injected_clock():
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 5000, None),
        TEST_OPTIONS,
    )
    request = mock.last_request()
    assert request is not None
    assert request.HasField("remaining_transport_budget_nanoseconds")
    assert request.remaining_transport_budget_nanoseconds == 5000


def test_effective_budget_is_minimum_across_eligible_specifications():
    # The behavior issue #113 is named for: with two-or-more eligible Specifications
    # carrying different positive budgets, the effective/wire budget must be the
    # smallest one.
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    spec_a = _make_spec("spec-a", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)
    spec_a.latency_budget_nanoseconds = 50000
    spec_b = _make_spec("spec-b", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)
    spec_b.latency_budget_nanoseconds = 8000
    spec_c = _make_spec("spec-c", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)
    spec_c.latency_budget_nanoseconds = 20000

    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, spec_a, spec_b, spec_c),
        None,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT
    assert mock.last_request().remaining_transport_budget_nanoseconds == 8000


def test_defer_gated_by_minimum_specification_budget_not_the_largest():
    # The clock advances, between entry and the post-response check, past the
    # smaller (5000ns) budget but not past the larger (20000ns) one. If the gate
    # picked the max instead of the min, this would still read "budget remaining"
    # and return DEFER instead of timing out.
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    spec_a = _make_spec("spec-a", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)
    spec_a.latency_budget_nanoseconds = 20000
    spec_b = _make_spec("spec-b", [TEST_KIND], _FAIL_OPEN, _DELIVERY_ASK)
    spec_b.latency_budget_nanoseconds = 5000

    deps = _make_deps(mock, 0, None)
    calls = [0]

    def _now():
        calls[0] += 1
        if calls[0] <= 2:
            return 0
        return 5000

    deps.now_monotonic_ns = _now
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, spec_a, spec_b),
        None,
        deps,
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "defer-budget-exhausted"


def test_without_caller_budget_uses_specification_budget():
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        None,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.PERMIT
    assert mock.last_request().remaining_transport_budget_nanoseconds == 10000


def test_without_caller_deadline_defers_while_specification_budget_remains():
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        None,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.DEFER


def test_without_caller_deadline_defer_times_out_once_specification_budget_is_exhausted():
    # No caller deadline is required for a Specification's own latency budget to
    # eventually time out a DEFER (acceptance criterion for #113). The mocked clock
    # starts at 0 (so the pre-call budget check passes and the ask happens) and has
    # advanced past the spec's 10000ns budget (_make_spec, above) by the time the
    # post-response check runs.
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    deps = _make_deps(mock, 0, None)
    calls = [0]

    def _now():
        calls[0] += 1
        if calls[0] <= 2:
            return 0  # at entry: budget remains, so the ask happens
        return 10000  # after the response: the Specification budget is gone

    deps.now_monotonic_ns = _now
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        None,
        deps,
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert outcome.reason == "defer-budget-exhausted"
    assert mock.call_count() == 1


def test_without_budget_transport_error_fails_open():
    mock = MockDecider(error=Exception("timeout"))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        None,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT


def test_no_filter_held():
    mock = MockDecider()
    outcome = gate(_make_event(TEST_KIND), None, 10000, _make_deps(mock, 0, None), TEST_OPTIONS)
    assert outcome.kind == GateOutcomeKind.NO_FILTER
    assert outcome.filter_epoch is None
    assert mock.call_count() == 0


def test_filter_without_epoch_is_no_filter():
    mock = MockDecider()
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(None, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.NO_FILTER
    assert mock.call_count() == 0


def test_epoch_zero_is_a_filter():
    mock = MockDecider(response=make_response(_ACTION_DENY))
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(0, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.DENY
    assert outcome.filter_epoch == 0
    assert mock.last_request().HasField("filter_epoch")


def test_request_carries_identifiers_and_event():
    mock = MockDecider(response=make_response(_ACTION_PERMIT))
    event = _make_event(TEST_KIND)
    options = Options(
        source_handle="gateway.tool-calls",
        request_id="req-1",
        idempotency_key="idem-key-42",
    )
    gate(
        event,
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        options,
    )
    request = mock.last_request()
    assert request.idempotency_key == "idem-key-42"
    assert request.request_id == "req-1"
    assert request.source_handle == "gateway.tool-calls"
    assert request.producer_event.id == "evt-1"
    assert request.HasField("filter_epoch")
    assert request.filter_epoch == TEST_EPOCH


def test_audits_filter_epoch_in_every_outcome():
    epoch = 42
    cases = [
        ("permit", MockDecider(response=make_response(_ACTION_PERMIT))),
        ("deny", MockDecider(response=make_response(_ACTION_DENY))),
        ("defer", MockDecider(response=make_response(_ACTION_DEFER))),
        ("unspecified", MockDecider(response=make_response(_ACTION_UNSPECIFIED))),
        ("transport error", MockDecider(error=Exception("boom"))),
    ]
    for name, mock in cases:
        outcome = gate(
            _make_event(TEST_KIND),
            _make_filter(epoch, _ask_and_block_spec()),
            10000,
            _make_deps(mock, 0, None),
            TEST_OPTIONS,
        )
        assert outcome.filter_epoch == epoch, f"{name}: FilterEpoch = {outcome.filter_epoch}"
        assert outcome.reason != "", f"{name}: Reason must be populated (D15)"


def test_surfaces_specification_decisions():
    reason = decision_pb2.UnresolvedReason.Value("UNRESOLVED_REASON_EVIDENCE_GAP")
    mock = MockDecider(
        response=make_response(
            _ACTION_DEFER,
            make_decision("spec-1", _ACTION_DEFER, reason),
        )
    )
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.DEFER
    assert len(outcome.specifications) == 1
    d = outcome.specifications[0]
    assert d.specification_id == "spec-1"
    assert d.HasField("unresolved_reason")
    assert d.unresolved_reason == reason


def test_surfaces_specification_decisions_on_fail_mode():
    reason = decision_pb2.UnresolvedReason.Value("UNRESOLVED_REASON_TIMEOUT")
    mock = MockDecider(
        response=make_response(
            _ACTION_UNSPECIFIED,
            make_decision("spec-1", _ACTION_UNSPECIFIED, reason),
        )
    )
    outcome = gate(
        _make_event(TEST_KIND),
        _make_filter(TEST_EPOCH, _ask_and_block_spec()),
        10000,
        _make_deps(mock, 0, None),
        TEST_OPTIONS,
    )
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert len(outcome.specifications) == 1
    assert outcome.specifications[0].HasField("unresolved_reason")


def test_outcome_kind_str():
    cases = {
        GateOutcomeKind.PERMIT: "permit",
        GateOutcomeKind.DENY: "deny",
        GateOutcomeKind.DEFER: "defer",
        GateOutcomeKind.FAIL_OPEN_PERMIT: "fail-open-permit",
        GateOutcomeKind.FAIL_CLOSED_DENY: "fail-closed-deny",
        GateOutcomeKind.NO_FILTER: "no-filter",
        GateOutcomeKind.UNSPECIFIED: "unspecified",
    }
    for kind, want in cases.items():
        assert str(kind) == want, f"str({kind}) = {str(kind)}, want {want}"
    assert not GateOutcomeKind.UNSPECIFIED.permitted


def test_inactive_entries_are_excluded():
    cases = [
        (
            filter_pb2.EvaluationMode.Value("EVALUATION_MODE_SHADOW"),
            filter_pb2.Readiness.Value("READINESS_ACTIVE"),
        ),
        (
            filter_pb2.EvaluationMode.Value("EVALUATION_MODE_DETECT"),
            filter_pb2.Readiness.Value("READINESS_ACTIVE"),
        ),
        (
            filter_pb2.EvaluationMode.Value("EVALUATION_MODE_ENFORCE"),
            filter_pb2.Readiness.Value("READINESS_WARMING"),
        ),
    ]
    for mode, readiness in cases:
        spec = _closed_ask_and_block_spec()
        spec.evaluation_mode, spec.readiness = mode, readiness
        mock = MockDecider()
        outcome = gate(
            _make_event(TEST_KIND),
            _make_filter(TEST_EPOCH, spec),
            None,
            _make_deps(mock, 0, None),
            TEST_OPTIONS,
        )
        assert outcome.kind == GateOutcomeKind.PERMIT
        assert mock.call_count() == 0


def test_missing_eligible_budget_exhausts_without_clock_or_decide():
    spec = _ask_and_block_spec()
    spec.ClearField("latency_budget_nanoseconds")
    mock = MockDecider()
    clock_calls = 0

    def clock():
        nonlocal clock_calls
        clock_calls += 1
        return 0

    deps = _make_deps(mock, 0, None)
    deps.now_monotonic_ns = clock
    outcome = gate(_make_event(TEST_KIND), _make_filter(TEST_EPOCH, spec), None, deps, TEST_OPTIONS)
    assert outcome.kind == GateOutcomeKind.FAIL_OPEN_PERMIT
    assert clock_calls == 0
    assert mock.call_count() == 0


@pytest.mark.parametrize(
    ("deadline", "now", "want"),
    [
        (-(1 << 63) + 4, (1 << 63) - 6, 10),
        (-(1 << 63), 0, 0),
        ((1 << 64) + 5, (1 << 64) - 5, 10),
        (-(1 << 64) + 5, -(1 << 64) - 5, 10),
    ],
)
def test_budget_normalizes_low_word_and_rejects_half_range(deadline, now, want):
    assert remaining_transport_budget_ns(deadline, now) == want


def test_raising_clock_propagates():
    """A monotonic clock that raises surfaces; only a *missing* one degrades.

    Issue #123 asked whether a failing injected clock should degrade to the aggregate fail
    mode with reason "clock-unavailable", or surface. The maintainer ruling on PR #127 is
    that it surfaces: a clock that is wired up but cannot be read is a caller bug, and there
    is no real-world scenario that makes it worth absorbing. Python has always propagated,
    so this pins existing behaviour rather than changing it -- five of six SDKs had no
    coverage here at all, which is how the ports drifted apart. TypeScript's outlier catch
    is removed in the same change.

    The read exercised is the third and last one, after the DEFER response, so the exception
    has to travel back out through the response handler.
    """
    mock = MockDecider(response=make_response(_ACTION_DEFER))
    deps = _make_deps(mock, 0, None)
    clock_calls = 0

    def clock():
        nonlocal clock_calls
        clock_calls += 1
        if clock_calls == 3:
            raise RuntimeError("clock hardware fault")
        return 0

    deps.now_monotonic_ns = clock

    with pytest.raises(RuntimeError, match="clock hardware fault"):
        gate(
            _make_event(TEST_KIND),
            _make_filter(TEST_EPOCH, _ask_and_block_spec()),
            10000,
            deps,
            TEST_OPTIONS,
        )

    assert clock_calls == 3
    assert mock.call_count() == 1
