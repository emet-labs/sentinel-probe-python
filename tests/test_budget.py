"""test_budget — mirrors the TestRemainingTransportBudgetNs test in
sdk/go/enforcement/gate_test.go.
"""

from sentinel_probe_sdk.enforcement.budget import remaining_transport_budget_ns, wait_slice_ns


def test_remaining_transport_budget_ns():
    cases = [
        ("budget remains", 10000, 5000, 5000),
        ("exactly exhausted", 10000, 10000, 0),
        ("deadline passed", 10000, 99999, 0),
        ("full budget", 10000, 0, 10000),
        ("negative clock origin", 0, -5000, 5000),
    ]
    for name, deadline, now, want in cases:
        got = remaining_transport_budget_ns(deadline, now)
        assert got == want, (
            f"{name}: remaining_transport_budget_ns({deadline}, {now}) = {got}, want {want}"
        )


def test_wait_slice_stops_when_the_budget_is_exhausted():
    assert wait_slice_ns(0, 100, 40, 50) == 50
    assert wait_slice_ns(0, 100, 80, 50) == 20
    assert wait_slice_ns(0, 100, 100, 50) == 0
    assert wait_slice_ns(0, 100, 0, 0) == 0
