"""test_sagashop_integration — xfail-marked placeholder for the SagaShop integration test.

Acceptance criterion 5 of issue #29 requires an end-to-end integration test against the
SagaShop reference application. This is blocked by issues #22 (decision endpoint) and #23
(SagaShop Probe), neither of which has landed yet. The test is declared here so it is not
forgotten; it will be un-xfailed and implemented when #22/#23 land.
"""

import pytest

pytestmark = pytest.mark.xfail(
    reason="#22/#23 not landed: decision endpoint and SagaShop Probe are not yet available",
    strict=True,
)


def test_sagashop_end_to_end():
    """End-to-end: emit a ProducerEvent from a SagaShop probe, project it through the
    filter, enforce it through the gate against the real decision endpoint, and verify the
    outcome. Blocked until #22 (decision endpoint) and #23 (SagaShop Probe) land."""
    raise NotImplementedError("blocked on #22/#23")
