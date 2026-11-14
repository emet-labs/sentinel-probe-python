"""ProbeClient — owns the Probe's filter state and builds decision requests against it.

Go analog of sdk/go/client/client.go.

Safe for concurrent use: all mutable state lives behind FilterStore's lock.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Optional

from sentinel_probe_sdk.client.filter_store import FilterStore

if TYPE_CHECKING:
    pass


@dataclass
class Config:
    """The Probe's identity and the Sentinel it talks to.

    Analog of the Go SDK's ``Config`` struct.

    Attributes:
        source_handle: The Probe's source_handle, used in ``DecideRequest.source_handle``.
        sentinel_base_url: The Sentinel decision endpoint base URL. The SDK never reads it
            — the decider passed to ``ProbeClient`` is what carries requests, and it already
            holds its own base URL. The field exists for parity with the reference's
            ``ProbeClientConfig.sentinelBaseUrl``, which is equally inert there.
        initial_filter: Optionally seeds the store before the first push, e.g. from a
            local cache.
    """

    source_handle: str
    sentinel_base_url: str = ""
    initial_filter: Optional[object] = None


class ProbeClient:
    """Owns the Probe's filter state and builds decision requests against it.

    Safe for concurrent use: all mutable state lives behind ``FilterStore``.
    """

    def __init__(self, config: Config, decider, log_receiver=None):
        """Build a ProbeClient.

        ``decider`` is kept for callers that still hold a client object. The live
        ``decide_func`` does not call it. Pass ``log_receiver`` to wait for
        DecideResponse on the OTLP log receiver; an EventFilter from that receiver
        is installed with ``set_filter``.
        """
        self._config = config
        self._decider = decider
        self._log_receiver = log_receiver
        self._store = FilterStore(config.initial_filter)
        if log_receiver is not None:
            log_receiver.add_filter_listener(self.set_filter)

    @property
    def filter_store(self) -> FilterStore:
        """The store holding this Probe's EventFilter. Pass it as
        ``ExportOptions.filter_store`` so the span exporter applies the held Filter."""
        return self._store

    def current_filter(self):
        """Return the EventFilter for this source, or ``None`` before the first refresh.

        The reference is stable until the next ``set_filter``.
        """
        return self._store.get()

    def acknowledged_epoch(self) -> Optional[int]:
        """Return the held filter epoch, the value a Probe stamps into
        ``ProducerEvent.acknowledged_filter_epoch``.

        ``None`` means no epoch is held; it does not mean 0.
        """
        return self._store.epoch()

    def set_filter(self, filter) -> bool:
        """Swap in a new EventFilter, reporting whether the store was actually updated.

        Where the new filter comes from is out of SDK scope: in v1 Sentinel pushes filters
        (ADR-0006) and no push RPC exists in decision.proto, so the host calls
        ``set_filter`` when a push arrives.
        """
        return self._store.set(filter)

    def refresh_on_epoch(self, new_epoch: Optional[int]) -> bool:
        """Report whether an announced epoch warrants fetching a new filter."""
        return self._store.should_refresh(new_epoch)

    def build_decide_request(
        self,
        event,
        request_id: str,
        idempotency_key: str,
        remaining_budget_ns: Optional[int],
    ):
        """Build a DecideRequest against the held filter epoch.

        The event must already have been projected by ``apply_filter``; this method does
        not project, exactly as the reference does not. ``remaining_budget_ns`` is ``None``
        when the caller set no latency budget.
        """
        from sentinel.probe.v1 import decision_pb2

        request = decision_pb2.DecideRequest()
        request.request_id = request_id
        request.idempotency_key = idempotency_key
        request.source_handle = self._config.source_handle
        epoch = self._store.epoch()
        if epoch is not None:
            request.filter_epoch = epoch
        request.producer_event.CopyFrom(event)
        if remaining_budget_ns is not None:
            request.remaining_transport_budget_nanoseconds = remaining_budget_ns
        return request

    def decider(self):
        """Expose the decision client so the enforcement gate can call it."""
        return self._decider

    def source_handle(self) -> str:
        """Return the configured source handle, which the enforcement gate stamps into
        every DecideRequest."""
        return self._config.source_handle

    def decide_func(self) -> Callable:
        """Return the gate's decide callable.

        The callable waits on the OTLP log receiver for a DecideResponse whose
        ``request_id`` matches the request. It does not POST Decide. Without a
        receiver the callable returns ``DecideNotDialed`` and makes no HTTP call.
        The request's remaining transport budget is the wait; expiry is an error
        and the gate applies its fail mode.
        """
        receiver = self._log_receiver

        def _decide(request):
            if receiver is None:
                from sentinel_probe_sdk.otlp.errors import DecideNotDialed

                return None, DecideNotDialed(
                    "Decide is not dialed; the live path waits on the OTLP log receiver"
                )
            budget = None
            if request.HasField("remaining_transport_budget_nanoseconds"):
                budget = request.remaining_transport_budget_nanoseconds
            try:
                response = receiver.wait_for_decision(request.request_id, budget)
            except Exception as exc:
                return None, exc
            return response, None

        return _decide
