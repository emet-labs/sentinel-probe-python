"""test_client — mirrors sdk/go/client/client_test.go."""

from sentinel.model.v1 import event_pb2, filter_pb2

from sentinel_probe_sdk.client.probe_client import Config, ProbeClient
from sentinel_probe_sdk.client.transport import SentinelClient, TransportOptions

TEST_BASE_URL = "http://sentinel.local:7070"


def _new_test_client(config):
    decider = SentinelClient(TransportOptions(base_url=TEST_BASE_URL))
    return ProbeClient(config, decider)


def _make_filter(epoch):
    f = filter_pb2.EventFilter()
    f.epoch = epoch
    return f


def _make_event(id, kind):
    e = event_pb2.ProducerEvent()
    e.id = id
    e.kind = kind
    e.schema_version = "sentinel.model.v1"
    return e


def test_has_no_filter_before_first_refresh():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    assert client.current_filter() is None
    assert client.acknowledged_epoch() is None


def test_set_filter_swaps_and_stamps():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    f = _make_filter(42)
    assert client.set_filter(f) is True
    assert client.current_filter() is f
    assert client.acknowledged_epoch() == 42


def test_set_filter_same_epoch_is_no_op():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    client.set_filter(_make_filter(42))
    assert client.set_filter(_make_filter(42)) is False


def test_refresh_on_epoch():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    client.set_filter(_make_filter(42))
    assert client.refresh_on_epoch(42) is False
    assert client.refresh_on_epoch(43) is True


def test_build_decide_request():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    client.set_filter(_make_filter(7))
    event = _make_event("evt-1", "approval.granted")

    request = client.build_decide_request(event, "req-1", "idem-1", 5000)

    assert request.request_id == "req-1"
    assert request.idempotency_key == "idem-1"
    assert request.source_handle == "gateway.tool-calls"
    assert request.HasField("filter_epoch")
    assert request.filter_epoch == 7
    assert request.producer_event.id == "evt-1"
    assert request.HasField("remaining_transport_budget_nanoseconds")
    assert request.remaining_transport_budget_nanoseconds == 5000


def test_build_decide_request_omits_absent_budget():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    client.set_filter(_make_filter(7))
    request = client.build_decide_request(
        _make_event("evt-1", "approval.granted"), "req-1", "idem-1", None
    )
    assert not request.HasField("remaining_transport_budget_nanoseconds")


def test_build_decide_request_omits_epoch_when_no_filter_held():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    request = client.build_decide_request(
        _make_event("evt-1", "approval.granted"), "req-1", "idem-1", 1000
    )
    assert not request.HasField("filter_epoch")


def test_build_decide_request_carries_epoch_zero():
    client = _new_test_client(
        Config(source_handle="gateway.tool-calls", sentinel_base_url=TEST_BASE_URL)
    )
    client.set_filter(_make_filter(0))
    request = client.build_decide_request(
        _make_event("evt-1", "approval.granted"), "req-1", "idem-1", None
    )
    assert request.HasField("filter_epoch")
    assert request.filter_epoch == 0


def test_initial_filter_seeds_store():
    f = _make_filter(99)
    client = _new_test_client(
        Config(
            source_handle="gateway.tool-calls",
            sentinel_base_url=TEST_BASE_URL,
            initial_filter=f,
        )
    )
    assert client.current_filter() is f
    assert client.acknowledged_epoch() == 99


def test_exposes_decider_and_source_handle():
    decider = SentinelClient(TransportOptions(base_url=TEST_BASE_URL))
    client = ProbeClient(Config(source_handle="gateway.tool-calls"), decider)
    assert client.decider() is decider
    assert client.source_handle() == "gateway.tool-calls"


def test_decide_func_returns_callable():
    decider = SentinelClient(TransportOptions(base_url=TEST_BASE_URL))
    probe = ProbeClient(Config(source_handle="gateway.tool-calls"), decider)
    assert probe.decide_func() is not None


def test_new_sentinel_client_defaults_http_client():
    assert SentinelClient(TransportOptions(base_url=TEST_BASE_URL)) is not None
