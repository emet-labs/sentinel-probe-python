"""Same-machine CAT-1 round trip against sentinel-periphery on 127.0.0.1."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
from pathlib import Path

import httpx
from sentinel.model.v1 import verdict_pb2

from sentinel_probe_sdk.emission.otel_bridge import Options, new_probe_tracer
from sentinel_probe_sdk.otlp.export import producer_completeness_signal
from sentinel_probe_sdk.otlp.receiver import LogReceiver

_ROOT = Path(__file__).resolve().parents[3]
_START = 1_700_000_000_000_000_000
_SCHEMA = "sagashop-contract-v1"
_SATISFY = verdict_pb2.VerdictOutcome.Value("VERDICT_OUTCOME_SATISFY")


def _binary() -> Path:
    override = os.environ.get("SENTINEL_PERIPHERY_BIN")
    if override:
        return Path(override)
    return _ROOT / "target" / "debug" / "sentinel-periphery"


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class _Periphery:
    def __init__(self, probe_url: str):
        self.probe_url = probe_url
        self.port = _free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.proc = None

    def __enter__(self):
        binary = _binary()
        if not binary.is_file():
            raise AssertionError(f"sentinel-periphery is not built at {binary}")
        env = os.environ.copy()
        env["SENTINEL_STORE"] = "memory"
        env["SENTINEL_LISTEN"] = f"127.0.0.1:{self.port}"
        env["SENTINEL_PROBE_LOG_URL"] = self.probe_url
        self.proc = subprocess.Popen(
            [str(binary)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self._wait_until_listening()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        return False

    def _wait_until_listening(self):
        deadline = time.monotonic() + 30
        lines = []
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError("sentinel-periphery exited\n" + "".join(lines))
            line = self.proc.stdout.readline()
            if not line:
                continue
            lines.append(line)
            if "listening on" in line:
                return
        raise AssertionError("sentinel-periphery did not listen\n" + "".join(lines))


def _evaluations_settled(base: str, http: httpx.Client):
    """Return once periphery has finished every evaluation requested before the call.

    An OTLP ack means the evidence is stored; evaluation and the Verdict push run on
    periphery's evaluation worker after the response (#454). Read ``requested`` once
    from ``GET /v1/evaluations/queue`` and poll until ``completed`` reaches it.
    """
    target = None
    deadline = time.monotonic() + 20
    while True:
        response = http.get(base + "/v1/evaluations/queue")
        assert response.status_code == 200, response.text
        counters = response.json()
        if target is None:
            target = counters["requested"]
        if counters["completed"] >= target:
            # A failed pass still completes its requests; this stack never fails one.
            assert counters["failed_passes"] == 0, counters
            return
        if time.monotonic() > deadline:
            raise AssertionError(f"evaluations did not settle: {counters}")
        time.sleep(0.01)


def _cover(base: str, http: httpx.Client):
    signal = producer_completeness_signal(
        sequence_epoch=7,
        reported_at_ns=_START,
        filter_epoch=1,
        last_emitted=1,
        complete_through=1,
    )
    for handle in ("sagashop-payment", "sagashop-order"):
        from sentinel_probe_sdk.otlp.wire import encode_completeness_export

        response = http.post(
            base + "/v1/logs",
            content=encode_completeness_export(signal, handle),
            headers={
                "Content-Type": "application/x-protobuf",
                "x-sentinel-source-handle": handle,
            },
        )
        assert response.status_code == 200, response.text


def _bootstrap(base: str, http: httpx.Client):
    response = http.post(
        base + "/v1/filters/bootstrap-cat1",
        json={
            "observed_at": {
                "sentinel_clock_id": "sentinel",
                "nanoseconds": _START,
            }
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["specification_id"] == "sagashop.p4.ship-requires-prior-charge"
    assert "Satisfy" not in json.dumps(body)


def _emit(base: str, handle: str, name: str, event_id: str, sequence: int, parent, attributes):
    tracer = new_probe_tracer(
        Options(
            tracer_name="probe.test",
            service_name=handle,
            endpoint=base,
            source_handle=handle,
        )
    )
    try:
        tracer.emit(
            name,
            event_id=event_id,
            sequence_epoch=7,
            sequence_number=sequence,
            schema_version=_SCHEMA,
            acknowledged_filter_epoch=1,
            start_time_unix_nano=_START,
            end_time_unix_nano=_START + 5_000_000,
            parent_event_id=parent,
            attributes=attributes,
        )
    finally:
        tracer.provider.shutdown()


def test_charge_then_linked_ship_observes_a_verdict():
    receiver = LogReceiver().start()
    try:
        with _Periphery(receiver.url) as periphery:
            http = httpx.Client()
            _cover(periphery.base, http)
            _bootstrap(periphery.base, http)
            _emit(
                periphery.base,
                "sagashop-payment",
                "sagashop.payment.charge.completed",
                "01f0c0ffee-charge",
                1,
                None,
                {"sagashop.payment.status": "success", "sagashop.order.id": "order-1001"},
            )
            _evaluations_settled(periphery.base, http)
            assert receiver.verdicts() == []
            _emit(
                periphery.base,
                "sagashop-order",
                "sagashop.order.ship.requested",
                "01f0c0ffee-ship",
                1,
                "01f0c0ffee-charge",
                {"sagashop.order.id": "order-1001"},
            )
            _evaluations_settled(periphery.base, http)
            verdicts = receiver.verdicts()
            assert verdicts, "the log receiver must observe a Verdict"
            assert any(
                "sagashop.p4.ship-requires-prior-charge" in verdict.id for verdict in verdicts
            )
    finally:
        receiver.close()


def test_ship_without_charge_is_not_satisfy():
    receiver = LogReceiver().start()
    try:
        with _Periphery(receiver.url) as periphery:
            http = httpx.Client()
            _cover(periphery.base, http)
            _bootstrap(periphery.base, http)
            _emit(
                periphery.base,
                "sagashop-payment",
                "sagashop.payment.charge.completed",
                "01f0c0ffee-declin",
                1,
                None,
                {"sagashop.payment.status": "declined", "sagashop.order.id": "order-2002"},
            )
            _emit(
                periphery.base,
                "sagashop-order",
                "sagashop.order.ship.requested",
                "01f0c0ffee-noship",
                1,
                None,
                {"sagashop.order.id": "order-2002"},
            )
            _evaluations_settled(periphery.base, http)
            verdicts = receiver.verdicts()
            assert verdicts, "a covered ship still returns a Verdict"
            assert all(verdict.outcome != _SATISFY for verdict in verdicts)
    finally:
        receiver.close()
