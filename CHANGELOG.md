# Changelog

## Unreleased

### Added

- `take_sealed_epoch` and `save_sealed_epoch` keep the sealed Sequence Epoch in a file across a
  clean restart, so it needs no `rearm-activation` (EME-532).

### Breaking

- `LogReceiver.wait_for_decision` can raise the new `LogReceiverClosed` (#536). A wait pending
  when `close()` runs, or an ask after it with no stored answer, raised `DecisionTimeout` after
  its budget before; a direct caller that catches only `DecisionTimeout` must catch it too. The
  receiver-backed `ProbeClient.decide_func()` returns it as an error, so the gate applies its
  fail mode.

### Changed

- Decision waits match the other Probe SDKs (#536). Any number of asks may wait on one request
  id: one DecideResponse releases them all, and an expiry releases only its own. A stored answer
  is kept for later asks, and the latest answer for an id wins. `LogReceiver.close()` fails
  every pending wait with the new `LogReceiverClosed` (exported from
  `sentinel_probe_sdk.otlp`), and an ask after close fails at once unless an answer is already
  stored. A remaining Transport Budget under 1 ms counts as elapsed: no wait, no clock read.

## 0.2.0 - 2026-12-03

Pre-MVP milestone 1.

### Breaking

- The Connect transport is removed (#462). Sentinel serves no `SentinelDecisionService.Decide`
  RPC; the enforcement gate waits on the OTLP log receiver for each DecideResponse (ADR-0040).
  - `sentinel_probe_sdk.client.transport` is deleted, and with it `SentinelClient`,
    `TransportOptions` and `ConnectError`; the first two are no longer exported from
    `sentinel_probe_sdk`.
  - `ProbeClient(config, decider, log_receiver=None)` becomes
    `ProbeClient(config, *, log_receiver=None)`. `log_receiver` is keyword-only, so a stale
    positional decider raises `TypeError` instead of being bound as the receiver.
    `ProbeClient.decider()` is removed. Without a receiver the client is detect-only, and
    `decide_func()` returns `DecideNotDialed` so the gate applies its fail mode.
  - The gate no longer renders a `connect-<code>: …` audit reason.
  - `Config.sentinel_base_url` is documented as the OTLP base URL the host passes to its
    exporter; `ProbeClient` never dials it.
