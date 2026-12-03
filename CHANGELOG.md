# Changelog

## Unreleased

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
