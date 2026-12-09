# Python Probe SDK for Sentinel

[![CI](https://github.com/emet-labs/sentinel-probe-python/actions/workflows/ci.yml/badge.svg)](https://github.com/emet-labs/sentinel-probe-python/actions/workflows/ci.yml)
[![License: MPL-2.0](https://img.shields.io/badge/License-MPL--2.0-informational.svg)](LICENSE)

The Python Probe SDK for [Sentinel](https://github.com/emet-labs) — instrument a Python
service as a Sentinel **Probe**: the in-process component that reports what your application
really did, as Events, and receives Sentinel's Verdicts and Event Filters in return.

Sentinel verifies cross-system action sequences against Specifications you declare, using
recorded evidence rather than logs and dashboards. A Probe is how your code joins that
contract. Missing evidence is never a pass: until Sentinel can show it has seen everything
a source emitted, a Verdict that depends on that source stays Inconclusive.

## Requirements

- Python 3.9 or later.
- A [Sentinel](https://github.com/emet-labs) deployment on the same host as the Probe.
  The receiver uses the IPv4 loopback address `127.0.0.1`. Start it before Sentinel,
  following the order below.

## Installation

The package is not yet on PyPI. Until it is, install it from this repository:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install --editable .
# Run your application from this clone with the generated modules on the import path:
PYTHONPATH=gen .venv/bin/python your_app.py
```

The generated protobuf types are committed, so a bare clone builds with no code
generator.

## Quickstart

The Probe wire is OTLP/HTTP protobuf, in both directions:

- each ended OTel span is exported as one Event to Sentinel's `POST /v1/traces`, with the
  `x-sentinel-source-handle` header naming your source;
- completeness signals go to `POST /v1/logs` on the same base URL, with the same
  `x-sentinel-source-handle` header;
- Sentinel posts Verdicts and published Event Filters as OTLP logs to the Probe's loopback
  log receiver.

Start the Probe and its log receiver first. Then start Sentinel with
`SENTINEL_PROBE_LOG_URL` set to the receiver's full `http://127.0.0.1:<port>/v1/logs`
URL, and publish the Specification only after the receiver is listening. Sentinel reads
this URL once at startup and does not retry a failed Filter push. If the receiver's port
changes when the Probe restarts, restart Sentinel with the new URL and publish again.
One Sentinel process has one Probe log URL, so only one Probe process receives these
Verdicts and Event Filters today.

Both ingest routes require a source handle admitted by your Sentinel deployment; replace
`checkout-service` below with that handle. A missing header returns HTTP 401; an unknown
handle returns HTTP 403, and neither stores evidence. A completeness record's
`sentinel.source_handle` must match the header; the SDK exporter sets both.

When your operator configures API authentication (`SENTINEL_API_TOKENS_FILE`), every
route also needs a client token: pass `bearer_token=` to `Options` (or to `OtlpClient`), and
the SDK sends it as `Authorization: Bearer` on traces and completeness. A loopback Sentinel
without a token file needs none. A blank or non-`b64token` value raises `ValueError` when the
client is built.

Sentinel accepts `Content-Type: application/x-protobuf`, with identity or gzip encoding.
OTLP/JSON, OTLP/gRPC and other encodings are unsupported (HTTP 415 on the HTTP route).
An invalid span can refuse the whole request during decoding, including an unknown
`sentinel.*` attribute. Admission conflicts may instead return HTTP 200 with nonzero
`partial_success.rejected_spans`; this is still a failed export for completeness.
The OTel span name becomes the Event kind.

```python
import time
import uuid

from sentinel_probe_sdk import (
    Config,
    ExportOptions,
    LogReceiver,
    Options,
    ProbeClient,
    new_probe_tracer,
)
from sentinel_probe_sdk.emission.sequence import SequenceAllocator
from sentinel_probe_sdk.otlp.heartbeat import CompletenessHeartbeat

SENTINEL_URL = "http://127.0.0.1:8080"
SOURCE_HANDLE = "checkout-service"

# The loopback log receiver: point Sentinel's SENTINEL_PROBE_LOG_URL at receiver.url.
# In a container, bind LogReceiver(host="0.0.0.0", port=4319) instead.
receiver = LogReceiver().start()

# Holds the versioned Event Filter: each Event Filter the receiver accepts replaces it,
# and the gate waits on the receiver for decisions.
probe = ProbeClient(Config(source_handle=SOURCE_HANDLE), log_receiver=receiver)

# One sequence allocator per source (see "Sequence numbers and completeness").
sequence = SequenceAllocator()

# Exports each ended OTel span as one Event to POST /v1/traces, numbered by the allocator.
tracer = new_probe_tracer(
    Options(
        tracer_name=SOURCE_HANDLE,
        service_name=SOURCE_HANDLE,
        endpoint=SENTINEL_URL,
        source_handle=SOURCE_HANDLE,
        sequence=sequence,
        # Drop spans the held Event Filter does not select; report export failures.
        export=ExportOptions(
            filter_store=probe.filter_store,
            on_error=lambda error: print(error),
        ),
    )
)

# Declares this source's completeness on POST /v1/logs, from a daemon thread.
heartbeat = CompletenessHeartbeat(
    sequence,
    send=tracer.otlp.export_completeness,
    filter_epoch=probe.acknowledged_epoch,
    on_error=lambda error: print(error),
)
heartbeat.start()

# emit() starts and ends one OTel span, stamps the Event contract, and exports it.
span = tracer.emit(
    "checkout.charge.completed",
    event_id=str(uuid.uuid4()),
    schema_version="1.0.0",
    acknowledged_filter_epoch=probe.acknowledged_epoch() or 0,
    start_time_unix_nano=time.time_ns(),
    attributes={"order.id": "order-1001"},
)

# On a clean exit: flush the exports, send the final completeness report, then shut the
# tracer down. Exports are asynchronous, and the tracer owns the HTTP client the
# heartbeat sends with, so it shuts down last.
tracer.provider.force_flush()
heartbeat.shutdown()
tracer.provider.shutdown()
receiver.close()
```

`emit()` stamps `sentinel.event.id`, `sentinel.schema.version`,
`sentinel.acknowledged_filter_epoch` (0 until the first Event Filter arrives),
`sentinel.claimed_sensitivity` (`SENSITIVITY_INTERNAL` unless you pass another
`Sensitivity` name) and the two sequence attributes; `parent_event_id` and `links` carry
causal predecessors by Event id. It reads no clock: `start_time_unix_nano` is the
Occurrence Time. An OTel span that breaks the Event contract is refused with
`SpanRejected` before anything is sent, and an export Sentinel refuses is an
`ExportError` (with the status and the response body); a 2xx response with rejected spans
or an undecodable body is a failure too. None of these reaches your code: the span
processor never raises. The error goes to `ExportOptions.on_error` and a rate-limited log
line, and the span's Sequence slot is marked failed, holding completeness back. A span id
never stands in for a missing Event id.

Each Event Filter the receiver accepts is passed to `probe.set_filter`, which is a no-op
when the epoch is unchanged or older. Pass `ExportOptions(filter_store=probe.filter_store)`
and the span processor drops a span no Specification selects and marks its slot filtered
under the Filter's epoch (no Filter held: every span is exported; attributes are not
trimmed). `apply_filter` projects a `ProducerEvent` against the held Filter.

Start Probe spans as roots, or stamp the parent's Event id in
`sentinel.parent.event.id`: an ambient OTel parent without that Event id is refused.
Across a process boundary, carry the caller's current Event id in the
`x-sentinel-parent-event-id` header next to `traceparent` (HTTP and message headers alike):
`inject_parent_event_id(headers, event_id)` on the caller, `extract_parent_event_id(headers)`
on the callee (it falls back to the `sentinel` member of `tracestate`). A caller that is not
a Probe (a browser, curl, a harness) sends neither header. Set
`ExportOptions(allow_unattributed_remote_parent=True)` and a span whose REMOTE parent carries
no Event id is exported as a causal root, with no parent span id on the copy Sentinel
receives, so a Binding that needs that edge stays Inconclusive. Without the option such a
span is refused and holds `complete_through`. A local parent without the Event id is refused
either way.

### Export policy

The span processor exports asynchronously by default: `on_end` only enqueues, and one daemon
worker posts. The queue is bounded (`queue_size`, 4096); when it is full the span that just
ended is dropped and its slot stays failed, so the epoch never closes over the missing
Event. Transport errors (connect, timeout, reset) are retried with backoff, `max_attempts`
posts in all; a refused span, an HTTP error status or a rejection is not retried. A span
whose attempts ran out on a transport error stays failed and is retained
(`max_retained_failed`); every `failed_retry_interval_seconds` the worker re-posts it, and
`complete_through` catches up when Sentinel accepts it. `force_flush()` and `shutdown()`
drain the queue. `ExportOptions(synchronous=True)` posts inside `on_end` instead (it still
never raises).

### Enforcement gate

The gate is in the SDK, but Sentinel does not answer decision requests yet (see Status).

```python
from sentinel_probe_sdk import (
    Deps,
    GateOptions,
    event_from_ended_span,
    gate,
    generate_idempotency_key,
    generate_request_id,
)

# `span` is the ended OTel span emit() returned. Ask before the action becomes irreversible.
outcome = gate(
    event_from_ended_span(span),
    probe.current_filter(),
    None,  # deadline_ns: an absolute monotonic deadline, if you set one
    Deps(
        decide=probe.decide_func(),
        now_monotonic_ns=time.monotonic_ns,
        accepted_fail_mode_for=accepted_fail_mode,  # the fail mode your deployment contracted
    ),
    GateOptions(
        source_handle=probe.source_handle(),
        request_id=generate_request_id(),
        idempotency_key=generate_idempotency_key(),
    ),
)
if outcome.kind.permitted:  # permit, fail-open-permit or no-filter
    commit_the_action()
else:  # deny, defer or fail-closed-deny
    rollback()
```

## What the Probe does

| Module | Duty |
|---|---|
| `sentinel_probe_sdk.otlp` | The Probe wire. `OtlpClient` and `OtlpSpanProcessor` post ended OTel spans to `POST /v1/traces` and completeness signals to `POST /v1/logs`; `LogReceiver` is the loopback log receiver for Verdicts, Event Filters and DecideResponses; `heartbeat.CompletenessHeartbeat` reports completeness |
| `sentinel_probe_sdk.emission` | OTel spans become Events (`new_probe_tracer`, `ProbeTracer.emit`, `span_to_event`, `event_from_ended_span`). `sequence.SequenceAllocator` numbers the Events |
| `sentinel_probe_sdk.client` | Holds the versioned Event Filter for your source and waits on the log receiver for decisions (`ProbeClient`, `FilterStore`) |
| `sentinel_probe_sdk.filter` | Relevance projection — drops attributes no Specification needs. Never samples (`apply_filter`) |
| `sentinel_probe_sdk.enforcement` | The blocking decision — permit / deny / defer, with per-Specification fail modes and a monotonic latency budget (`gate`). Not answered yet: see Status |
| `sentinel_probe_sdk.config` | Source Tier resolution from deployment config, never hard-coded (`load_source_tier_config`, `tier_for_handle`) |

## Sequence numbers and completeness

To show it has seen everything a source emitted, Sentinel needs two things from the
source:

- **Sequence numbers.** Every exported Event carries `sentinel.sequence.epoch`, its
  Sequence Epoch, and `sentinel.sequence.number`: 1, 2, 3, … within that epoch.
- **Completeness signals.** A `ProducerCompletenessSignal` on `POST /v1/logs` declares, for
  the current epoch, `last_emitted` (the highest number allocated) and `complete_through`
  (the highest number up to which every Event was exported successfully), with the Filter
  epoch the Probe acknowledges. The source's Watermark advances from these signals.

The SDK provides both:

- `sentinel_probe_sdk.emission.sequence.SequenceAllocator`: create one per source and set
  it as `Options.sequence`. The OTLP span processor then allocates a slot when each OTel
  span starts and stamps both sequence attributes, and `emit()` lets you omit
  `sequence_epoch` and `sequence_number`. An OTel span that already carries both keeps
  them, so you can reserve a slot with `allocate()` ahead of its Event and pass it
  yourself.
- After each export the processor marks the slot. An export succeeded only when Sentinel
  answered HTTP 2xx with no rejected spans (`partial_success.rejected_spans` absent or 0;
  `OtlpClient.export_span_checked` returns that count); anything else marks the slot
  failed. If you allocate a slot and then drop its Event for the Event Filter, mark it
  with `mark_filtered(slot, filter_epoch)`.
- `sentinel_probe_sdk.otlp.heartbeat.CompletenessHeartbeat`: after `start()` a daemon
  thread reports the allocator's declaration every 15 seconds by default; `report()`
  sends one on demand. It acknowledges the held Filter epoch (0 before the first Event
  Filter), sends one signal at a time, and restates the previous signal when nothing has
  changed. `now_unix_ns`, `wait` and `send` replace its clock, its timer and its
  transport.

**`complete_through` never runs ahead of the evidence.** It advances only across a
contiguous run of successful exports. A failed export, an OTel span that never ends, and
today an Event dropped for the Event Filter each hold it below that slot: the epoch stays
open and the Verdicts that depend on this source stay Inconclusive instead of passing.
The allocator does not retry. Re-export the identical Event and call
`mark_exported(slot)`.

**The epoch rolls after a declared close.** A signal whose `complete_through` equals
`last_emitted` is a declared close, and Sentinel accepts nothing more in that epoch. The
allocator seals it, and the next allocation opens a new epoch: the greater of the previous
epoch plus one and the clock's Unix milliseconds. Expect a new Sequence Epoch after every
quiet period. If Sentinel has not yet accepted the previous epoch's final declaration
under the Filter epoch the Probe now acknowledges, the heartbeat restates it before the
first signal of the new epoch.

**A restarted process needs a strictly greater epoch.** By default the first epoch is the
clock's Unix milliseconds. If your clock can step backwards across a restart, persist the
last epoch and pass it to the next run's `SequenceAllocator` as the previous epoch: the
allocator then starts at the greater of the clock and that epoch plus one, and refuses an
explicit epoch that is not greater. Without it, a clock that stepped backwards yields an
epoch that Sentinel refuses with HTTP 409.

**Idle sources.** `declare_idle()` reports the source as intentionally idle. The next
allocation, or `declare_active()`, makes it active again.

**`stop()` and `shutdown()`.** `stop()` cancels the schedule and sends nothing more: use it
when the process must go silent. `shutdown()` waits for a running report and sends one
final report, which is a declared close only if every slot was exported. On a clean exit,
let the exports settle first, then call `shutdown()`.

## Status

- **Detect-only.** Sentinel ingests Events, evaluates Specifications and reports Verdicts.
  It blocks nothing.
- **Decide is not served.** Sentinel answers no decision requests today. When an enforcing
  Specification selects an Event, the gate waits on the log receiver for a DecideResponse
  for the effective blocking budget: the smallest Enforcement Latency Budget among the
  selecting Specifications, capped by your deadline, sent as the request's Transport Budget
  (a remaining budget under 1 ms counts as elapsed and arms no wait). No answer arrives, so
  the wait ends in `DecisionTimeout` and the gate resolves by its fail mode:
  `FAIL_CLOSED_DENY` when one of those Specifications is fail-closed and your deployment
  accepted that, `FAIL_OPEN_PERMIT` otherwise.
- **One wire.** OTLP/HTTP protobuf, as described above, is the only Probe wire.
- **Unversioned.** There is no release yet, and no compatibility guarantee before one: the
  API and the wire may still change. A `0.1.0` package manifest is not a release.

A Specification with no blocking budget or a zero budget resolves by fail mode at once.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). This repository is a published mirror; pull
requests are reviewed and re-landed upstream.

## License

[MPL-2.0](LICENSE)

## Development environment (this mirror): Devbox + just

This repository pins its own toolchain — `devbox.json` + `devbox.lock` — and every task
runs inside it, the same convention as the Sentinel source repository:

    devbox install        # once; resolves devbox.lock
    devbox shell          # then `just --list` for the recipes

`build`, `test`, `lint` and `fmt-check` reuse the canonical gate names of the source
repository, scoped to this one language.

The toolchain is tested with Devbox 0.19.0. Devbox release installs are a launcher that
runs `DEVBOX_USE_VERSION` when it is set, so `export DEVBOX_USE_VERSION=0.19.0` keeps you
on the tested version.
