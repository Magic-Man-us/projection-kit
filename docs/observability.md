# Observability

The [ASGI middleware](../src/projection_kit/observability/middleware.py) ships with `create_app`. It forwards the original messages, counts successful sends and closes the reader when a socket breaks. A stream can return HTTP 200 and later end with `access_changed`. Alert on the terminal outcome as well as the HTTP status.

```mermaid
flowchart TD
    R[Request with server ID] --> A{Validated and authorized?}
    A -->|No| D[Anonymous failure]
    A -->|Yes| S[Check allowed data]
    S --> F[Send a stream update]
    F -->|More data| F
    F -->|Closed or failed| E[Final outcome]
    D --> E
    S --> L[Restricted audit events]
    E --> L
    E --> M[Aggregate metrics]
    P[Poll and commit] --> M
    P --> T[Operation spans]
    R --> T
```

## Export metrics and traces

**Already using OpenTelemetry?** Use the application’s global providers directly. Projection Kit instruments itself through the OpenTelemetry API on import and starts no exporters. You can also inject explicit providers as shown below. Skip the helper when an existing SDK or auto-instrumentation already handles export.

The optional `telemetry` extra requires OpenTelemetry SDK and OTLP HTTP exporter 1.31 or later. SDK 1.30 combines microsecond and millisecond samples in the same bucket despite the instrument boundaries. When supplying your own provider, verify the exported boundaries before enabling latency alerts.

**Starting from scratch?** Install the `telemetry` extra and wrap the process entry point once. Create the API app and start the poller inside this scope. Use the same pattern for standalone replica processes.

```python
import asyncio
from projection_kit.observability.reporting import reporting

with reporting():
    asyncio.run(main())
```

The helper defaults to OTLP over HTTP with Protobuf. Set the service identity and the collector base URL using standard OpenTelemetry settings. For the demo, set `PROJECTION_TOKEN` and `PROJECTION_SIGNING_HEX` as in the [HTTP example](reference.md#one-http-contract).

```sh
export OTEL_SERVICE_NAME=projection-demo
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
export OTEL_METRIC_EXPORT_INTERVAL=10000
uv run --locked --extra server --extra telemetry python -m examples.service --telemetry
```

For a credential-free local preview, run the in-memory fixture. The console receives both signals and no collector is required.

```sh
uv run --locked --extra telemetry python -c 'import asyncio
from examples.tickets import main
from projection_kit.observability.reporting import reporting
with reporting("console"):
    asyncio.run(main())'
```

| Setting | Behavior |
| --- | --- |
| `OTEL_METRICS_EXPORTER`, `OTEL_TRACES_EXPORTER` | Choose one of `otlp`, `console` or `none` independently. An explicit helper argument selects both. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The standard HTTP exporter appends `/v1/metrics` and `/v1/traces`. Signal-specific endpoints take full URLs. Use HTTPS for a remote endpoint. |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | Identify the service and environment. Avoid user data in resource attributes. |
| `OTEL_METRIC_EXPORT_INTERVAL` | Periodic metric export interval in milliseconds. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | SDK trace sampling policy and argument. |
| `OTEL_SDK_DISABLED=true` | Suppress both signals in the helper, including console output. |

The helper owns private providers, uses periodic metrics and batched spans, then shuts them down on scope exit. Keep the scope alive until all tasks stop. Pass the yielded instance as `signals` if app construction occurs in another context. Use host providers for gRPC, multiple destinations or custom exporters. Structured audit logs stay on the application’s logging path. The helper exports metrics and traces only. See the [OpenTelemetry exporter specification](https://opentelemetry.io/docs/specs/otel/protocol/exporter/) and [local transport test](../tests/observability/test_reporting.py).

## Custom providers and audit fields

An exception raised while reading span context, adding attributes, setting status or ending a span cannot replace an HTTP response or the application exception. The kit records provider failures through its logger. The host owns handlers, filtering and export.

```python
from pydantic import BaseModel, Field
from projection_kit.observability.signals import Telemetry


class Selection(BaseModel):
    limit: int = Field(ge=1, le=100, json_schema_extra={"audit": True})
    search: str = ""


signals = Telemetry(meter_provider=meters, tracer_provider=traces)
app = create_app(engine, Selection, authorize, identify=identify, signing_key=key, signals=signals)


async def run_worker() -> None:
    with signals.activate():
        await poller.run()
```

Here the host owns the providers, exporters and shutdown. Activate the same instance wherever you start background work. [Local service](../examples/service.py) and [instrumented load](../examples/observed.py) are runnable examples.

## One subscription, two response phases

Both modes use `POST /v1/sync`. With `live=false` the server sends the catch-up frames and closes. With `live=true` it registers the subscriber, performs the same catch-up and continues streaming changes. Both use the same SSE frame encoder, grants and signed receipts.

```mermaid
flowchart TD
    A[Subscription failure] --> B[Classify once and log]
    B --> C[Build one error response]
    C --> D{Headers already sent?}
    D -->|No| E[HTTP error with JSON body]
    D -->|Yes| F[Send final error on stream]
    E --> G[Client checks whether to retry]
    F --> G
```

The client can use one error decoder for the JSON body and the SSE error event's data. On a retryable failure, back off and resume from the last locally committed receipt. A broken connection can prevent any terminal event from reaching the client. Never advance the cursor on an error.

## JSON logs and exception handling

Filtering on `projection_kit` continues to include all descendants. The audit channel remains `projection_kit.audit`. If you filter individual module names, update the following paths under `projection_kit`.

| Previous logger | Current logger |
| --- | --- |
| `engine` | `publication.engine` and `publication.live` |
| `polling` | `ingestion.polling` and `ingestion.scheduling` |
| `sql` | `storage.server` |
| `api` | `transport.channels` |
| `multiplex` | `transport.multiplex` |
| `outbox` | `emissions.outbox` |
| `_recovery.checkpoint` | `recovery.checkpoint` |

Applications with Python logging already configured can skip setup. The package installs only a silent `NullHandler` on import. Module loggers propagate through `projection_kit` to the host. Control the package and audit logger independently.

```python
import logging

logging.getLogger("projection_kit").setLevel(logging.WARNING)
logging.getLogger("projection_kit.audit").setLevel(logging.INFO)
```

For a standalone process, opt into JSON on stderr once at the entry point.

```python
from projection_kit.observability.logs import configure_logging

configure_logging()
```

For a dedicated destination call `configure_logging(handler=my_handler, level=logging.WARNING)`. Both forms set the package logger's level, stop propagation to its parent and register each distinct handler once. Root and Uvicorn settings stay unchanged. Configure one destination unless you intend to fan out.

**Compatibility change.** Supplied handlers retain their formatter, filters and level, including an unset formatter. If you relied on automatic JSON formatting, explicitly call `my_handler.setFormatter(JsonFormatter())` using `projection_kit.observability.logs.JsonFormatter`. For request and trace enrichment on a dedicated handler, attach `ContextFilter()` from `projection_kit.observability.logs` before queueing. Applications own slow I/O, rotation, retention and closing their handlers.

With the built-in JSON destination, search by `event` and `projection_context.request_id`. Match the latter to the response's `X-Request-ID`. Active OpenTelemetry spans also supply `trace_id` and `span_id`. Operational diagnostics exclude actor and tenant identifiers. Enabled audits have their own lifecycle. For example, this is an illustrative subset of a retry record.

```json
{
  "level": "WARNING",
  "logger": "projection_kit.ingestion.scheduling",
  "event": "poll.retry",
  "error_type": "TransientSourceError",
  "error_code": "transient_source",
  "retryable": true,
  "retry_seconds": 2
}
```

| Failure | What the caller receives | Diagnostic event |
| --- | --- | --- |
| Timeout, connection error or transient source failure during a poll | The worker retries with capped backoff. A direct scan raises to its caller. | `poll.retry`, then `poll.recovered` on success |
| Other failure in the polling loop | The original exception propagates with its cause. Cancellation propagates without a failure log. | `poll.failed` |
| Timeout, connection error, transient source failure or unavailable writer before HTTP headers | 503 with `unavailable` and `retryable=true` | `request.failed` |
| Other unhandled failure before headers, including contradictory revisions | 500 with `internal_error` and `retryable=false` | `request.failed` |
| Failure producing an open SSE stream | One terminal error frame applies the same retry rules. The original HTTP status stands. | `stream.failed` |
| Socket closes or authorization changes | Close the reader and record the final outcome. Revocation sends `access_changed` while the socket is writable. | `request.finished` |

Package failure events include the exception class, stable code and, when available, the explicit cause class and raising function with line number. They omit exception messages, source lines and local values. Inspect `__cause__` in a trusted debugger. Host exceptions and third-party logs need their own handling. If a custom handler raises, processing continues and that log can be lost. Monitor the destination separately.

Repeated operational warnings and errors with matching logger, severity, event, message and error details share a 60-second window per process. The first is emitted immediately. The next matching report after the window carries `suppressed` when repeats were skipped. The kit retains at most 128 groups. Eviction or shutdown may drop a pending summary. Terminal `poll.failed` errors always pass through. Use metrics for totals and alerts.

## Audit policy

A retryable channel interruption can emit an error event while the request continues. When the stream recovers and finishes normally the request outcome is `complete`. A terminal channel error remains visible even when other channels finish. An unmatched repair answer and an invalid resume cursor both return HTTP 409. The former records `invalid` and the latter records `invalid_cursor`.

Use `trace_id` for trace correlation. The package no longer emits a duplicate `projection_trace` field.

Both `create_app` and `create_multiplex_app` accept `audit_sink=None` to skip audit events and query argument inspection. The default uses `projection_kit.audit` when INFO is enabled at request start. A custom callback receives events independently of logger levels. To use your own logger, pass this function as `audit_sink=write_audit`.

```python
import logging
from projection_kit.observability.context import AuditEvent

audit = logging.getLogger("my_service.audit")


def write_audit(event: AuditEvent) -> None:
    if audit.isEnabledFor(logging.INFO):
        audit.info(event.event, extra={"audit": event.model_dump(mode="json")})
```

Audit settings leave request correlation, metrics, tracing and error handling intact. Audit events bypass diagnostic suppression.

- The server issues `X-Request-ID` independently of the caller's envelope ID. Use `current_request()` inside the request task. W3C traceparent supplies trace continuity. Only the authorization callback can establish the actor (`Scope.reader`) and optional tenant. Adding a tenant changes the cursor binding. Enforce tenant isolation in the grants and source partition too.
- `request.started` precedes authentication. `subscription.opened` records the server scope and approved query arguments. `request.finished` adds the final outcome, status, bytes, projection frames, row operations and elapsed times. Rejected validation and authentication attempts carry no arguments.
- Only explicitly marked top-level validated scalars qualify. Keep free text and private identifiers unmarked. The filter skips secret types, suspect names, nested values, excluded fields and long or nonprintable strings. An approved string can still contain sensitive data. Prefer bounded enums and numbers. Raw request bodies, headers, pagination tokens, signatures and row contents are excluded.
- Configure the package logger once. DEBUG includes batch counts and checkpoints. INFO includes audit records with actor IDs. Restrict access and retention. The host controls proxy, server and adapter logs separately. Pass a synchronous `audit_sink(event: AuditEvent)` to route audit events elsewhere. Use a bounded queue for external I/O. Delivery is best effort. A raising sink increments `audit_failures` and the request continues. A mandatory durable audit trail needs host-side persistence and failure policy.

## Reading the instruments

All names below use the `projection.` prefix. Duration histograms use seconds. Actor, tenant, topic, query, exception text and request IDs stay out of metric labels.

| Question | Signals and interpretation |
| --- | --- |
| Is polling keeping up? | `poll.duration` includes pacing. `fetch.duration` covers source fetch and validation. `poll_lag.duration` is the age of the completed window's upper bound at commit. Check `retries` and `errors` by operation. |
| How many writes did we save? | `observations` counts accepted batches' input rows. `coalesced` counts discarded same-key observations within a batch. `duplicates` and `stale` compare the winners against stored revisions. `db_writes` counts committed logical current, history, metadata and pruned rows. Divide its interval increase by `changes` when nonzero. Physical WAL, billed I/O, lease management and replica writes are separate. |
| Is delivery falling behind? | `ring.utilization` samples retained slots divided by capacity. A full ring is normal. Check `overflows`, `replay` by initial, ring, journal or snapshot, `routed` recipient hints, `subscribers.active` and `lifetime.duration`. Replay counts path selection. |
| Where is the delay? | Compare `commit.duration` (includes publish), `publish.duration`, `replay.duration` (lookup), `authorize.duration`, `first_frame.duration` (request to first successful projection send), `delivery.duration` (ASGI send only), `http.duration` (whole request), `replica.duration` and `replica_commits`. See [live timing](#timing-contract) for the workspace measurement. |
| What failed? | `requests` groups route, status and outcome. `frames` groups snapshot, delta and progress. `bytes` includes error bodies. Nested operations can each report an error. `writer_losses` counts writer retirement after a failed transaction, disconnected session or confirmed ownership mismatch. `writer_acquisitions` distinguishes first ownership from reacquisition, which includes planned restarts. |

## Startup timing

Measure first readiness separately from callers waiting on the same client. Durations below use the local monotonic clock. They overlap and must not be added together.

| Histogram under `projection.` | Measurement |
| --- | --- |
| `workspace_ready.duration` | Client entry through the first time every channel is ready, including local open, retries and configured indexes. One sample per successful client. |
| `readiness_wait.duration` | One valid call to `wait_until_ready`, including immediate probes. Outcomes are `ok`, `timeout`, `cancelled` and `error`. A timeout leaves synchronization running. |
| `snapshot_admission.duration` | Time to obtain or join a SQL spool, including any ownership check on join. |
| `snapshot_build.duration` | One SQL materialization after acquiring a build slot, through flush and transaction exit. |
| `snapshot_encode.duration` | Decode and serialize a shared SQL page body on a cache miss. |
| `frame_decode.duration` | Typed client decoding for each projection event. |
| `snapshot_install.duration` | SQLite apply per snapshot frame, including transaction commit. Excludes waiting for a bulk slot. |
| `snapshot_verify.duration` | Final verification and summary storage inside the install transaction. |
| `workspace_indexes.duration` | Worker dispatch through completion of a configured index plan. |

Graph p95 first readiness by build alongside the number of completed starts. A stalled client produces no success sample. For hosts using one blocking wait per start, alert on repeated timeouts. Hosts using zero-second probes should track their own deadline separately.

```promql
histogram_quantile(0.95, sum by (le, service_version) (
  rate(projection_workspace_ready_duration_seconds_bucket[15m])))
```

```promql
sum(increase(projection_readiness_wait_duration_seconds_count{outcome="timeout"}[15m])) >= 3
```

## Delivery dashboard and alerts

Enable [reporting](#export-metrics-and-traces) in the service and each workspace. With host providers, activate the workspace provider before entering the client. Give server and workspace processes distinct service names and set `service.version` to the build under test. Preserve those resource attributes when routing metrics. Compare like workloads by version, traffic volume, backend and fan-out. Keep reader IDs, topic names and row keys out of labels.

| Panel | Measurements | Interpretation |
| --- | --- | --- |
| User-visible freshness | `commit_to_replica.duration` p50/p95/p99 and count, `clock_skew`, `poll_lag.duration` | Track workspace writes and upstream polling separately. Missing samples can mean idle traffic, recovery, an older peer or failed export. |
| Writer and delivery | `changes`, `routed`, `commit.duration`, `publish.duration`, `frame.duration`, `delivery.duration` | Divide routed rate by change rate to see fan-out. Frame time by `kind` covers delta copying and validation after coalescing, progress construction, or snapshot page assembly from supplied rows. It excludes SSE serialization. Send time covers ASGI only. |
| Replica and CPU work | `replica.duration`, `replica_commits`, `fingerprint.duration` | The replica commit counter counts visible changes to committed state, including completed snapshots. Intermediate and abandoned chunks do not count. Fingerprint time covers successful leaf canonicalization and SHA-256, excluding JSON parsing, model export and tree folding. Histogram sum rate shows elapsed work per second. Nested durations overlap. |
| Pressure and recovery | `subscriber.backlog`, `subscriber.sequence_lag`, `overflows`, `replay`, `subscribers.active` | Each routed enqueue attempt samples pending positions including the new one, and incoming sequence minus the last server-side cursor yielded (initially the resume position or registration head). Sequence distance includes invisible changes. Neither measures client acknowledgements. Overflow samples capacity plus one, then stops sampling that queue until recovery. |

For alerting without traces, set `OTEL_TRACES_EXPORTER=none` with the built-in reporting helper. Keep metrics enabled. A starting dashboard should show changes per second and the number of successful latency samples alongside percentiles. One batch may coalesce many edits and one edit may reach many subscribers. The two counts need not match.

### Timing contract

The Python workspace requests `X-Projection-Timing: v1` automatically. For a live data delta the server adds `commit_started_ns` to the response envelope. This is Unix time in nanoseconds at writer commit entry for the earliest routed position in the interval, even when coalescing replaces an earlier edit. The workspace records one sample after the new SQLite transaction succeeds. This includes writer work, scheduling, grant refresh, network and replica work. Source polling and subsequent application reads are outside the interval. Snapshots, recovery replay, patches, progress-only frames, duplicate or stale receipts and failed writes contribute no samples. No timing data is stored in receipts or rows.

Older servers omit the field. Clients that omit the header receive the original wire shape. For a manually decoded response, pass `commit_started_ns=message.commit_started_ns` with `resume=message.resume` to `replica.apply`. Use synchronized clocks on both hosts. Negative intervals increment `clock_skew` and are discarded. Positive clock offsets can still bias results. Use the same-process monotonic load runner for controlled comparisons.

### Example PromQL

These examples assume classic Prometheus histograms with dots translated to underscores, duration units suffixed with `_seconds` and counters with `_total`. Verify names and resource labels in your collector. Add your deployment selector to each series. The private provider created by `reporting()` sets explicit histogram boundaries for durations, ring utilization, subscriber backlog and sequence lag. This preserves the 1 µs to 75,000 s duration range on SDKs that ignore advisory bounds. Application-owned providers receive advisory bounds and retain control of their own views. Check exported buckets and avoid aggregating mixed old and new bucket layouts during rollout.

Graph workspace p95 in milliseconds, preserving the bucket boundary across instances. Repeat with 0.50 and 0.99 and split by build if available.

```promql
1000 * histogram_quantile(0.95,
  sum by (le) (rate(projection_commit_to_replica_duration_seconds_bucket[5m])))
```

To compare builds, expose the resource version as a bounded `service_version` label in the host pipeline. For example, compare delta construction time per frame in microseconds across builds handling similar frame sizes. Also compare p95 and throughput to distinguish workload changes from slower processing.

```promql
1e6 * sum by (service_version) (rate(projection_frame_duration_seconds_sum{kind="delta"}[5m]))
 / sum by (service_version) (rate(projection_frame_duration_seconds_count{kind="delta"}[5m]))
```

A starting warning for a busy deployment is over 5% of measured edits above 100 ms for ten minutes, with at least 100 samples per five-minute window. Use the actual bucket at 0.1 seconds and tune to the application's objective.

```promql
(sum(rate(projection_commit_to_replica_duration_seconds_bucket{le="0.1"}[5m]))
 / sum(rate(projection_commit_to_replica_duration_seconds_count[5m])) < 0.95)
and (sum(increase(projection_commit_to_replica_duration_seconds_count[5m])) >= 100)
```

Investigate repeated overflows alongside backlog p95. Alert separately on lost writers or unreliable clock samples. Use collector and process health checks for missing telemetry.

```promql
sum(increase(projection_overflows_total[5m])) > 0
histogram_quantile(0.95, sum by (le) (rate(projection_subscriber_backlog_bucket[5m])))
sum(increase(projection_writer_losses_total[5m])) > 0
sum(increase(projection_clock_skew_total[5m])) > 0
```

## Measured instrumentation cost

The load runner now passes the same provider to the server, writer and replicas. The SDK runner fails if it cannot find the delivery, frame, fingerprint and queue measurements. Earlier results used a separate provider inside the load runner and cannot establish full SDK overhead.

Six short runs on Linux, CPython 3.12.16, used the same code, 100 loopback SSE readers, 6,000 initial rows, 10 matches per edit and 20 edits/s for eight seconds. Each run included a pause and reconnect, measured 1,582 regular deliveries with a monotonic clock, verified all replicas and ended with zero subscribers and overflows. Both sides used in-memory SQLite. No exporter or collector I/O was included.

| Run order | SDK mode | Mean ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Off | 8.904 | 4.4 | 35.3 | 125.0 |
| 2 | Metrics only | 12.311 | 5.8 | 61.3 | 136.4 |
| 3 | Metrics and always-on spans | 10.967 | 6.0 | 42.9 | 145.1 |
| 4 | Metrics and always-on spans | 11.186 | 7.2 | 29.1 | 153.1 |
| 5 | Metrics only | 6.517 | 5.9 | 11.1 | 17.8 |
| 6 | Off | 6.183 | 4.6 | 12.1 | 35.6 |

The two p50 readings averaged 4.50 ms with the SDK off, 5.85 ms with metrics (+1.35 ms) and 6.60 ms with metrics and all spans (+2.10 ms). Tail latency varied even between baseline runs. Repeat on target hardware with representative traffic, tracing policy and collectors before setting alert thresholds. Run the following commands in order, then repeat in reverse order.

```sh
export LOAD_SECONDS=8 PYTHONHASHSEED=42
uv run --locked --all-extras python -m examples.load
OTEL_TRACES_EXPORTER=none uv run --locked --all-extras python -m examples.observed
uv run --locked --all-extras python -m examples.observed
```

### Targeted repair

Use the existing host meter. `projection.repair_decisions` counts server choices
by reason (ineligible, index_unavailable, offer_cost, timeout, declined,
answer_cost, unexpected_reply, source_unavailable, patch_budget or patch). A local_budget event comes from the workspace and
can accompany a server decline. These count choices, not confirmed commits.
`projection.repair_work` sums offered_buckets, dirty_buckets, inspected_rows,
patch_rows, refreshed_buckets, audited_rows, audit_overflow and skipped_source_read by kind. Indexed inspection includes successful verification
passes. No key, cursor, prefix or reader enters labels.
