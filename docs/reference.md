# Projection Kit reference

[Quick start](../README.md) · [Multiple sources](multiple-sources.md) · [Configuration](configuration.md) · [Operations](operations.md)

## Choosing imports

For ordinary publisher code, start with `open_projection`. On a subscriber, use `ProjectionClient.subscribe` and call `get`, `read` or `watch` on its repository. You only need the lower-level engine and storage interfaces when taking over their lifecycle or providing an adapter.

Use the ten root imports for the publisher. Additional tools come from their [owning modules](#public-imports). Each public name has one documented import path.

The [embedded publisher](../README.md#embed-a-projection) uses five imports.

```python
from projection_kit import Observation, Page, Row, Scope, open_projection
```

Use [ModelAdapter](models-and-adapters.md#map-private-input-to-a-public-row) to build a `Row` or a versioned `Observation`. For paged input, return a `Page` from the source you pass to `open_projection`. If your model has no version, [choose an ordering source](models-and-adapters.md#where-does-the-revision-come-from).

Use a server-authorized `Scope` to read the result. Use [deliver](models-and-adapters.md#mirror-selected-fields-to-postgresql) to maintain a dedicated PostgreSQL table or [another transactional destination](models-and-adapters.md#use-another-destination).

Five more names are available for specific needs.

| When you need to | Import from `projection_kit` |
| --- | --- |
| Configure storage or tune replay | `Settings` and either `SQLite` or `Server` |
| Type a function that accepts a writer | `Projection` |
| Handle operational failures at the application boundary | `ProjectionError` |

For a workspace or HTTP service, import only what your process needs.

```python
from projection_kit.query.models import Predicate, View
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.workspace.client import ProjectionClient
from projection_kit.workspace.subscriptions import WorkspaceIdentity
```

For [shared configuration](configuration.md#configure-multiple-datasets), use `DatasetPlan` and `DatasetSettings` from `projection_kit.configuration.plans`. Optional environment and YAML loaders live in `projection_kit.configuration.environment`.

### Upgrading to 0.7.0

Version 0.7.0 fixes revision overflow and rejects ambiguous column mappings in managed PostgreSQL delivery. It also preserves exact 64-bit bounds in exported schemas and corrects the audit outcome for recovered streams. Both Python distributions include the Apache 2.0 license and project notice.

The ten root imports and HTTP contract are unchanged. These Python API changes are breaking. Removed names have no aliases.

| If your application used | Use this now |
| --- | --- |
| `SqlProjection` or a writer session ID | Enter `storage.sql.writer(...)` and type the result as `publication.snapshots.SnapshotProjection`. The writer owns its lease. |
| `PollingJob` subclasses | Pass your source to `Poller`, `SnapshotPoller` or `ChangeFeed`. Register those instances directly. For independent callbacks see [polling](ingestion.md#resume-a-paged-window). |
| A `Channel` constructor or replica callback bundle | Use `transport.channels.channel(...)` and `replica.group.destination(...)`. Keep the resulting `Channel` and `ReplicaBinding` handles and pass them to `create_multiplex_app` and `ReplicaGroup` respectively. Only `name` is public on either handle. |
| Direct validator calls or `Contracts.history` | Construct the model or use `model_validate`. Read committed history through the writer’s `catchup` stream. |
| Recorder methods on `Telemetry` or the `projection_trace` log field | Supply OpenTelemetry providers through [Telemetry](observability.md#custom-providers-and-audit-fields), use application instruments for custom metrics and read `trace_id`. |
| Mutable `DatasetPlan.projections` | Construct a fresh [validated plan](configuration.md#configure-multiple-datasets) before starting the client. |

Before restarting a managed PostgreSQL sender, [check the report mapping and queued events](models-and-adapters.md#upgrade-a-postgresql-sender).

### Migrating existing imports

**Coming from a release before 0.6.0?** Apply these changes as well. Install with Python 3.12+ and Pydantic 2.12 or newer within 2.x. Keep the ten root imports above. Replace flat module imports and subpackage imports using the table below. For example, replace `from projection_kit.workspace import ProjectionClient` with `from projection_kit.workspace.client import ProjectionClient`. Import `Engine` from `projection_kit.publication.engine` and `Projection` from the root.

- Pass `timing=StreamSettings(heartbeat=5)` to HTTP factories. For incremental and window pollers use `settings=PollSettings(interval=1, overlap_ms=5000)`. Convert overlap and checkpoint durations from seconds to milliseconds. Snapshot pollers still take `interval` directly.
- Finish any [continued scan](ingestion.md#resume-a-paged-window) missing a lower bound with the current installation before upgrading. Catch-up and live cursors require both bounds.
- Check [storage layouts](operations.md#upgrade-existing-storage) and [outbound queues](models-and-adapters.md#upgrade-a-postgresql-sender) before switching writers. Older layouts require a separate migration. Keep a backup for rollback.
- Workspace filenames use the defining model module. An unchanged application model keeps its [existing replica](workspace.md#keep-a-stable-replica-across-restarts). A moved payload model synchronizes into a new file, leaving the original untouched.
- [Document retries](workspace.md#write-a-batch) must match the stored canonical request digest. Investigate conflicts against the original receipt before attempting another write.
- The HTTP wire format is unchanged. Update [module-specific logging filters](observability.md) if necessary.

## Public imports

Find the name in the second column and prefix its module with `projection_kit.`. Each row lists the names declared in that module’s `__all__`. The ten root imports are listed [above](#choosing-imports).

| Module | Public names |
| --- | --- |
| `configuration.environment` | `EnvironmentSettings`, `ProjectionPlan` |
| `configuration.plans` | `DatasetPlan`, `DatasetSettings` |
| `configuration.timing` | `StreamSettings` |
| `configuration.writer` | `PollSettings` |
| `contracts.adapters` | `ModelAdapter` |
| `contracts.catalog` | `Catalog`, `FilterField`, `Kind`, `LocalIndex`, `Operator` |
| `contracts.errors` | `PaginationError`, `ReplayError`, `RevisionConflict`, `StorageError`, `TransientSourceError`, `WorkspaceUnavailable`, `WriterUnavailable` |
| `contracts.models` | `Change`, `Chunk`, `Contract`, `Contracts`, `Cursor`, `Frame`, `Resume`, `Snapshot` |
| `contracts.sources` | `RetryDelay`, `Source` |
| `contracts.wire` | `ErrorEnvelope`, `MultiRequest`, `ProjectedError`, `ProjectedResponse`, `RequestEnvelope`, `ResponseEnvelope`, `Selection` |
| `destinations.delivery` | `Destination`, `deliver` |
| `destinations.postgresql` | `PostgreSQLDestination` |
| `documents.models` | `Mutation`, `PruneResult`, `RetentionPolicy`, `WriteReceipt`, `WriteRequest` |
| `documents.repository` | `DocumentRepository` |
| `emissions.delivery` | `EmissionDestination`, `EmissionStatus`, `PostgreSQLDelivery` |
| `emissions.events` | `Emission`, `Publish` |
| `emissions.outbox` | `Outbox` |
| `ingestion.feed` | `ChangeFeed`, `ChangeSource`, `Revision` |
| `ingestion.inventory` | `DatabaseSource`, `InventoryColumns`, `reserve_revisions`, `revision_counters` |
| `ingestion.polling` | `Poller`, `RequestSource`, `SnapshotPoller`, `SnapshotSource` |
| `ingestion.registry` | `ProjectionRegistry` |
| `ingestion.scheduling` | `run_polling` |
| `ingestion.windows` | `Phase`, `Progress`, `WindowPage`, `WindowPoller`, `WindowSource` |
| `observability.context` | `AuditEvent`, `AuditSink`, `RequestContext`, `current_request` |
| `observability.logs` | `ContextFilter`, `JsonFormatter`, `configure_logging` |
| `observability.reporting` | `reporting` |
| `observability.signals` | `Telemetry`, `telemetry` |
| `publication.engine` | `Engine` |
| `publication.snapshots` | `Checkpoint`, `SnapshotProjection` |
| `query.compiler` | `compile_view` |
| `query.models` | `Group`, `PagePosition`, `Predicate`, `View` |
| `query.sqlite` | `configure_indexes`, `explain`, `read` |
| `replica.group` | `ReplicaBinding`, `ReplicaGroup`, `destination` |
| `replica.sqlite` | `Replica` |
| `storage.base` | `Storage` |
| `storage.journal` | `Journal` |
| `storage.server` | `database`, `install` |
| `storage.sql` | `writer` |
| `transport.api` | `Identify`, `create_app`, `create_multiplex_app` |
| `transport.channels` | `Authorize`, `Channel`, `channel` |
| `transport.write_api` | `Writer`, `add_ingestion` |
| `workspace.client` | `LocalRepository`, `ProjectionClient` |
| `workspace.subscriptions` | `WorkspaceIdentity` |

## Callback types and shared values

Python help for a type alias can show the interpreter's generic description. These names describe the inputs and decisions your application supplies.

| Name | How to use it |
| --- | --- |
| `transport.api.Identify` | Accept a FastAPI `Request` and asynchronously return the verified principal or `None` to deny access. |
| `contracts.catalog.Kind` | Declare the stored scalar as `string`, `number` or `boolean`. Mixed values require an explicit choice. |
| `contracts.catalog.Operator` | Select permitted comparisons for a catalog field. Use `contains` on strings, `in` for a tuple of choices and `is_null` without an operand. |
| `emissions.events.Publish` | Await delivery of one selected event. Return `None` only after acceptance. Handle retries idempotently. |
| `observability.context.AuditSink` | Accept one restricted audit event synchronously. Keep the callback short and send it only to an authorized destination. |
| `contracts.sources.RetryDelay` | Accept the exception and a one-based attempt number. Return a positive finite delay in seconds or `None` to stop. |
| `ingestion.inventory.revision_counters` | Initialize the SQLAlchemy table with one counter per partition. Reserve revisions inside the same transaction as the [source writes](ingestion.md). |

## Read projection progress

Use `projection.head` for the latest published sequence and `projection.watermark` for source progress. For manual commits, `mark` must be a nondecreasing integer from 0 through `2**63 - 1` on SQLite, PostgreSQL and MySQL. Omit it to keep the current watermark. Invalid checkpoints reject the entire batch. A source edit can advance the watermark without changing a visible row. To resume a reader, send its own last committed signed receipt. The global head cannot prove that a reader applied any rows.

The replay buffer is internal. Callers that previously inspected `engine.ring.head` should use the read-only `engine.head`. The package no longer exports `Ring`. Use `catchup` or `watch` for scoped reads.

## Poll a source with durable page cursors

Use `projection_kit.ingestion.windows.WindowPoller` when a source needs a created-time backfill, updated-time catch-up and periodic verification of missing records. Keep the ordinary `Poller` for complete observations with a single engine watermark.

```python
from projection_kit.configuration.writer import PollSettings
from projection_kit.ingestion.windows import WindowPoller

policy = PollSettings(overlap_ms=5000, reconcile_seconds=86400)
job = WindowPoller(adapter, saved_progress, settings=policy)
await job.scan()  # One cycle. Use await job.run() for continuous polling.
```

For a service lifespan, enter `async with job.running(retry_delay=adapter.retry_delay)` after opening the source and writer. Omit the callback for the default retry policy. The first page runs in the background. Gate reads on `job.progress.phase == Phase.LIVE`. An unexpectedly cancelled fetch raises a grouped `ProjectionError` in the host. Exiting the context stops and joins the worker before the source closes. A managed incremental `Poller` still completes its first scan before entry.

The adapter implements [WindowSource](../src/projection_kit/ingestion/windows.py). Initialize a new inventory with `Progress(phase=Phase.BACKFILL, watermark=datetime.now(UTC))`. Reload that inventory's validated progress on restart. Commit rows and any supplied progress in one transaction. A missing progress argument leaves the stored checkpoint unchanged. Apply overlapping pages idempotently.

Use `scan()` for a paced page plus any due reconciliation work. For manual scheduling, `step()` reads one page and `reconcile_step()` performs one due inventory fetch or point lookup. On a single poller, all three methods take turns under one lock and share the same minimum request interval. For a new live window, an explicit cutoff at or before the watermark returns immediately without consuming a request or delaying the next window. Calling `step()` without a cutoff samples UTC after the wait. A sweep never moves the start of a live window. If a sweep fails, the next scan can retry that step at the request interval after the configured error backoff. A due live window still runs first. A failed verification keeps the candidate pending. A restored continuation keeps its stored bounds and starts a new local timing interval on its first request.

Supply timezone-aware cutoffs. The poller converts them and restored progress to UTC before comparing bounds or subtracting overlap. A five-second overlap always spans five elapsed seconds, including during daylight saving transitions. Overlap stops at the earliest representable UTC datetime. A naive cutoff raises `ValueError` before any fetch.

The initial scan has only an upper bound. Subsequent scans use both bounds. The checkpoint pins both bounds across pages. After a restart, a changed overlap applies to the next window. A continued catch-up or live scan requires a saved lower bound. A sweep has neither bound and tracks a set of local keys in memory. It interleaves one inventory page or one point verification with each live scan. Only the adapter can confirm removal. A restart discards the in-memory sweep and schedules another after the configured interval.

The job shares the kit's pacing and retry loop. Enforce provider limits on physical requests separately, including internal retries. Run one owner per inventory. [Tests](../tests/ingestion/test_windows.py) cover failed persistence, restart, token cycles and missing keys.

## Choose storage once

| Backend | Writer ownership |
| --- | --- |
| SQLite | One file per partition with a sibling `.owner` lock. In-memory databases are isolated. |
| PostgreSQL | Async Psycopg, a dedicated session advisory lock and a durable ownership epoch. |
| MySQL | AsyncMy, a session named lock and a durable ownership epoch. |

See [installation options](#choosing-an-installation) and [storage configuration](operations.md#configure-storage) for connection settings, RDS and writer recovery.

## Choosing an installation

Use the [wheel installation command](getting-started.md#install-outside-the-repository). Replace `[client,http]` with the extras your process needs. From a checkout, use `uv pip install ".[client,http]"` instead.

| Task | Extras | Entry point |
| --- | --- | --- |
| Publish to SQLite, query a replica or use wire models | Omit brackets | `open_projection`, `query.sqlite.read`, `contracts.wire` |
| Subscribe to a host | `[client]` | `workspace.client.ProjectionClient` |
| Serve channels with FastAPI and Uvicorn | `[http]` | `transport.api.create_multiplex_app` |
| Use a PostgreSQL or MySQL writer | `[postgresql]` or `[mysql]` | `storage.sql` |
| Serve HTTP with both SQL drivers | `[server]` | `transport.api`, `storage.sql` |
| Read or write a SQLite inventory | `[documents]` | `ingestion.inventory`, `documents.repository.DocumentRepository` |
| Expose document writes over HTTP | `[http,documents]` | `transport.write_api.add_ingestion` |
| Load environment or YAML settings | `[settings]` | `configuration.environment` |
| Export metrics and traces | `[telemetry]` | `observability.reporting.reporting` |

Entry points are relative to `projection_kit`. Combine extras as needed. For example, `[http,postgresql]` serves channels without installing the MySQL driver.

## Python workspace

Use [ProjectionClient](workspace.md#subscribe-from-a-workspace) to subscribe once and pass the resulting typed repository to authorized consumers. The host owns DTOs and presentation.

## Generated reference

With the [example service](getting-started.md#run-two-processes) running, open [Swagger UI](http://127.0.0.1:8000/docs) to explore requests or [ReDoc](http://127.0.0.1:8000/redoc) to browse schemas. FastAPI builds both from [OpenAPI JSON](http://127.0.0.1:8000/openapi.json) for the channels and Pydantic models registered on **that host**. The HTML pages load external browser assets by default. The raw schema works without those assets. Use the authenticated curl command below with `live=false` for a finite stream. Inspect live delivery with the workspace client.

For Python signatures and parameter help, run `python -m pydoc projection_kit.workspace.client.ProjectionClient.subscribe` with the client extra installed. To generate local HTML, run `python -m pydoc -w projection_kit.workspace.client` in a writable directory. Editor hovers use the same docstrings. This repository uses Markdown for workflows and has no Sphinx build. Sphinx autodoc can import Python docstrings in a separate documentation site.

## One HTTP contract

Import envelopes from `projection_kit.contracts.wire` with the base package. For example, use `from projection_kit.contracts.wire import ResponseEnvelope`. Hosts build routes with `projection_kit.transport.api`.

Applications provide a Pydantic query Q, projected value T and an async authorization function that maps a host-verified principal and query to an authorized Scope or None. The [HTTP adapter](../src/projection_kit/transport/api.py) specializes the concrete OpenAPI models. The only projection route is POST /v1/sync. Use [create_multiplex_app](multiple-sources.md#one-connection-for-multiple-projections) to synchronize several projections over one SSE response with independent receipts. Writes enter through the trusted poller or engine.commit. No caller may submit reader grants through HTTP.

| Message | Fields | Meaning |
| --- | --- | --- |
| RequestEnvelope[Q] | request_id, data, resume, live, include_catalog | Send the application query and last committed signed receipt. Set live to false for finite catch-up. |
| Catalog | fields | Set include_catalog for a catalog event before the first frame. Multiplexed requests receive catalogs keyed by projection. |
| ResponseEnvelope[T] | request_id, data, resume, optional `commit_started_ns` | Nonfinal chunks have no receipt. With `X-Projection-Timing: v1`, live data deltas include the [publisher commit start](observability.md#timing-contract) in Unix nanoseconds. |
| ErrorEnvelope | request_id, code, retryable | HTTP errors precede the stream. Later failures are terminal SSE error events. |

Run [the demo](../examples/service.py) with the http extra, a locally generated PROJECTION_TOKEN and PROJECTION_SIGNING_HEX containing at least 32 random bytes encoded as hex. The fixture and single static credential are for local testing. Keep the signing key stable across failover.

```sh
uv run --locked --extra http python -m examples.service
```

```sh
curl -N -H "Authorization: Bearer $PROJECTION_TOKEN" -H "Content-Type: application/json" \
  -d '{"request_id":"q1","subscriptions":[{"projection":"tickets","data":{"team":"payments"}}],"live":false}' http://127.0.0.1:8000/v1/sync
```

Use a streaming POST client, such as fetch, that can carry an authorization header. For the named demo channel, parse each projection data line with `ProjectedResponse[Ticket].model_validate_json` from `projection_kit.contracts.wire`. Flat `create_app` requests use `ResponseEnvelope[Ticket]`. Pass replica.apply(message.data, resume=message.resume). Send replica.resume on reconnect. The receipt is signed over the sequence and scope binding. The client must persist it with the corresponding rows.

401 means reauthenticate. On a 409 invalid_cursor or an access_changed event, stop the old stream, hide stale data, clear the replica, reauthorize and bootstrap. Never reuse a partially staged snapshot across streams. Authorization is rechecked before each frame, including quiet heartbeats. The application owns up-to-date permission lookup and revocation policy. Avoid a remote identity call per frame by checking locally refreshed grants.

## Shared work for live readers

The projection owner shares the final visible row operations for readers with the same tenant, policy version, granted topics, starting sequence and ordered sequence hints at the same head. This is safe because the visibility rule uses only granted topics. If visibility becomes reader-dependent, include that distinction in the grouping key or disable reuse.

The first reader resolves ring positions and combines repeated edits. Each reader receives a fresh frame, deep-copied rows and its own cursor binding. Credentials, authorization checks, queue overflow, receipts and delivery remain independent. A missing ring entry falls back to the existing recovery path. Snapshots and catch-up do not use this cache.

A group with two or more active readers can retain one plan holding at most a ring's worth of sequence numbers and row references. A new publication clears the plans. When only one reader remains in a group, its plan is released. Readers still scan their own hints, so this saves repeated ring lookups and topic checks while retaining per-reader work. No throughput gain is assumed.

## Shared SSE payloads

Set `share_payloads=True` on a server channel when every authorized reader of the same rows receives identical serialized values.

```python
tickets = channel("tickets", engine, Subscription, authorize, share_payloads=True)
```

For a single unnamed stream, pass the same keyword to `create_app`. The default is off. Pass a boolean. Configuration strings such as `"false"` are rejected. Leave it off when validation or serialization depends on the current user, request context, secrets, locale or time. The application must enforce access before serialization. Clients cannot request sharing.

For live deltas each channel keeps one JSON fragment per current shared plan. Readers with different tenants, policy versions, granted topics or revision intervals cannot share a fragment. The channel checks authorization again after dequeue, then builds each reader’s request ID, channel tag, cursor and signed receipt independently. It joins Pydantic-produced JSON objects, so clients use the existing response model. JSON member order can differ.

A new publication or loss of the shared plan releases its fragment through a weak reference. A slow delivery without a matching current plan uses the ordinary encoder. SQL snapshots also reuse serialized chunks while their [shared file](operations.md#configure-storage) is active, including on finite requests. A channel retains up to 256 recently used chunk bodies totaling at most 8 MiB of Python strings, excluding keys and container overhead. Larger or evicted chunks can be encoded again from the file. On initial SQL delivery a cache hit skips row decoding after grant refresh. The first send or a repair index seed validates rows on demand. Direct Python readers still receive independent validated models. Closing the last reader drops the file and all its remaining cached chunks. Local snapshots, replay deltas, progress and errors retain their ordinary encoding. Wire bytes still scale with recipient count. See the [serializer test](../tests/transport/test_shared_encoding.py) and [loopback measurements](performance.md#shared-sse-encoding).

## Embedded checkpoint verification

For an in-memory reader, `await view.collect(scope, cursor)` returns one complete frame.
When SQL splits replay across pages, collection checks the complete interval and retains
the last visible operation for each key. Pages with no visible changes still advance the
cursor. A missing or expired cursor produces a replacement snapshot. Apply the returned frame
atomically and keep its `through` cursor. A broken transfer raises `ReplayError` without
returning partial results. If a SQL reader waits for capacity, the first snapshot page
pins the cursor, which can include commits made while waiting. Every later page must match.
Embedded SQLite collection uses the same direct read as `view.sync(scope, cursor)`.
Keep using `catchup` for disk-backed staging.

For an embedded projection, call `await view.checkpoint(scope)` with a trusted reader grant.
The [Checkpoint](../src/projection_kit/publication/snapshots.py) returned by this method binds the reader cursor,
source watermark, visible row count and Python repair root (`py-v1`, 64 lowercase hexadecimal characters) at one point in time.
Keep this object local. Its scope contains the trusted grants. The package root and wire format
are unchanged.

An embedded registry can compare a locally assembled view, and an offline replica audit can
check rows read from a separate store. Use `await point.verify(rows=rows, through=cursor)`
with complete, authorized rows and their independently recorded applied cursor.
The iterator must be safe to consume in a worker thread. Cancellation waits for the
current read to finish before returning control, so the caller can safely close the
iterator. Set a timeout on blocking reads at the source. A different count or digest returns
false. A wrong cursor, invisible row, duplicate key or unsupported input raises `ValueError`.
A historical match says nothing about later commits. Use [stable set serialization](record-fingerprints.md#stable-sets-in-a-host-model) for unordered fields so a process restart cannot reorder the hashed arrays.

SQLite builds a cold checkpoint directly from bounded snapshot pages without a temporary file. Streaming to an external reader still freezes multi-page snapshots before delivery. Warm readers with equivalent grants and digest format share a successful manifest save at the same journal sequence. Failed saves can retry on the next lookup. A source watermark change alone updates the returned checkpoint without rewriting the manifest.

Capture uses the existing incremental repair cache and durable manifests. A cold miss may read
the complete snapshot. A concurrent commit can raise `ReplayError`. Retry against a fresh
cursor. A retired writer must be reopened. A busy bootstrap, unrepresentable value or exhausted
[repair budget](merkle.md) can return `None`. Treat this as unavailable and use an independent
comparison when required. Never equate two missing digests.

## Snapshot and recovery rules

1. Capture a matching scope and head. Server databases use repeatable-read transactions and temporary spooling. SQLite freezes the local read on the owner loop. Large snapshots release the database read before yielding chunks. Provision protected temporary space proportional to concurrent authorized snapshots.
2. The replica stages chunks by snapshot ID, sequence and index. It checks continuity, then swaps rows and commits the receipt together on the final chunk. An interrupted transfer leaves the last complete state authoritative. Reconnect from that state.
3. Active readers register before catch-up. They discard pending hints covered by the snapshot, then apply later positions. A ring overwrite triggers log replay. An expired range requires a fresh authorized snapshot. The service synchronizes state and may coalesce repeated changes.
4. The shared [batch planner](../src/projection_kit/publication/batch.py) skips duplicates, rejects equal-revision conflicts and retains newer revisions even when the projected row is unchanged. Only visible changes enter history. For B observations and K distinct keys, grouping takes expected O(B) time and O(B) worst-case temporary space. Current-row lookups use groups of 500 keys, so the database handles ceil(K / 500) lookup statements inside the transaction. A normal batch mutates D current rows, V log entries and at most one metadata row, plus expired log deletions. Physical WAL and billed I/O depend on the database.
5. A completed single-page poll advances in memory and persists progress at most once per checkpoint interval by default, after the initial checkpoint. Multi-page windows checkpoint on completion. A crash can reread overlap without creating duplicate visible events. Use checkpoint_ms=0 for every window.


## Where responsibilities live

Start with the operation you want to change. The package root exposes the [ten entry points](#choosing-imports) for publishers. Import advanced features directly from their [defining modules](#public-imports). Each directory has a matching test group.

### Follow a write and a reconnect

```mermaid
flowchart TD
    Source["Ingest a typed observation"] --> Batch["Resolve revisions"]
    Batch --> Commit["Commit rows, history and watermark"]
    Commit --> Publish["Publish the committed sequence"]
    Publish --> Live["Route changes by grant"]
    Publish --> Retain["Retain replay and update indexes"]
    Receipt["Reconnect with a receipt"] --> Resume{"Can this grant resume?"}
    Retain --> Resume
    Resume -->|Yes| Replay["Replay missing changes"]
    Resume -->|History expired| Repair{"Can repair reconcile the view?"}
    Resume -->|New view| Snapshot["Send an authorized snapshot"]
    Repair -->|Yes| Patch["Send verified differences"]
    Repair -->|No| Snapshot
    Live --> Send["Stream authorized data"]
    Replay --> Send
    Patch --> Send
    Snapshot --> Send
    Send --> Install["Commit rows and progress together"]
    Install --> Read["Query the local replica"]
```

Authorization happens before selecting a recovery path. Denied access stops delivery. A snapshot replaces only the authorized view. The workspace advances its stored receipt after a complete local commit.

### Find the implementation

| Owner | Where to change behavior | Tests |
| --- | --- | --- |
| [Contracts](../src/projection_kit/contracts/) | [Records and cursors](../src/projection_kit/contracts/models.py), [typed identity](../src/projection_kit/contracts/identity.py), [mapping](../src/projection_kit/contracts/adapters.py), [catalog](../src/projection_kit/contracts/catalog.py) and [wire envelopes](../src/projection_kit/contracts/wire.py). | [Contracts](../tests/contracts/) |
| [Configuration](../src/projection_kit/configuration/) | [Writer and polling settings](../src/projection_kit/configuration/writer.py), [stream timing](../src/projection_kit/configuration/timing.py), [dataset plans](../src/projection_kit/configuration/plans.py) and [optional settings sources](../src/projection_kit/configuration/environment.py). | [Configuration](../tests/configuration/) |
| [Ingestion](../src/projection_kit/ingestion/) | [Incremental and snapshot pollers](../src/projection_kit/ingestion/polling.py), [retry and cancellation](../src/projection_kit/ingestion/scheduling.py), [windows](../src/projection_kit/ingestion/windows.py), [inventory](../src/projection_kit/ingestion/inventory.py) and [change feeds](../src/projection_kit/ingestion/feed.py). | [Ingestion](../tests/ingestion/) |
| [Publication](../src/projection_kit/publication/) | [Open a writer](../src/projection_kit/publication/backend.py), [resolve one batch](../src/projection_kit/publication/batch.py), [route live changes and replay](../src/projection_kit/publication/live.py), [collect snapshots](../src/projection_kit/publication/snapshots.py) and [publish from an embedded journal](../src/projection_kit/publication/engine.py). | [Publication](../tests/publication/) |
| [Storage](../src/projection_kit/storage/) | [Journal contract](../src/projection_kit/storage/base.py), [SQLite ownership](../src/projection_kit/storage/sqlite.py), [journal transactions](../src/projection_kit/storage/journal.py), [server leases and schema](../src/projection_kit/storage/server.py) and [SQL publication](../src/projection_kit/storage/sql.py). | [Storage](../tests/storage/) |
| [Synchronization](../src/projection_kit/synchronization/) | [View membership](../src/projection_kit/synchronization/visibility.py), [receipt validation](../src/projection_kit/synchronization/receipts.py), [journal continuity](../src/projection_kit/synchronization/history.py) and [owned work](../src/projection_kit/synchronization/tasks.py). | [Synchronization](../tests/synchronization/) |
| [Merkle](../src/projection_kit/merkle/) | Compute [record fingerprints](../src/projection_kit/merkle/fingerprint.py) and update the [compressed tree](../src/projection_kit/merkle/tree.py). | [Merkle](../tests/merkle/) |
| [Recovery](../src/projection_kit/recovery/) | [Choose delivery](../src/projection_kit/recovery/delivery.py), [seed](../src/projection_kit/recovery/bootstrap.py) and [restore](../src/projection_kit/recovery/checkpoint.py) indexes, then [negotiate repairs](../src/projection_kit/recovery/stream.py) within [limits](../src/projection_kit/recovery/limits.py). | [Recovery](../tests/recovery/) |
| [Transport](../src/projection_kit/transport/) | [HTTP routes](../src/projection_kit/transport/api.py), [channel grants](../src/projection_kit/transport/channels.py), [multiplexing](../src/projection_kit/transport/multiplex.py), [SSE encoding](../src/projection_kit/transport/sse.py) and [write routes](../src/projection_kit/transport/write_api.py). | [Transport](../tests/transport/) |
| [Workspace](../src/projection_kit/workspace/) | [Connect, subscribe and watch](../src/projection_kit/workspace/client.py), [identify and track replicas](../src/projection_kit/workspace/subscriptions.py) and [serialize SQLite work](../src/projection_kit/workspace/worker.py). | [Workspace](../tests/workspace/) |
| [Replica](../src/projection_kit/replica/) | [Validate channel messages](../src/projection_kit/replica/group.py), [install frames](../src/projection_kit/replica/sqlite.py) and [audit local indexes](../src/projection_kit/replica/index.py). | [Replica](../tests/replica/) |
| [Query](../src/projection_kit/query/) | [Validate views and positions](../src/projection_kit/query/models.py), [compile SQL and plan indexes](../src/projection_kit/query/compiler.py), then [apply indexes and execute reads](../src/projection_kit/query/sqlite.py). | [Query](../tests/query/) |
| [Documents](../src/projection_kit/documents/) | [Write requests and retention](../src/projection_kit/documents/models.py) and [idempotent inventory transactions](../src/projection_kit/documents/repository.py). | [Documents](../tests/documents/) |
| [Destinations](../src/projection_kit/destinations/) | [Consume a scoped stream transactionally](../src/projection_kit/destinations/delivery.py) or [maintain a PostgreSQL mirror](../src/projection_kit/destinations/postgresql.py). | [Destinations](../tests/destinations/) |
| [Emissions](../src/projection_kit/emissions/) | [Validate patches](../src/projection_kit/emissions/events.py), [deliver to callbacks](../src/projection_kit/emissions/delivery.py) or use the optional [outbox](../src/projection_kit/emissions/outbox.py) and its [trigger](../src/projection_kit/emissions/outbound.sql). | [Emissions](../tests/emissions/) |
| [Observability](../src/projection_kit/observability/) | [Audit context](../src/projection_kit/observability/context.py), [module logging](../src/projection_kit/observability/logs.py), [signals](../src/projection_kit/observability/signals.py) and [optional exporting](../src/projection_kit/observability/reporting.py). | [Observability](../tests/observability/) |

## Recovery and logging

| Signal | Caller action |
| --- | --- |
| TransientSourceError, ConnectionError or TimeoutError | Poller.run retries with exponential delays from 1 to 60 seconds. Poller.scan exposes the failure for manual scheduling. |
| PaginationError | Inspect the adapter's repeated page token. The incomplete window retains its previous checkpoint. |
| RevisionConflict | Resolve conflicting values for one source revision before retrying. |
| ReplayError | Reconnect from the durable cursor. On a confirmed scope or generation switch, retire the old stream, call replica.clear() and install a fresh authorized snapshot. |
| StorageError | Inspect the chained driver exception and verify database health before restarting. |
| Pydantic ValidationError or invalid configuration | Correct the input contract or settings. Cancellation propagates to the host. |

## Reference guides

- [Operations](operations.md) covers storage, extension points and capacity limits.
- [Observability](observability.md) covers JSON logging, audit fields, OpenTelemetry and exporter shutdown.
- [Performance](performance.md) includes measured delivery timings and reproduction commands. [Historical results](historical-benchmarks.md) cover version 0.2.0.

## Test groups

Start with the matching [owner tests](#find-the-implementation). The [architecture checks](../tests/contracts/test_architecture.py) enforce import direction and detect cycles. [Guide tests](../tests/documentation/) exercise examples and check links. Shared host fixtures and independent reference implementations live in [support](../tests/support/).

Select measurements with the `benchmark` marker. It includes [standalone benchmarks](../tests/benchmarks/) and timed cases beside their recovery tests.

Use pytest for Python tests. Each test inherits or declares one primary marker. Strict marker registration catches typos. The additional `database` marker selects tests that need disposable PostgreSQL or MySQL servers.

| Scope | Local command |
| --- | --- |
| [Unit tests on GitHub](../.github/workflows/tests.yml) | `uv run --python 3.12 --locked --all-extras python -m pytest -q -m "unit and not benchmark"` |
| Local integration without database servers | `uv run --locked --all-extras python -m pytest -m "integration and not database"` |
| Database integration only | `uv run --locked --all-extras python -m pytest -m database` |
| All benchmarks including two load profiles of 30 minutes each by default | `uv run --locked --all-extras python -m pytest -s -m benchmark --run-benchmarks` |
| External services, when present | `uv run --locked --all-extras python -m pytest -m live --run-live` |

Set `PG_TEST_URL` and `MYSQL_TEST_URL` only for disposable servers. Database tests may terminate their own writer connections. Loopback HTTP and local database tests are integration tests. No external live cases currently ship. The explicit live flag is required even with `-m live`. Sustained load runs separately. Set `LOAD_SECONDS=90` for shorter runs. Benchmarks require explicit opt-in. Load profiles use in-memory SQLite. Recovery tests also exercise temporary files. The [scoped startup benchmark](../tests/benchmarks/test_workspace_startup.py) requires a disposable PostgreSQL server and creates 100 local SQLite files. It skips when `PG_TEST_URL` is absent.

## Maintenance checks

Run `python scripts/check.py` from a checkout with Python 3.12+ and uv. The default checks the lockfile, Ruff, formatting and strict mypy. It builds a source archive and then builds the wheel from that archive. It compares every packaged module and the typing marker against the checkout, prints the wheel SHA-256, installs the wheel in a fresh environment with locked dependencies, checks dependency consistency and verifies the package location before running tests. The version matrix reuses that wheel in a separate environment for each Python version. [Guide tests](../tests/documentation/test_guides.py) execute Markdown Python blocks with local fixtures, check JSON examples and local links, run the copied demo outside the checkout and verify the generated HTTP routes and signed reconnect request. [API tests](../tests/contracts/test_public_api.py) check root imports, retired aliases and canonical imports, runtime annotations, parameter help and recovery docstrings. Run benchmarks and external integrations separately. It ignores server database URLs. GitHub runs the unit tests on pushes and pull requests to `main`. Run the release matrix locally.

| When | Command | Coverage |
| --- | --- | --- |
| Each change | `python scripts/check.py` | SQLite, API, SSE, logging, telemetry and replay |
| Packaging or dependency changes | `python scripts/check.py --matrix` | Locked CPython 3.12, 3.13 and 3.14, base example, isolated wheel imports for each extra and lowest resolvable direct runtime dependencies on 3.12 |
| Before release | `python scripts/check.py --matrix --databases` | Same checks plus PostgreSQL and MySQL in each run |
| Changes to the delivery path | `uv run --locked --all-extras python -m examples.load` | Timed 100-consumer loopback run with a reconnect |

Use disposable databases only. The database flag requires both `PG_TEST_URL` and `MYSQL_TEST_URL`. The failover tests terminate their own writer sessions. The minimum dependency check resolves transitive dependencies afresh. Keep the locked runs as the reproducible baseline.

## Publish a release

Run the [release matrix](#maintenance-checks) on the commit you intend to tag. Check that the version in `pyproject.toml` is new on PyPI. The PyPI trusted publisher must match the owner `Magic-Man-us`, repository `projection-kit`, workflow `publish.yml` and environment `pypi`.

Publish a stable GitHub release tagged `v<version>` at that commit. Leave the asset list empty. The [release workflow](../.github/workflows/publish.yml) checks the tag, builds both distributions, checks their metadata and runs the demo from the wheel. It attaches the packages and checksums to GitHub, then publishes those same packages to PyPI using the job’s short-lived identity. Pull requests that touch packaging run the build only.

If publication fails, inspect the run and existing assets before retrying. For a PyPI authentication failure, check the trusted publisher settings and rerun only the failed job. Never move a published tag or replace a published version. Check both downloads against `SHA256SUMS` and install from PyPI in a fresh environment.

## Standards across sessions

Start with [AGENTS.md](../AGENTS.md) for the ten replica requirements and the review process. Use the same file as context in tools that do not load it automatically. The [roadmap](roadmap.md) lists compatibility requirements and open work.

To enable the local branch push check in a clone without existing custom hooks, run `git config --local core.hooksPath .githooks`. If you already use a hook manager, integrate the check there and preserve your current hooks. The hook expects a clean checkout of the branch tip and runs the default maintenance check. It ignores tag pushes and deletions. Remove a local override you added with `git config --local --unset core.hooksPath`.

Repository instructions and local hooks can be bypassed. For centrally enforced merges, have a trusted runner report a required check against the exact commit and apply a repository ruleset to the target branch. Restrict bypasses and require review of changes to the checks themselves. This repository does not provision that infrastructure.
