# Projection Kit reference

[Quick start](../README.md) · [Multiple sources](multiple-sources.md) · [Configuration](configuration.md) · [Operations](operations.md)

## Choosing imports

The root exposes ten names. Use named imports from the owning module for advanced features. Public modules now declare their exports with `__all__`. Wildcard imports can lose incidental helpers and third-party names. Existing named imports of the five HTTP envelopes still work through `projection_kit.api`. New clients should import them from `projection_kit.wire`.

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

Workspace clients use [`projection_kit.workspace`](workspace.md#subscribe-from-a-workspace) and [`projection_kit.query`](../src/projection_kit/query.py). Servers use [`projection_kit.api`](#one-http-contract). These imports keep optional HTTP dependencies out of the base install.

For [shared configuration](configuration.md#configure-multiple-datasets), use `DatasetPlan` and `DatasetSettings` from `projection_kit.plans` with application-supplied values. The optional `projection_kit.environment` module provides `ProjectionPlan` for environment or YAML loading and `EnvironmentSettings` for one writer.

### Migrating existing imports

**Dataset plans.** Existing imports from `projection_kit.environment` still work. `ProjectionPlan` inherits the same validation as `DatasetPlan`. The workspace accepts either, and resolving constructor annotations requires only the client extra. The ten root imports are unchanged.

**Breaking change in 0.4.0.** The package root now exposes only the ten names above. The wildcard set is unchanged. Move explicit imports of the following 28 names to their defining modules before upgrading. These paths already work on 0.3.3, so migrate callers first. If necessary, roll back to the previous wheel while keeping the new imports. This cleanup changes no wire or database schema.

For example, replace a root import of `Replica` with `from projection_kit.replica import Replica`. No dynamic fallback resolves retired names.

[RequestSource](multiple-sources.md#reuse-an-existing-sdk) lives in `projection_kit.polling`. It is an optional adapter for an existing typed client.

| Import from | Names | When needed |
| --- | --- | --- |
| `projection_kit.polling` | `PollSettings`, `Poller`, `Source`, `SnapshotPoller`, `SnapshotSource` | Tune polling or control scans directly |
| `projection_kit.ingestion` | `ChangeFeed`, `ChangeSource`, `Revision` | Read committed revisions |
| `projection_kit.registry` | `ProjectionRegistry` | Run several polling jobs |
| `projection_kit.engine` | `Engine`, `SnapshotProjection` | Manage the engine directly or require snapshot support |
| `projection_kit.journal` | `Journal` | Manage a SQLite journal directly |
| `projection_kit.storage` | `Storage` | Supply a storage adapter |
| `projection_kit.replica` | `Replica` | Apply frames manually |
| `projection_kit.models` | `Snapshot`, `Change`, `Chunk`, `Cursor`, `Frame`, `Resume`, `Contracts` | Supply a full snapshot or handle low-level synchronization contracts |
| `projection_kit.errors` | `PaginationError`, `ReplayError`, `RevisionConflict`, `StorageError`, `TransientSourceError`, `WorkspaceUnavailable`, `WriterUnavailable` | Handle specific failures |

## Frozen import surface

During stabilization the ten root imports above and the following module exports are fixed. Keep existing call signatures and wire shapes compatible. The installed-wheel tests compare each public module with this list. A deliberate change needs a separate compatibility review and migration notes.

| Module under `projection_kit` | Supported names |
| --- | --- |
| `adapters` | `ModelAdapter` |
| `api` | `Authorize`, `Channel`, `ErrorEnvelope`, `Identify`, `ProjectedError`, `ProjectedResponse`, `RequestEnvelope`, `ResponseEnvelope`, `channel`, `create_app`, `create_multiplex_app` |
| `backend` | `SQLite`, `Server`, `Settings`, `open_projection` |
| `catalog` | `Catalog`, `FilterField`, `Kind`, `LocalIndex`, `Operator` |
| `client` | `ReplicaGroup`, `destination` |
| `destinations` | `Destination`, `deliver` |
| `documents` | `DocumentRepository`, `Mutation`, `PruneResult`, `RetentionPolicy`, `WriteReceipt`, `WriteRequest` |
| `emissions` | `Emission`, `EmissionDestination`, `EmissionStatus`, `PostgreSQLDelivery`, `Publish` |
| `engine` | `Checkpoint`, `Engine`, `Projection`, `SnapshotProjection` |
| `environment` | `DatasetSettings`, `EnvironmentSettings`, `ProjectionPlan` |
| `errors` | `PaginationError`, `ProjectionError`, `ReplayError`, `RevisionConflict`, `StorageError`, `TransientSourceError`, `WorkspaceUnavailable`, `WriterUnavailable` |
| `ingestion` | `ChangeFeed`, `ChangeSource`, `Revision` |
| `inventory` | `DatabaseSource`, `InventoryColumns`, `reserve_revisions`, `revision_counters` |
| `journal` | `Journal` |
| `models` | `Change`, `Chunk`, `Contract`, `Contracts`, `Cursor`, `Frame`, `Observation`, `Page`, `Resume`, `Row`, `Scope`, `Snapshot` |
| `observability` | `AuditEvent`, `AuditSink`, `JsonFormatter`, `RequestContext`, `Telemetry`, `configure_logging`, `current_request`, `reporting`, `telemetry` |
| `outbox` | `Outbox` |
| `plans` | `DatasetPlan`, `DatasetSettings` |
| `polling` | `PollSettings`, `Poller`, `PollingJob`, `RequestSource`, `RetryDelay`, `SnapshotPoller`, `SnapshotSource`, `Source`, `run_polling` |
| `postgresql` | `PostgreSQLDestination` |
| `query` | `Group`, `PagePosition`, `Predicate`, `View`, `compile_view`, `configure_indexes`, `explain`, `read` |
| `registry` | `ProjectionRegistry` |
| `replica` | `Replica` |
| `sql` | `SqlProjection`, `database`, `install`, `writer` |
| `storage` | `Storage` |
| `timing` | `StreamSettings` |
| `windows` | `Phase`, `Progress`, `WindowPage`, `WindowPoller`, `WindowSource` |
| `wire` | `ErrorEnvelope`, `MultiRequest`, `ProjectedError`, `ProjectedResponse`, `RequestEnvelope`, `ResponseEnvelope`, `Selection` |
| `workspace` | `LocalRepository`, `ProjectionClient`, `WorkspaceIdentity` |
| `write_api` | `Writer`, `add_ingestion` |

The [model adapter and destination interfaces](models-and-adapters.md) are opt-in additions. Existing imports, signatures and sync messages are unchanged. A PostgreSQL mirror requires its own table and checkpoint installation.

## Read projection progress

Use `projection.head` for the latest published sequence and `projection.watermark` for source progress. For manual commits, `mark` must be a nondecreasing integer from 0 through `2**63 - 1` on SQLite, PostgreSQL and MySQL. Omit it to keep the current watermark. Invalid checkpoints reject the entire batch. A source edit can advance the watermark without changing a visible row. To resume a reader, send its own last committed signed receipt. The global head cannot prove that a reader applied any rows.

The replay buffer is internal. Callers that previously inspected `engine.ring.head` should use the read-only `engine.head`. The package no longer exports `Ring`. Use `catchup` or `watch` for scoped reads.

## Poll a source with durable page cursors

Use `projection_kit.windows.WindowPoller` when a source needs a created-time backfill, updated-time catch-up and periodic verification of missing records. Keep the ordinary `Poller` for complete observations with a single engine watermark.

```python
from projection_kit.windows import WindowPoller

job = WindowPoller(adapter, saved_progress, overlap_seconds=5, reconcile_seconds=86400)
await job.scan()  # One cycle. Use await job.run() for continuous polling.
```

For a service lifespan, enter `async with job.running(retry_delay=adapter.retry_delay)` after opening the source and writer. Omit the callback for the default retry policy. The first page runs in the background. Gate reads on `job.progress.phase == Phase.LIVE`. An unexpectedly cancelled fetch raises a grouped `ProjectionError` in the host. Exiting the context stops and joins the worker before the source closes. A managed incremental `Poller` still completes its first scan before entry.

The adapter implements [WindowSource](../src/projection_kit/windows.py). Initialize a new inventory with `Progress(phase=Phase.BACKFILL, watermark=datetime.now(UTC))`. Reload that inventory's validated progress on restart. Commit rows and any supplied progress in one transaction. A missing progress argument leaves the stored checkpoint unchanged. Apply overlapping pages idempotently.

Use `scan()` for a paced page plus any due reconciliation work. For manual scheduling, `step()` reads one page and `reconcile_step()` performs one due inventory fetch or point lookup. On a single poller, all three methods take turns under one lock and share the same minimum request interval. For a new live window, an explicit cutoff at or before the watermark returns immediately without consuming a request or delaying the next window. Calling `step()` without a cutoff samples UTC after the wait. A sweep never moves the start of a live window. If a sweep fails, the next scan can retry that step at the request interval after the configured error backoff. A due live window still runs first. A failed verification keeps the candidate pending. A restored continuation keeps its stored bounds and starts a new local timing interval on its first request.

Supply timezone-aware cutoffs. The poller converts them and restored progress to UTC before comparing bounds or subtracting overlap. A five-second overlap always spans five elapsed seconds, including during daylight saving transitions. Overlap stops at the earliest representable UTC datetime. A naive cutoff raises `ValueError` before any fetch.

The initial scan has only an upper bound. Subsequent scans use both bounds. The checkpoint pins both bounds across pages. After a restart, a changed overlap applies to the next window. Older checkpoints without a lower bound use the configured overlap, so retain the previous setting through the first resumed window. A sweep has neither bound and tracks a set of local keys in memory. It interleaves one inventory page or one point verification with each live scan. Only the adapter can confirm removal. A restart discards the in-memory sweep and schedules another after the configured interval.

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
| Publish to SQLite, query a replica or use wire models | Omit brackets | `open_projection`, `query.read`, `wire` |
| Subscribe to a host | `[client]` | `workspace.ProjectionClient` |
| Serve channels with FastAPI and Uvicorn | `[http]` | `api.create_multiplex_app` |
| Use a PostgreSQL or MySQL writer | `[postgresql]` or `[mysql]` | `sql` |
| Serve HTTP with both SQL drivers | `[server]` | `api`, `sql` |
| Read or write a SQLite inventory | `[documents]` | `inventory`, `documents.DocumentRepository` |
| Expose document writes over HTTP | `[http,documents]` | `write_api.add_ingestion` |
| Load environment or YAML settings | `[settings]` | `environment` |
| Export metrics and traces | `[telemetry]` | `observability.reporting` |

Entry points are relative to `projection_kit`. Combine extras as needed. For example, `[http,postgresql]` serves channels without installing the MySQL driver.

## Python workspace

Use [ProjectionClient](workspace.md#subscribe-from-a-workspace) to subscribe once and pass the resulting typed repository to authorized consumers. The host owns DTOs and presentation.

## Generated reference

With the [example service](getting-started.md#run-two-processes) running, open [Swagger UI](http://127.0.0.1:8000/docs) to explore requests or [ReDoc](http://127.0.0.1:8000/redoc) to browse schemas. FastAPI builds both from [OpenAPI JSON](http://127.0.0.1:8000/openapi.json) for the channels and Pydantic models registered on **that host**. The HTML pages load external browser assets by default. The raw schema works without those assets. Use the authenticated curl command below with `live=false` for a finite stream. Inspect live delivery with the workspace client.

For Python signatures and parameter help, run `python -m pydoc projection_kit.workspace.ProjectionClient.subscribe` with the client extra installed. To generate local HTML, run `python -m pydoc -w projection_kit.workspace` in a writable directory. Editor hovers use the same docstrings. This repository uses Markdown for workflows and has no Sphinx build. Sphinx autodoc can import Python docstrings in a separate documentation site.

## One HTTP contract

Import envelopes from `projection_kit.wire` with the base package. For example, use `from projection_kit.wire import ResponseEnvelope`. Hosts use `projection_kit.api`, which also re-exports the envelopes.

Applications provide a Pydantic query Q, projected value T and an async authorization function that maps a host-verified principal and query to an authorized Scope or None. The [HTTP adapter](../src/projection_kit/api.py) specializes the concrete OpenAPI models. The only projection route is POST /v1/sync. Use [create_multiplex_app](multiple-sources.md#one-connection-for-multiple-projections) to synchronize several projections over one SSE response with independent receipts. Writes enter through the trusted poller or engine.commit. No caller may submit reader grants through HTTP.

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

Use a streaming POST client, such as fetch, that can carry an authorization header. For the named demo channel, parse each projection data line with `ProjectedResponse[Ticket].model_validate_json` from `projection_kit.wire`. Flat `create_app` requests use `ResponseEnvelope[Ticket]`. Pass replica.apply(message.data, resume=message.resume). Send replica.resume on reconnect. The receipt is signed over the sequence and scope binding. The client must persist it with the corresponding rows.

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
The [Checkpoint](../src/projection_kit/engine.py) returned by this method binds the reader cursor,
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
4. The shared [batch planner](../src/projection_kit/batch.py) skips duplicates, rejects equal-revision conflicts and retains newer revisions even when the projected row is unchanged. Only visible changes enter history. For B observations and K distinct keys, grouping takes expected O(B) time and O(B) worst-case temporary space. Current-row lookups use groups of 500 keys, so the database handles ceil(K / 500) lookup statements inside the transaction. A normal batch mutates D current rows, V log entries and at most one metadata row, plus expired log deletions. Physical WAL and billed I/O depend on the database.
5. A completed single-page poll advances in memory and persists progress at most once per checkpoint interval by default, after the initial checkpoint. Multi-page windows checkpoint on completion. A crash can reread overlap without creating duplicate visible events. Use checkpoint_ms=0 for every window.


## Where responsibilities live

Supply concrete Pydantic subclasses for query, response, row and document types. Registration rejects bare `BaseModel` before the first request or inventory read.

Applications define source mapping, permissions and views. The engine owns ordering and delivery. A subscriber resumes from its last committed receipt and reads local data through the same interface whichever path the engine takes.

```mermaid
flowchart TD
    A["Application supplies a record"] --> B["Validate and save it"]
    B --> C["Publish the committed change"]
    C --> D["Send to connected readers"]
    C --> E["Keep recent changes for replay"]
    C --> F["Update cached summaries"]
    E --> G["Reconnect a workspace"]
    F --> G
    D --> H["Save local records and progress"]
    G --> H
    H --> I["Read or watch local records"]
```

A first connection or incompatible grant requires a fresh authorized snapshot. Denied access stops delivery. Live readers queue sequence numbers and can reuse a plan when their visibility, interval and positions match. The ring stores the changes once. A slow reader can fall back to replay without blocking other readers.

| Component | Responsibility |
| --- | --- |
| [Writer setup](../src/projection_kit/backend.py) | Validate storage choices and open one owner. [Environment settings](../src/projection_kit/environment.py) add optional sources only on construction. [Defaults](../src/projection_kit/_defaults.py) supply shared values and limits. |
| [Registry](../src/projection_kit/registry.py) | Manage polling jobs together. [Window polling](../src/projection_kit/windows.py) tracks backfill, catch-up and reconciliation. |
| [Source inventory](../src/projection_kit/inventory.py) | Read ordered database changes. [Documents](../src/projection_kit/documents.py) own mutations and receipts. [Write API](../src/projection_kit/write_api.py) binds host authorization to ingestion. |
| [ChangeFeed](../src/projection_kit/ingestion.py) | Read [committed inventory](ingestion.md), transform bounded pages, and checkpoint through the same engine. |
| [Source and Poller](../src/projection_kit/polling.py) | Pace before choosing a cutoff, freeze window bounds across pages and restart failed windows with overlap. |
| [Contracts](../src/projection_kit/models.py) | Pydantic DTOs for observations, rows, changes, scopes, cursors and frames. Generate a schema with Frame[Build].model_json_schema(). |
| [Publication and routing](../src/projection_kit/engine.py) | Route the union of old and new topic memberships. Coalesce multiple edits into the final visible row or a removal. |
| [Storage contract](../src/projection_kit/storage.py) | Define journal operations and local file ownership. [History](../src/projection_kit/_sync/history.py) checks generation, payload and sequence continuity for both journal implementations. |
| [Typed identity](../src/projection_kit/_sync/identity.py) | Compare nested field types and normalize unordered containers for stable identities. |
| [SQLite journal](../src/projection_kit/journal.py) | Atomically persist the current projection, deletion revisions, visible log entries and scan progress. |
| [Batch planner](../src/projection_kit/batch.py) | Share revision checks, deduplication and stored leaf computation across journals. |
| [SQL owner](../src/projection_kit/sql.py) | Hold the writer lease, persist batches and read durable history for PostgreSQL and MySQL. |
| [Shared synchronization](../src/projection_kit/_sync/) | Define visibility, receipt signing, record fingerprints and Merkle operations independently of engine and transport. |
| [Engine replay ring](../src/projection_kit/engine.py) | Keep one bounded copy of recent changes per owner. Validate absolute sequence tags on lookup. |
| [Checkpoint metadata](../src/projection_kit/_recovery/metadata.py) | Journals maintain per-prefix change sequences with each committed batch. Watermark-only writes leave them untouched. [Recovery](../src/projection_kit/_recovery/checkpoint.py) uses an optional storage protocol to restore scoped summaries. |
| [Recovery indexes](../src/projection_kit/_recovery/index.py) | Maintain scoped server trees using fingerprint and Merkle functions. Persist checkpoints separately from the replica index. |
| [Repair stream](../src/projection_kit/_recovery/stream.py) | Coordinate offers, replies and patches when replay expires. The [snapshot bootstrap](../src/projection_kit/_recovery/bootstrap.py) seeds a scoped index from the stream. |
| [Wire models](../src/projection_kit/wire.py) | Describe envelopes and channel selections. The [catalog](../src/projection_kit/catalog.py) describes allowed filters. |
| [Stream timing](../src/projection_kit/timing.py) | Validate heartbeat and repair timeouts. [Multiplexing](../src/projection_kit/multiplex.py) bounds pending work per channel. |
| [HTTP and SSE](../src/projection_kit/api.py) | Bind contracts, refresh grants after dequeue and retry each channel independently. |
| [Delivery plan](../src/projection_kit/_recovery/delivery.py) | Choose replay, repair or replacement. Advance the cursor after the transport sends a complete frame or patch. |
| [SSE encoder](../src/projection_kit/_sse.py) | Encode authorized messages and share eligible row bodies while keeping receipts specific to each reader. |
| [Replica group](../src/projection_kit/client.py) | Validate request and channel identity, pair repair offers with patches and report committed cursors. |
| [Python workspace](../src/projection_kit/workspace.py) | Own the stream and expose committed reads through the [local query compiler](../src/projection_kit/query.py). |
| [Replica](../src/projection_kit/replica.py) | Commit local rows and cursor together. Reject replay gaps and ignore duplicate intervals. |
| [Local index](../src/projection_kit/_recovery/replica_index.py) | Maintain and audit committed SQLite summaries for replica repair. |
| [Observability](../src/projection_kit/observability/) | Record operations through host providers and deliver structured audit events. [Errors](../src/projection_kit/errors.py) define the exceptions callers handle. |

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

Organize tests by the behavior they exercise. Use [contracts](../tests/contracts/) for type and import guarantees, [ingestion](../tests/ingestion/) for adapters, [publication](../tests/publication/) for owner behavior and [storage](../tests/storage/) for persistence. Follow a change through [transport](../tests/transport/), [recovery](../tests/recovery/) and [workspace](../tests/workspace/). [Observability](../tests/observability/) and [documentation](../tests/documentation/) have dedicated checks. Shared host fixtures and independent reference implementations live in [support](../tests/support/).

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
