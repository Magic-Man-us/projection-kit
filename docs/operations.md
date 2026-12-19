# Operating a projection

See [configuration and credentials](configuration.md) for optional environment settings, source precedence and custom credential sources. The JSON example below reads a single application variable.

Start with the [embedded example](../README.md#embed-a-projection) for the Build model and the [extras table](reference.md#choosing-an-installation) for installation options.

## Choose how to ingest changes

For an incremental source, use `async with open_projection(Build, settings, source=Builds()) as engine`. The first scan finishes before readers can subscribe. If it fails, startup raises and releases storage. Subsequent scans use the existing poller with a one-second interval and five seconds of overlap. Exiting the block stops the poller before releasing the writer.

If a background poller is cancelled before its first scan or an upstream request is cancelled independently of shutdown, the managed polling context raises an exception group containing `ProjectionError`. A registry records the failure under the job name in `registry.failures` and keeps other jobs running. Include that mapping in host readiness checks. The registry records interruptions that precede shutdown even when the host exits before the worker callback runs. A handled polling failure leaves the host’s cancellation count unchanged. Normal context shutdown and joint cancellation of the host and its workers leave the failure mapping unchanged.

Omit `source` if the application already owns a durable ingestion workflow. Call `await engine.commit(batch, mark)` after each source transaction. For managed timing, import `PollSettings` from `projection_kit.configuration.writer` and pass `Settings(backend=backend, polling=PollSettings(interval=2.0, overlap_ms=5000, checkpoint_ms=60000))`. The interval is the minimum spacing in seconds between requests, including pages. For full snapshots use [SnapshotPoller](../src/projection_kit/ingestion/polling.py). For durable source revisions use the [committed feed](ingestion.md). Never start two pollers for the same partition.

## Close local stores

Use `open_projection` for managed polling and writer ownership. On exit it retires the writer and wakes live readers. An interrupted reader gets `WriterUnavailable` and can reconnect to the next owner with its last committed cursor. Stop consuming the old handle when the context ends.

For direct SQLite use, both stores accept a string or a filesystem path. A context closes the connection even when consumer code raises. Each successful operation has already committed independently.

```python
from pathlib import Path
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal

with Journal(Build, Path("builds.db")) as journal, Replica(Build, Path("view.db")) as local:
    engine = Engine(journal)
    local.apply(engine.sync(scope, local.cursor))
    selected = local.get("42")
```

The [ticket example](../examples/tickets.py) shows a complete local replay. Direct callers own writer exclusivity and should close live streams before closing their journal. Existing explicit `close()` calls still work.

## Upgrade existing storage

Before upgrading, stop writes and close the workspace. Save the previous wheel, model definitions, settings and deployment revision. Use SQLite’s backup API for each journal and replica, including the committed receipt in the replica file. Copying a live database file alone can omit changes in its WAL. For hosted databases use a consistent backup of the entire partition, including history, counters and receipts. Test restoration in an isolated location.

**Version 0.6.0 can reopen complete 0.5.2 schemas.** SQLite initializes empty files. For a new PostgreSQL or MySQL installation, use `await install(db)` from `projection_kit.storage.server` or the [managed writer](#configure-storage) with `initialize=True`. An incomplete journal or replica schema raises `StorageError`. The kit no longer adds missing columns or backfills older data on startup.

| What you have | How to proceed |
| --- | --- |
| Complete 0.5.2 journal or replica | Reopen a backup copy first. Verify the stored rows and replay, then switch the application. |
| Older or incomplete journal | Migrate a copy offline, including the history checksums, leaf fingerprints and repair metadata. If you can replay the authoritative source, you can instead build a fresh journal in a separate SQLite file, SQL database or schema. Changing only the partition does not replace shared tables. |
| Older or incomplete workspace | Use a new private directory and let the publisher send a fresh authorized snapshot. Retain the previous files for rollback. |
| PostgreSQL outbound bridge | [Drain pending deliveries](models-and-adapters.md#upgrade-a-postgresql-sender) with the existing sender before replacing its queue. |

Check [document write receipts](workspace.md#write-a-batch) and [saved window cursors](ingestion.md#resume-a-paged-window) if your application uses those features.

## Upgrade and roll back a model

[Back up the stores](#upgrade-existing-storage) before changing a model. Open **copies** with the new models. Read the entire journal and every local row, compare keys and values with the old models, then exercise replay from the saved receipt. Opening a database alone does not validate every row.

| Change | What to do |
| --- | --- |
| Added field with a default | Continue if decoding the old rows produces the intended default and replay still agrees with a fresh view. Backfill or rebuild if stored query paths or fingerprints need the new representation. |
| Renamed required field | Migrate with an explicit mapping or rebuild from the source. Check serialized field names, filters and indexes before switching. |
| Changed field type | Check for coercion and precision loss. For incompatible values, migrate with a reviewed conversion or rebuild. |
| New reader, tenant, grants or policy | Stop serving the previous repository immediately. Use a separate workspace identity or clear the old replica before installing the new authorized snapshot. Never reuse the previous receipt for the new scope. |

If validation fails, discard the test copies and reopen the untouched originals with the previous application and models. If the new version has accepted writes, pause producers and reconcile those writes before restoring a backup. Restore journal data and progress together. Rebuild local replicas from the authorized source when their receipts no longer match. Never restore access that has since been revoked.

The [upgrade test](../tests/transport/test_server.py) exercises the ticket fixture, defaulted fields, incompatible reads, rollback and a scope change.

## Configure storage

Pass [Settings](../src/projection_kit/configuration/writer.py) to [open_projection](../src/projection_kit/publication/backend.py). Select a backend in configuration. Use one long-lived instance per source partition. Only its owner should start the upstream poller.

```python
import os
from projection_kit import Settings, open_projection

settings = Settings.model_validate_json(os.environ["PROJECTION_CONFIG"])
# Inside your async application lifespan
async with open_projection(Build, settings, wait=True) as engine:
    await engine.commit(observations)
    async for frame in engine.catchup(scope, replica.cursor):
        replica.apply(frame)
```

Example values for PROJECTION_CONFIG are shown below. Supply credentials from your deployment's secret store. Treat connection URLs as secrets.

```json
{"backend":{"kind":"sqlite","path":"builds.db"},"chunk_size":100}
```

```json
{"backend":{"kind":"postgresql","url":"postgresql+psycopg://user:password@host:5432/app","partition":"prod","ca_file":"/run/certs/ca.pem"}}
```

```json
{"backend":{"kind":"mysql","url":"mysql+asyncmy://user:password@host:3306/app","partition":"prod","ca_file":"/run/certs/ca.pem"}}
```

**RDS deployment.** Select the actual engine and direct writer endpoint. Use the appropriate CA bundle for certificate and hostname verification. The SQL adapter relies on session ownership, transaction isolation and lock functions. Avoid transaction-pooling proxies. Verify CA trust, lock permissions, reconnect behavior and database failover on a staging instance. Tests use local database processes and do not establish managed-service failover behavior.

The managed writer checks the row model before creating files, waiting for a lock or initializing SQL tables. Supply a concrete Pydantic model, even for an empty projection.

For a new SQL store, run `open_projection` with `initialize=True` once before launching competing workers, then use the default `False`. Budget up to `snapshot_limit + 2` SQL connections per owner. One session holds the writer lease. Journal replay, inventory reads and checkpoint work share one separate connection slot. Up to `snapshot_limit` snapshots can run alongside them. Set wait=True on a standby. On writer loss, stop the old poller and streams, exit the context and reacquire a new owner. A new owner advances the epoch and resumes from the durable watermark. The service supervisor must route readers to the active instance. Do not delete a SQLite .owner file while in use.

On clean shutdown the writer retires and releases its session lock before closing the database connection. If the connection drops unexpectedly, a standby with `wait=True` waits for the database to detect the disconnect and release the lock.

PostgreSQL and MySQL check the durable partition epoch and head before serving ring replay, a warm checkpoint, a shared snapshot join or an idle heartbeat. Requests queued before a check can share its result. Checks use the isolated reader slot. The heartbeat interval therefore affects idle SQL traffic and how soon a quiet stream can discover a takeover. These reads detect a replacement owner once its new epoch is committed. They cannot detect a disconnected session from unchanged partition data alone. A mismatch retires the old writer, wakes subscribers and stops further publication. A snapshot already in flight represents its pinned head.

A paused stream can still deliver a previously committed update before the next ownership check detects takeover. For example, if the replacement commits sequence 3 while sequence 2 is queued, the reader can still apply 2. On `WriterUnavailable`, reconnect to the active owner with the last cursor committed locally. In this example replay resumes at 3 if the journal still covers the cursor.

On PostgreSQL and MySQL, overlapping requests on one writer with the same tenant, policy version, topic set and observed head share a consistent temporary file. This applies even with JSON sharing disabled. The SQL transaction ends before the first chunk is delivered. Each reader advances independently. The last reader cancels an unfinished build and waits for active file reads, writes and flushes before closing the file. A different head or grant needs a separate build.

During shutdown, the kit waits for pending snapshot file operations and repair workers before releasing their inputs, including when `asyncio.run()` cancels all remaining tasks.

Budget up to `(snapshot_limit + 1) × snapshot_bytes` of temporary file contents per writer, plus filesystem overhead. The extra slot lets another view start past a paused transfer even with one database slot. Once all files are occupied, new views queue. The default file limit is 256 MiB including delimiters. Exceeding it fails the build before delivery. Increase `Server.snapshot_bytes` or narrow the authorized view. Smaller chunks bound per-page memory without reducing total size.

If a channel producer or its grant refresh is independently cancelled, the stream reports `internal_error` for that channel and drops its unsent frame. Other subscriptions continue. If cleanup fails after retirement, the server logs `channel.cleanup_failed` locally. The workspace receives only one terminal error for that channel, even if the producer stops while the sender is handling its final delivery. Cancelling the sender still stops the whole stream.

If the initial authorization future is independently cancelled, the request returns HTTP 500 with the standard JSON `internal_error` envelope before any frames are sent. When host callbacks raise an HTTP exception before streaming, the JSON error envelope keeps application headers such as `Retry-After` and `WWW-Authenticate`. The kit supplies its own body headers and `Cache-Control: no-store`. The host still owns retry policy.

`StreamSettings.send_timeout` bounds each blocked ASGI write, including headers, to 30 seconds by default. A stalled socket loses its own stream. A slow reader still making progress may keep a file open. Host connection limits and proxy buffering still matter. This timer is independent of the workspace readiness deadline. Keep one multiplexed connection per workspace and persist each authorized SQLite file for replay.

### Verify retained changes during replay

SQLite, PostgreSQL and MySQL store a 32-byte SHA-256 checksum with each new
journal entry in the same transaction. It covers the journal generation and
the exact UTF-8 change JSON, including its sequence, topics and before and
after values. The separate canonical leaf fingerprint compares equivalent
rows across adapters. A journal checksum protects the bytes actually written.

Before filtering changes for a reader, replay validates the entire requested
interval. A missing or mismatched checksum discards the interval and triggers
the existing recovery path. Ring delivery and retention limits stay unchanged.

The current history schema includes a nullable `checksum_v1` column. If an
older entry has no checksum, replay across it may require an authorized
snapshot. If the column itself is missing, follow the [storage upgrade
procedure](#upgrade-existing-storage) before starting the writer.

**Trust boundary** A writer able to replace both the payload and checksum can
rewrite history. Detecting a substituted history or a restored older database
requires a trusted reference outside that database. A hash chain kept beside
the journal cannot provide that guarantee by itself. Independent checksums
allow any retained suffix to be verified after pruning.

## PostgreSQL topic filtering

When most readers see a small fraction of a large partition, check the snapshot query with `EXPLAIN (ANALYZE, BUFFERS)` on representative data. PostgreSQL can use a GIN expression index with the kit's `?|` topic predicate. An example for a disposable database follows.

```sql
CREATE INDEX pk_row_topics ON pk_rows USING gin ((payload::jsonb -> 'topics'))
WHERE payload IS NOT NULL;
```

The host owns this optional migration. Evaluate index space, write cost, JSONB conversion and existing indexes before adopting it. The kit never adds it automatically. A wide view may still favor a sequential scan. See [the local comparison](performance.md#scoped-workspace-startup).

## Extending the engine

Supply a concrete Pydantic model to Journal and Replica. [Source[T]](../src/projection_kit/contracts/sources.py) defines the async fetch boundary. [Storage[T]](../src/projection_kit/storage/base.py) defines the synchronous transaction and replay boundary. An adapter can satisfy either protocol structurally without inheriting from a framework class. Keep the same model for the life of a journal and migrate stored JSON before making incompatible schema changes.

For runtime catalogs, pass the class returned by pydantic.create_model and parse incoming JSON with engine.contracts.page.model_validate_json. For a heterogeneous stream, wrap a discriminated union in one stable model. This preserves variant fields across storage and replay.

```python
from typing import Literal

from pydantic import BaseModel, Field


class BuildStarted(BaseModel):
    kind: Literal["build"]
    number: int


class Released(BaseModel):
    kind: Literal["release"]
    tag: str


class Activity(BaseModel):
    event: BuildStarted | Released = Field(discriminator="kind")
```

Use Journal(Activity) for both variants. [Contract tests](../tests/contracts/test_contracts.py) exercise both patterns. Payloads must round-trip through their declared JSON model. Serialization that drops subtype fields fails before commit.

## Integration rules

- Give each source partition its own journal and one engine on one event loop. Use await engine.commit for portable writes. Engine.apply is the synchronous SQLite entry point. Never use two live engines against the same journal. Reopen the engine after a failure between commit and publication.
- Implement Source.fetch with UTC millisecond bounds [since, until), stable pagination and full projected rows. The initial watermark is zero. Use a monotonically increasing per-key revision. Resolve conflicting versions upstream. Explicit observations with row=None preserve tombstones. An absent record in a partial scan cannot imply deletion.
- Keep upstream credentials, HTTP rate policies, partial field merges, source-specific backfill and reconciliation in the adapter. The poller retries connection errors and timeouts. It checkpoints the completed window and can repeat earlier pages after a crash.
- Construct Scope from trusted grants. Matching any topic grants the entire row including topic labels. Use public routing labels and project out sensitive fields before ingestion. A binding hash detects stale scope reuse and provides no authentication. Enforce identity at the HTTP boundary and protect resume tokens there.
- For internal delivery wrap engine.watch(scope, local.cursor) in contextlib.aclosing. Use the signed API envelopes over HTTP. On disconnect resume from the committed cursor. Cancel the old stream and purge obsolete state on account or permission changes. Accept replacement snapshots only from the active authorized stream.
- A start of None means replace the subscription. Otherwise the interval is (start, through.seq]. A quiet interval can advance progress with no rows. A history miss rebuilds the scope. This is state synchronization, so intermediate transitions may be collapsed.

## Operating limits

Journal positions, source revisions and watermarks fit signed 64-bit storage. The maximum is `9,223,372,036,854,775,807`. Values above this fail validation before a database write. A source revision identifies an edit to one key. A sequence identifies a committed position in the journal.

Ring append and positional lookup cost O(1). Replaying K entries costs O(K). Live routing visits topic postings and unique recipients. Each active reader buffers at most one ring capacity of sequence hints before switching to replay. A slow reader cannot block the writer on network I/O. The default ring retains 1,024 changes and the journal retains 20,000. At 20 visible edits/s these cover about 51 seconds and 16 minutes 40 seconds respectively.

SQLite runs synchronous work on the owner loop. The direct Engine.sync method returns a full frame. Use catchup or watch for chunked snapshots. Large SQL replay ranges can occupy memory up to the retention limit. Topic filtering during bootstrap can scan a partition. Tombstones retain revisions indefinitely to prevent stale resurrection. Define an upstream-safe retention policy before removing them.
