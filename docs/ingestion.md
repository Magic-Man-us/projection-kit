# From committed records to live views

Choose how changes enter the publisher. The same [workspace subscription](getting-started.md#subscribe-from-python) works with each source.

| What you have | How to publish |
| --- | --- |
| Typed documents or authenticated HTTP writes | [Document repository and ingestion route](workspace.md#configure-the-hosted-service) |
| An API that returns complete rows in time windows | [Managed polling](../README.md#embed-a-projection) with `source=` |
| A job that already produces validated observations | `await engine.commit(batch, mark)` |
| A database with partial updates or independent writers | `ChangeFeed` with a dedicated projection partition |

Use one position convention per partition. Never mix a timestamp poller and an inventory revision feed on the same watermark.

```mermaid
flowchart TD
    A["Fetch changes"] --> B{"Store a source copy?"}
    B -->|Yes| C[("Commit source and scan position")]
    B -->|No| E
    C --> D["Read changes since the last scan"]
    R["Restart or external scan"] --> D
    D --> E["Validate and build public rows"]
    E --> F[("Commit rows, history and checkpoint")]
    F -->|Visible change| G["Save for replay and notify allowed readers"]
    F -->|Same view| H["Skip notification"]
    style C fill:#232c54,color:#fff,stroke:#a5b4fc
    style F fill:#123d37,color:#fff,stroke:#5eead4
    style G fill:#12294c,color:#fff,stroke:#93c5fd
```

## Resume a paged window

`ProjectionRegistry` accepts built-in `Poller`, `SnapshotPoller` and `ChangeFeed` instances. Customize the source adapter, leaving request spacing and scan scheduling to the poller. For a separate task, `run_polling(scan)` yields between successful calls and handles transient failures. The callback must implement its own request spacing.

For a timestamp source that saves page cursors, use `WindowPoller` and `Progress` from `projection_kit.ingestion.windows`. Save each supplied progress record in the same transaction as its rows. If `persist` receives `None` for progress, keep the previous checkpoint. Use [PollSettings](configuration.md#reuse-one-polling-policy) to set the overlap for new windows.

| Saved state | Required bounds |
| --- | --- |
| Backfill page with a cursor | Save the original cutoff as both `watermark` and `until`. Omit `since`. |
| Catch-up or live page with a cursor | Save the original `since` and `until` alongside the cursor. The bounds must satisfy `since <= watermark < until`. |
| Between windows | Keep the phase and completed watermark. Omit `cursor`, `since` and `until`. |

Version 0.6.0 rejects a continued update window with a missing `since`. If an earlier checkpoint lacks this value, restore the original bound from the source request or restart the window from its last completed watermark with idempotent page writes. A changed overlap setting applies only when starting a new window.

## Supported numeric ranges

The limits apply to numbers in the serialized JSON, including nested arrays and objects. Quoted numeric identifiers remain strings. Booleans retain their JSON type.

| Boundary | Supported values |
| --- | --- |
| Projected rows, replicas and local numeric filters | Integers from `-9223372036854775808` through `9223372036854775807` inclusive and finite binary64 floats |
| `DocumentRepository` and HTTP document writes on every backend | The same integer range and finite floats with `abs(value) < 1e16` |
| Portable v1 repair fingerprint | Finite numbers with `abs(value) <= 9007199254740991`. Larger supported values use ordinary synchronization. |
| [Journal and source positions](reference.md#read-projection-progress) | Nonnegative signed 64-bit integers. Source revisions start at one. |

SQLite extracts oversized JSON integers as floating-point values, so distinct keys can sort as ties. MySQL can round large JSON integers. Python encodes floats starting at magnitude `1e16` with a positive exponent, which PostgreSQL JSONB can expand to an integer. The document limit keeps the contract portable across databases. Exact identifiers beyond these ranges and exact decimal quantities should use a string representation in the model. String sorting is lexicographic.

An out-of-range document rejects the whole batch before reserving revisions or recording the request ID. HTTP ingestion returns 422. Correct the value and retry with the same request ID. A rejected publication or replica installation keeps the previous rows and progress. An external inventory writer must validate its own native JSON before the database can round it.

**Upgrading existing data.** The checks apply to new writes. They do not rewrite old files or recover digits already rounded by a database. Compare suspect records with the original source. Correct the model and republish at a newer revision before relying on numeric filtering or sorting. When changing a field from a number to a string, use a new partition and workspace schema version and let the replica synchronize again.

## Migrating an existing SQLAlchemy source

Replace the SQL string passed to `DatabaseSource` with an `InventoryColumns` mapping and a required `where` predicate. Keep the same partition, key representation and revision sequence so existing checkpoints remain valid. Use `true()` only if the entire source belongs to one partition. Keep deletion rows in scope so clients receive removals.

## One application writes the inventory

The application supplies its model, its source table, a scope filter and a pure transform. The SQLAlchemy adapter is optional. `DatabaseSource` builds the query from `InventoryColumns`. It reads the key as text, seeks strictly after the checkpoint, orders by revision and applies the page limit. `where` is a SQLAlchemy expression that scopes the partition, and SQLAlchemy binds comparison values. Use the same table or alias for the columns and scope to avoid an implicit cross join. Use a dedicated source connection and a separate durable projection. The example assumes an index on `(tenant, revision)` and a nullable JSON body. A source needing raw SQL or another driver implements `ChangeSource` instead.

Use a JSON or JSONB column for native documents and a text column for serialized JSON. The reader decodes text once. A JSON string containing escaped object text remains a string and fails validation for an object model.

```python
from pydantic import BaseModel
from sqlalchemy import JSON, BigInteger, Column, Integer, MetaData, String, Table
from sqlalchemy.ext.asyncio import AsyncConnection

from projection_kit import Row, Settings, open_projection
from projection_kit.ingestion.feed import ChangeFeed
from projection_kit.ingestion.inventory import DatabaseSource, InventoryColumns

builds = Table(
    "builds",
    MetaData(),
    Column("id", Integer),
    Column("tenant", String(64)),
    Column("revision", BigInteger, primary_key=True),
    Column("body", JSON(none_as_null=True), nullable=True),
)
columns = InventoryColumns(key=builds.c.id, revision=builds.c.revision, value=builds.c.body)


class Build(BaseModel):
    status: str
    internal_notes: str


class Badge(BaseModel):
    status: str


async def ingest(db: AsyncConnection, settings: Settings, tenant: str) -> None:
    def project(key: str, build: Build) -> Row[Badge]:
        return Row(key=key, topics=frozenset({tenant}), value=Badge(status=build.status))

    source = DatabaseSource(Build, db, columns, builds.c.tenant == tenant)

    async with open_projection(Badge, settings) as engine:
        feed = ChangeFeed(engine, source, project)
        await feed.drain()  # Recover before accepting readers.
        async with feed.write(db.begin):
            await save_builds_and_scan_position(db, tenant)  # Application code.
```

Keep the engine open for the service lifetime. Fetch upstream data before entering the write block. Allocate revisions and persist source rows inside it. Exit commits the transaction, then drains immediately without a second timer. Commit a source tombstone with SQL NULL for a deletion. A JSON column containing the literal `null` fails the page before the feed advances its watermark. Correct the source value and resume the feed. For SQLAlchemy JSON columns, set `none_as_null=True` or write `sqlalchemy.null()` for a tombstone. Avoid `JSON.NULL` for deletions. Retain it until every dependent projection has advanced. A source table holding only current values can coalesce intermediate edits. Use an append-only source when those edits must be read, and a separate audit log for permanent history.

## Independent producers

For external database writers use `async with feed.running():` around the serving code. Each scan, including startup, commits at most `max_batches_per_scan` batches (default 1,000). At the default batch size this allows 100,000 records before serving. A larger backlog can leave the initial view incomplete. Background scans resume from the last committed revision every `interval` seconds (default 1). If readers require a complete initial inventory, pause producers and call `await feed.drain()` first. Explicit drains and single-writer transactions continue until caught up. Use a separate connection for writes. With another database driver, implement `ChangeSource.read_after(mark, limit)` returning a tuple of `Revision[Build]`. Supply the earliest committed positions in ascending order. A short page ends the scan. Gaps are valid only if no future commit can fill them. Each default batch commits up to 100 records. The reader asks for one extra record to catch duplicate positions across page boundaries before advancing. A long catch-up yields between batches so cancellation can resume at the last commit.

A sequence can allocate 41 and 42 and expose 42 first. Once the checkpoint reaches 42, a late 41 is invisible. Use one fenced producer per partition, a commit-ordered database log, or the optional SQLAlchemy counter below. A process-local lock alone cannot order external writers.

1. In a migration, create `revision_counters` from `projection_kit.ingestion.inventory` using its metadata. Seed one row per partition with `partition_key` and `position` equal to the highest existing revision (zero for a new partition). Stop existing writers during adoption.
2. Use SQLAlchemy 2.0.43 or later with driver autocommit disabled. Inside a real transaction call `positions = await conn.run_sync(reserve_revisions, partition, len(changes))` for a nonempty batch. Synchronous SQLAlchemy callers use `reserve_revisions(conn, partition, count)`. Assign each returned position exactly once, writing the corresponding records in that same transaction.
3. Every producer must use the same counter before touching source rows. The update holds the row lock until commit. Use transactional tables, no autocommit, and retry the entire transaction on serialization failure. A rollback releases the reservation. SQLite serializes database writes.

A reservation must fit entirely within revisions 1 through 9,223,372,036,854,775,807. A missing, corrupt or exhausted counter raises `StorageError` without advancing it. Roll back the producer transaction and inspect the partition. Never reset a live counter to reuse positions. At exhaustion a document retry with a matching retained receipt can still return its original result.

## Failure handling and cost

| Interruption | Recovery |
| --- | --- |
| Source transaction rolls back | No drain and no publication |
| Source committed, transformation or projection failed | Reopen and drain from the durable watermark. A failed write context may already have committed the source. |
| Projection committed, process died before publication | A publication failure retires the writer and wakes subscribers. Reopen the writer. Clients resume from durable history or replace the snapshot when history expired. |
| Duplicate, decreasing or oversized source page | Reject the page before committing it. Fix the source ordering before retrying. |

An indexed page of B records costs approximately O(log N + B) to seek and read, with O(B) working records plus payload bytes. Each changed source row costs a source write and potentially a projection row write, a history entry for visible changes, and shared checkpoint updates per batch. The optional counter adds one update per reservation. A hidden-field edit can advance the stored revision without emitting SSE. These are logical operations, not measured disk I/O.

See [recovery tests](../tests/ingestion/test_ingestion.py) and [SQL ordering tests](../tests/ingestion/test_inventory.py).
